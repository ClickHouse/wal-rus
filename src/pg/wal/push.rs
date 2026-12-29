//! wal-push: read local WAL segment, compress, upload to `wal_005/<name>.<ext>`

use std::path::Path;

use anyhow::{Context, Result, bail};
use tokio::fs;
use tokio::io::AsyncReadExt;

use crate::compression;
use crate::config::Settings;
use crate::pg;
use crate::storage::DynStorage;

use super::download;
use super::segment::{is_history_filename, is_wal_filename};
use crate::pg::backup::wal_delta;

pub async fn handle(settings: &Settings, storage: DynStorage, src_path: &Path) -> Result<()> {
    let name = src_path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow::anyhow!("bad wal path: {}", src_path.display()))?
        .to_string();

    // history files always uncompressed; wal segments use configured method
    let history = is_history_filename(&name);
    if !history && !is_wal_filename(&name) {
        tracing::warn!("uploading non-wal-named file {name}");
    }

    let method = if history {
        compression::Method::None
    } else {
        settings.compression
    };
    let ext = method.extension();
    let key = if ext.is_empty() {
        format!("{}/{}", pg::WAL_FOLDER, name)
    } else {
        format!("{}/{}.{}", pg::WAL_FOLDER, name, ext)
    };

    // history files: always idempotent — PG can rewrite the same .history after
    // a promotion. wal segments: gated by WALG_PREVENT_WAL_OVERWRITE.
    // Probe every codec: archive written under another WALG_COMPRESSION_METHOD,
    // or by wal-g which compresses history, still counts as present
    let must_compare = history || settings.prevent_wal_overwrite;
    let existing = if must_compare {
        download::find_archived(storage.as_ref(), &name, method)
            .await
            .context("check existence")?
    } else {
        None
    };
    if let Some((existing_key, existing_method)) = existing {
        let matches =
            compare_existing(settings, &storage, &existing_key, existing_method, src_path)
                .await
                .with_context(|| format!("content-compare {existing_key}"))?;
        if matches {
            tracing::info!(
                target: "wal_push",
                "{existing_key} already archived with identical bytes; skipping upload"
            );
            maybe_record_delta(settings, &storage, src_path, &name).await;
            promote_ready_to_done(src_path, &name).await;
            return Ok(());
        }
        bail!("WAL {existing_key} already present with different bytes (prevent-wal-overwrite)");
    }

    let file = fs::File::open(src_path)
        .await
        .with_context(|| format!("open {}", src_path.display()))?;
    let size = file.metadata().await?.len();
    let reader: compression::AsyncReader = settings.throttle_disk(Box::pin(file));

    let compressed = compression::encode(method, reader, settings.compression_level);
    let encrypted = settings.encrypt(compressed);
    let body = settings.throttle_network(encrypted);

    // Size hint disabled when either compression OR encryption is on, since
    // both produce variable-length output (libsodium adds 24-byte header +
    // 17-byte overhead per 8 KiB chunk)
    let size_hint = if matches!(method, compression::Method::None) && settings.crypter.is_none() {
        Some(size)
    } else {
        None
    };

    storage
        .put(&key, body, size_hint)
        .await
        .with_context(|| format!("put {key}"))?;
    tracing::info!(
        target: "wal_push",
        "uploaded {key} ({} bytes source)",
        size
    );

    maybe_record_delta(settings, &storage, src_path, &name).await;
    promote_ready_to_done(src_path, &name).await;
    Ok(())
}

/// Record this segment into its delta sidecar when `WALG_USE_WAL_DELTA` is set.
/// Best-effort: only real WAL segments are recorded, and any failure is logged
/// rather than propagated — a delta-recording error must not fail the archive
async fn maybe_record_delta(
    settings: &Settings,
    storage: &DynStorage,
    src_path: &Path,
    name: &str,
) {
    if !settings.use_wal_delta || !is_wal_filename(name) {
        return;
    }
    if let Err(e) = wal_delta::record_segment(settings, storage, src_path, name).await {
        tracing::warn!(
            target: "wal_push",
            "delta recording for {name} failed: {e:#}"
        );
    }
}

/// Compare existing object's decoded bytes against a local file. Returns true
/// when identical, false when length or any byte differs. Streams both sides
/// so a 16 MB segment doesn't materialize in memory
async fn compare_existing(
    settings: &Settings,
    storage: &DynStorage,
    key: &str,
    method: compression::Method,
    src_path: &Path,
) -> Result<bool> {
    let remote = storage.get(key).await.context("get for compare")?;
    let decrypted = settings.decrypt(remote);
    let mut decoded = compression::decode(method, decrypted);
    let mut local = fs::File::open(src_path)
        .await
        .with_context(|| format!("open {} for compare", src_path.display()))?;

    let mut a = vec![0u8; 64 * 1024];
    let mut b = vec![0u8; 64 * 1024];
    loop {
        let mut na = 0;
        while na < a.len() {
            let n = decoded.read(&mut a[na..]).await?;
            if n == 0 {
                break;
            }
            na += n;
        }
        let mut nb = 0;
        while nb < b.len() {
            let n = local.read(&mut b[nb..]).await?;
            if n == 0 {
                break;
            }
            nb += n;
        }
        if na != nb || a[..na] != b[..nb] {
            return Ok(false);
        }
        if na == 0 {
            return Ok(true);
        }
    }
}

/// Rename `<pgdata>/pg_wal/archive_status/<seg>.ready` → `.done` after a
/// successful archive. Matches PG's archiver bookkeeping, which wal-g also
/// performs so subsequent `archive_command` invocations stay quiet
///
/// Errors are non-fatal: if the marker is missing or the directory isn't
/// reachable (eg backup-sidecar deployment), the rename is silently skipped
async fn promote_ready_to_done(src_path: &Path, name: &str) {
    let status = src_path.with_file_name("archive_status");
    let ready = status.join(format!("{name}.ready"));
    let done = status.join(format!("{name}.done"));
    match fs::rename(&ready, &done).await {
        Ok(()) => tracing::debug!(?ready, ?done, "promoted .ready to .done"),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            tracing::debug!(?ready, "archive_status .ready not present; skipping rename");
        }
        Err(e) => {
            tracing::warn!(?ready, error = %e, "failed to rename .ready to .done");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store, put_bytes, trace_all};
    use std::path::PathBuf;

    #[tokio::test]
    async fn push_error_arms() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let settings = Settings {
            compression: compression::Method::None,
            ..Default::default()
        };
        let push = |storage: &DynStorage, path: PathBuf| {
            let storage = storage.clone();
            let settings = &settings;
            async move { handle(settings, storage, &path).await }
        };
        let e = push(&s, "/".into()).await.unwrap_err();
        assert!(e.to_string().contains("bad wal path"), "{e}");
        let e = push(&s, dir.path().join("000000010000000000000001")).await;
        assert!(e.unwrap_err().to_string().starts_with("open"));

        let seg = dir.path().join("000000010000000000000002");
        fs::write(&seg, b"seg").await.unwrap();
        let refuse_put = fault_store(s.clone(), |op, _| op == Op::Put);
        let e = push(&refuse_put, seg).await.unwrap_err();
        assert!(e.to_string().starts_with("put wal_005"), "{e}");

        // archived history whose remote copy can't be read, or local copy is gone
        put_bytes(&s, "wal_005/00000002.history", b"tli".to_vec()).await;
        let refuse_get = fault_store(s.clone(), |op, _| op == Op::Get);
        let history = dir.path().join("00000002.history");
        fs::write(&history, b"tli").await.unwrap();
        let e = push(&refuse_get, history).await.unwrap_err();
        assert!(e.to_string().starts_with("content-compare"), "{e}");
        let refuse_head = fault_store(s.clone(), |op, _| op == Op::Exists);
        let history = dir.path().join("00000002.history");
        let e = push(&refuse_head, history).await.unwrap_err();
        assert!(e.to_string().starts_with("check existence"), "{e}");
        let gone = dir.path().join("gone/00000002.history");
        let e = push(&s, gone).await.unwrap_err();
        assert!(format!("{e:#}").contains("for compare"), "{e:#}");
    }

    #[tokio::test]
    async fn best_effort_bookkeeping_failures_are_logged() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let pg_wal = dir.path().join("pg_wal");
        let name = "000000010000000000000003";
        // .done blocked by a non-empty dir; walg_data blocked by a file
        fs::create_dir_all(pg_wal.join(format!("archive_status/{name}.done/x")))
            .await
            .unwrap();
        fs::write(pg_wal.join(format!("archive_status/{name}.ready")), b"")
            .await
            .unwrap();
        fs::write(pg_wal.join("walg_data"), b"").await.unwrap();
        fs::write(pg_wal.join(name), b"seg").await.unwrap();
        let settings = Settings {
            use_wal_delta: true,
            ..Default::default()
        };
        handle(&settings, s, &pg_wal.join(name)).await.unwrap();
        assert!(pg_wal.join(format!("archive_status/{name}.ready")).exists());
    }

    #[tokio::test]
    async fn overwrite_guard_sees_other_codec() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let name = "000000010000000000000004";
        put_bytes(&s, &format!("wal_005/{name}"), b"old".to_vec()).await;
        let seg = dir.path().join(name);
        fs::write(&seg, b"new").await.unwrap();
        let settings = Settings {
            prevent_wal_overwrite: true,
            ..Default::default()
        };
        let e = handle(&settings, s, &seg).await.unwrap_err();
        assert!(e.to_string().contains("different bytes"), "{e}");
    }

    #[tokio::test]
    async fn identical_rearchive_skips_upload() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let history = dir.path().join("00000003.history");
        fs::write(&history, b"tli").await.unwrap();
        let settings = Settings::default();
        handle(&settings, s.clone(), &history).await.unwrap();
        handle(&settings, s, &history).await.unwrap();
    }
}
