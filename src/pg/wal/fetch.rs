//! wal-fetch: download WAL segment from storage, decompress, write to dst path
//!
//! Try configured compression first, fall back to other extensions to support
//! buckets written by mixed-config wal-g/walrus invocations

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tokio::fs;
use tokio::io::AsyncReadExt;

use crate::compression;
use crate::config::Settings;
use crate::storage::DynStorage;

pub use super::download::{ArchiveNotFound, read_segment};
use super::download::{
    PREFETCH_MAX_STALLS, PREFETCH_POLL_INTERVAL, open_object, stream_object_into,
};
use super::segment::is_history_filename;

/// Whether & how to prefetch subsequent segments once the requested one is
/// served, mirroring wal-g's injected WalPrefetcher (Regular / Daemon / Nop)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prefetch {
    /// No prefetch: internal fetches (wal-restore, the prefetch worker itself)
    Off,
    /// Fork a detached `walrus wal-prefetch` child so prefetch outlives this
    /// short-lived process (CLI restore_command path; wal-g RegularPrefetcher)
    Fork,
    /// Run prefetch as a background task in this long-lived process
    /// (daemon path; wal-g DaemonPrefetcher)
    InProcess,
}

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    name: &str,
    dst: &Path,
    prefetch: Prefetch,
) -> Result<()> {
    let pg_wal = dst
        .parent()
        .context("wal-fetch destination has no parent")?;
    let history = is_history_filename(name);
    if !history && try_promote_prefetched(name, dst, settings.prefetch_dir.as_deref()).await? {
        trigger_prefetch(settings, &storage, name, pg_wal, prefetch);
        return Ok(());
    }
    let preferred = if history {
        compression::Method::None
    } else {
        settings.compression
    };

    let (key, method, body) = open_object(storage.as_ref(), name, preferred).await?;

    // tmp + atomic rename so PG never observes a partial segment at `dst`
    let tmp = tmp_path(dst);
    fs::create_dir_all(pg_wal).await?;
    let mut out = fs::File::create(&tmp)
        .await
        .with_context(|| format!("create {}", tmp.display()))?;
    stream_object_into(settings, body, method, &mut out).await?;
    drop(out);
    fs::rename(&tmp, dst)
        .await
        .with_context(|| format!("rename {} -> {}", tmp.display(), dst.display()))?;
    tracing::info!(target: "wal_fetch", "fetched {key} -> {}", dst.display());
    trigger_prefetch(settings, &storage, name, pg_wal, prefetch);
    Ok(())
}

/// Kick off prefetch of the next `download_concurrency` segments, mirroring
/// wal-g's deferred prefetch in HandleWALFetch. Best-effort, never blocks the
/// fetch return. wal-g checkPrefetchPossible: skip history/.partial files & a
/// concurrency of 1 (nothing to prefetch ahead)
fn trigger_prefetch(
    settings: &Settings,
    storage: &DynStorage,
    name: &str,
    pg_wal: &Path,
    mode: Prefetch,
) {
    let count = settings.download_concurrency;
    match mode {
        Prefetch::Off => {}
        _ if count <= 1 || name.contains("history") || name.contains("partial") => {}
        // Long-lived daemon: in-process so we keep the warm storage client
        Prefetch::InProcess => {
            let settings = settings.clone();
            let storage = storage.clone();
            let name = name.to_owned();
            let pg_wal = pg_wal.to_path_buf();
            tokio::spawn(async move {
                if let Err(e) =
                    super::prefetch::handle(&settings, storage, &name, &pg_wal, count as u32).await
                {
                    tracing::warn!(target: "wal_fetch", "prefetch after {name}: {e:#}");
                }
            });
        }
        Prefetch::Fork => fork_prefetch(name, pg_wal, settings.config_path.as_deref()),
    }
}

/// Spawn a detached `walrus wal-prefetch <name> <pg_wal>` child. It inherits the
/// process env (storage creds, WALG_*) and, since file-only settings are no
/// longer pushed into env, re-passes `--config` so the child re-resolves the
/// same file. Never waited on; once the parent exits, init reaps it (wal-g
/// RegularPrefetcher via exec.Command + cmd.Start)
fn fork_prefetch(name: &str, pg_wal: &Path, config: Option<&Path>) {
    let spawned = std::env::current_exe().and_then(|exe| {
        let mut cmd = std::process::Command::new(exe);
        if let Some(config) = config {
            cmd.arg("--config").arg(config);
        }
        cmd.arg("wal-prefetch").arg(name).arg(pg_wal).spawn()
    });
    if let Err(e) = spawned {
        tracing::warn!(target: "wal_fetch", "could not start wal-prefetch: {e}");
    }
}

/// wal-g `checkWALFileMagic`: the first four bytes of a WAL segment, read as a
/// little-endian u32, carry the XLOG page magic (`xlp_magic` in the low half).
/// Every released magic is >= 0xD061, so a smaller value flags a corrupt or
/// truncated cached segment. A lower-bound heuristic, not a version-exact check
async fn check_wal_file_magic(path: &Path) -> Result<()> {
    let mut f = fs::File::open(path)
        .await
        .with_context(|| format!("open {} for magic check", path.display()))?;
    let mut magic = [0u8; 4];
    f.read_exact(&mut magic)
        .await
        .with_context(|| format!("read magic from {}", path.display()))?;
    if u32::from_le_bytes(magic) < 0xD061 {
        anyhow::bail!(
            "WAL file magic 0x{:X} is invalid",
            u32::from_le_bytes(magic)
        );
    }
    Ok(())
}

fn tmp_path(dst: &Path) -> PathBuf {
    let mut s = dst.as_os_str().to_owned();
    s.push(format!(".tmp.{}", std::process::id()));
    PathBuf::from(s)
}

/// Reuse an in-flight or completed prefetch instead of racing it with a fresh
/// download, mirroring wal-g HandleWALFetch. When dst's parent looks like a
/// pg_wal directory: promote a ready segment by rename; else, while a prefetch
/// is mid-flight at `running/<seg>`, poll until it completes (promote) or stalls
/// (~200 ms without growth or mtime change → presume dead, reclaim, fall back
/// to a direct download). Returns true when `dst` was satisfied from prefetch,
/// false to download. Any unexpected error or missing prefetch dir falls through
async fn try_promote_prefetched(name: &str, dst: &Path, over: Option<&Path>) -> Result<bool> {
    let parent = dst
        .parent()
        .context("wal-fetch destination has no parent")?;
    let ready = super::prefetch::prefetched_path(parent, name, over);
    let running = super::prefetch::running_dir(parent, over).join(name);

    let mut seen = None;
    let mut stalls = 0u32;
    loop {
        // Check running first so a rename between checks shows up as ready.
        let running_meta = fs::metadata(&running).await;
        match fs::metadata(&ready).await {
            Ok(meta) => {
                // wal-g validates a ready cache entry before trusting it: exact
                // segment size, then WAL magic after the rename. Either failure
                // falls back to a fresh storage download rather than promoting a
                // corrupt or truncated segment into pg_wal
                let seg_size = super::segment::wal_segment_size();
                if meta.len() != seg_size {
                    tracing::warn!(
                        target: "wal_fetch",
                        "prefetched {name} has wrong size {} (want {seg_size}); re-fetching",
                        meta.len()
                    );
                    return Ok(false);
                }
                fs::create_dir_all(parent).await.ok();
                fs::rename(&ready, dst).await.with_context(|| {
                    format!(
                        "promote prefetched {} -> {}",
                        ready.display(),
                        dst.display()
                    )
                })?;
                if let Err(e) = check_wal_file_magic(dst).await {
                    tracing::warn!(
                        target: "wal_fetch",
                        "prefetched {name} failed validation: {e:#}; re-fetching"
                    );
                    let _ = fs::remove_file(dst).await;
                    return Ok(false);
                }
                tracing::info!(
                    target: "wal_fetch",
                    "promoted prefetched {name} -> {}",
                    dst.display()
                );
                return Ok(true);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).context("stat prefetched segment"),
        }
        // No ready file yet — is a prefetch downloading it right now?
        match running_meta {
            Ok(m) => {
                let progress = Some((m.len(), m.modified().ok()));
                if progress != seen {
                    seen = progress;
                    stalls = 0;
                } else {
                    stalls += 1;
                    if stalls >= PREFETCH_MAX_STALLS {
                        // dead/too-slow prefetcher: reclaim and download ourselves
                        let _ = fs::remove_file(&running).await;
                        let _ = fs::remove_file(&ready).await;
                        return Ok(false);
                    }
                }
            }
            // running absent: cold fetch, no prefetch in flight
            Err(_) => return Ok(false),
        }
        tokio::time::sleep(PREFETCH_POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::backup::test_fixtures::{fs_store, put_bytes, trace_all};

    // First 4 bytes LE: 0xD10D (PG14 page magic) clears the >= 0xD061 floor
    const VALID_MAGIC: [u8; 4] = [0x0D, 0xD1, 0x00, 0x00];

    #[tokio::test]
    async fn magic_check_accepts_and_rejects() {
        let dir = tempfile::tempdir().unwrap();
        let good = dir.path().join("good");
        fs::write(&good, VALID_MAGIC).await.unwrap();
        assert!(check_wal_file_magic(&good).await.is_ok());

        let bad = dir.path().join("bad");
        fs::write(&bad, [0u8; 4]).await.unwrap();
        assert!(check_wal_file_magic(&bad).await.is_err());

        // truncated (< 4 bytes) is rejected, not silently accepted
        let short = dir.path().join("short");
        fs::write(&short, [0x0Du8]).await.unwrap();
        assert!(check_wal_file_magic(&short).await.is_err());
    }

    /// `<pg_wal>/<seg>` plus its prefetch staging path for a ready file
    fn layout(pg_wal: &Path, name: &str) -> (PathBuf, PathBuf) {
        (
            pg_wal.join(name),
            super::super::prefetch::prefetched_path(pg_wal, name, None),
        )
    }

    #[tokio::test]
    async fn wrong_size_ready_falls_back_without_promoting() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let name = "000000010000000000000005";
        let (dst, ready) = layout(dir.path(), name);
        fs::create_dir_all(ready.parent().unwrap()).await.unwrap();
        // a single page, not a full segment
        fs::write(&ready, vec![0u8; 8192]).await.unwrap();

        assert!(!try_promote_prefetched(name, &dst, None).await.unwrap());
        assert!(!fs::try_exists(&dst).await.unwrap(), "must not promote");
    }

    #[tokio::test]
    async fn full_size_promotes_or_rejects_on_magic() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let seg_size = super::super::segment::wal_segment_size() as usize;

        // valid magic + correct size -> promoted by rename
        let ok_name = "000000010000000000000007";
        let (ok_dst, ok_ready) = layout(dir.path(), ok_name);
        fs::create_dir_all(ok_ready.parent().unwrap())
            .await
            .unwrap();
        let mut seg = vec![0u8; seg_size];
        seg[..4].copy_from_slice(&VALID_MAGIC);
        fs::write(&ok_ready, &seg).await.unwrap();
        assert!(
            try_promote_prefetched(ok_name, &ok_dst, None)
                .await
                .unwrap()
        );
        assert_eq!(
            fs::metadata(&ok_dst).await.unwrap().len() as usize,
            seg_size
        );
        assert!(!fs::try_exists(&ok_ready).await.unwrap(), "ready consumed");

        // bad magic + correct size -> dst removed, fall back to download
        let bad_name = "000000010000000000000008";
        let (bad_dst, bad_ready) = layout(dir.path(), bad_name);
        fs::write(&bad_ready, vec![0u8; seg_size]).await.unwrap();
        assert!(
            !try_promote_prefetched(bad_name, &bad_dst, None)
                .await
                .unwrap()
        );
        assert!(
            !fs::try_exists(&bad_dst).await.unwrap(),
            "bad segment removed"
        );
    }

    #[tokio::test]
    async fn promote_surfaces_stat_and_rename_failures() {
        let dir = tempfile::tempdir().unwrap();
        let name = "000000010000000000000009";
        // prefetch dir under a regular file: stat fails with ENOTDIR
        let file = dir.path().join("file");
        fs::write(&file, b"").await.unwrap();
        let dst = dir.path().join(name);
        let e = try_promote_prefetched(name, &dst, Some(&file)).await;
        assert!(e.unwrap_err().to_string().contains("stat prefetched"));

        // full-size ready but dst is a non-empty dir: rename fails
        let (dst, ready) = layout(dir.path(), name);
        fs::create_dir_all(dst.join("x")).await.unwrap();
        fs::create_dir_all(ready.parent().unwrap()).await.unwrap();
        let seg_size = super::super::segment::wal_segment_size() as usize;
        fs::write(&ready, vec![0u8; seg_size]).await.unwrap();
        let e = try_promote_prefetched(name, &dst, None).await.unwrap_err();
        assert!(e.to_string().contains("promote prefetched"), "{e}");
        assert!(
            check_wal_file_magic(&dir.path().join("nope"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn fetch_surfaces_tmp_create_and_rename_failures() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let name = "000000010000000000000001";
        put_bytes(&s, &format!("wal_005/{name}"), b"seg".to_vec()).await;
        let pg_wal = dir.path().join("pg_wal");
        let settings = Settings::default();

        let dst = pg_wal.join("tmp_is_dir");
        fs::create_dir_all(tmp_path(&dst)).await.unwrap();
        let e = handle(&settings, s.clone(), name, &dst, Prefetch::Off).await;
        assert!(e.unwrap_err().to_string().contains("create"));

        let dst = pg_wal.join("dst_is_dir");
        fs::create_dir_all(dst.join("x")).await.unwrap();
        let e = handle(&settings, s.clone(), name, &dst, Prefetch::Off).await;
        assert!(e.unwrap_err().to_string().contains("rename"));
        let e = handle(&settings, s, name, Path::new("/"), Prefetch::Off).await;
        assert!(e.unwrap_err().to_string().contains("no parent"));
    }

    #[tokio::test]
    async fn in_process_prefetch_failure_is_logged_not_returned() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        // fetchable, but not a segment name the prefetcher can step from
        put_bytes(&s, "wal_005/notasegment", b"x".to_vec()).await;
        let settings = Settings {
            download_concurrency: 2,
            ..Default::default()
        };
        let dst = dir.path().join("pg_wal/RECOVERYXLOG");
        handle(&settings, s, "notasegment", &dst, Prefetch::InProcess)
            .await
            .unwrap();
        // current-thread runtime: spawned prefetch runs to its error here
        tokio::task::yield_now().await;
        assert_eq!(fs::read(&dst).await.unwrap(), b"x");
    }

    #[test]
    fn fork_spawn_failure_is_logged() {
        trace_all();
        // NUL in an argument fails spawn before anything executes
        fork_prefetch("bad\0name", Path::new("pg_wal"), Some(Path::new("c.env")));
    }
}
