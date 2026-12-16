use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::fs;
use tokio::io::AsyncReadExt;

use crate::compression::{self, AsyncReader};
use crate::config::Settings;
use crate::pg;
use crate::storage::{DynStorage, StorageError};

use super::segment::is_history_filename;

/// Poll cadence while waiting on an in-flight prefetch (`running/<seg>`); wal-g
/// HandleWALFetch uses 2 ms
pub(super) const PREFETCH_POLL_INTERVAL: Duration = Duration::from_millis(2);
/// Abandon the wait after this many polls without the running file growing or
/// its mtime advancing (~200 ms), presuming a dead/too-slow prefetcher (wal-g
/// maxSizeStallTerations)
pub(super) const PREFETCH_MAX_STALLS: u32 = 100;
/// Batch downloads into fewer blocking-pool writes
const WRITE_BUF_CAPACITY: usize = 256 << 10;
/// Write partial chunk, or bump mtime when no bytes arrived, after this long so
/// slow download keeps its running file live, half of window after which
/// waiting wal-fetch presumes it stalled
const WRITE_PROGRESS_INTERVAL: Duration = Duration::from_millis(
    PREFETCH_POLL_INTERVAL.as_millis() as u64 * PREFETCH_MAX_STALLS as u64 / 2,
);

/// WAL segment absent from storage; daemon maps to ArchiveNonExistence ('N')
/// response, mirroring wal-g's ArchiveNonExistenceError
#[derive(Debug, thiserror::Error)]
#[error("WAL {0} not found in storage")]
pub struct ArchiveNotFound(pub String);

/// Stream an opened object into `out`: network throttle, decrypt, decompress.
/// Shared by the direct fetch (writes a tmp then renames) and the prefetch
/// worker (writes `running/<seg>` in place so wal-fetch can observe its growth)
pub(super) async fn stream_object_into(
    settings: &Settings,
    body: AsyncReader,
    method: compression::Method,
    out: &mut fs::File,
) -> Result<()> {
    let throttled = settings.throttle_network(body);
    let decrypted = settings.decrypt(throttled);
    write_decoded(compression::decode(method, decrypted), out).await
}

/// Hand owned buffer to blocking pool for write(2), tokio::fs::File would copy
/// it into its own write-behind buffer. Single buffer, prefetch runs well ahead
/// of replay so overlapping decode with write gains nothing
async fn write_decoded(
    mut decoded: impl tokio::io::AsyncRead + Unpin,
    out: &mut fs::File,
) -> Result<()> {
    let mut file = out.try_clone().await?.into_std().await;
    let mut buf = vec![0u8; WRITE_BUF_CAPACITY];
    let mut eof = false;
    while !eof {
        let mut len = 0;
        let deadline = tokio::time::Instant::now() + WRITE_PROGRESS_INTERVAL;
        while len < buf.len() {
            // read is cancel safe, timing out drops no data
            match tokio::time::timeout_at(deadline, decoded.read(&mut buf[len..])).await {
                Ok(Ok(0)) => {
                    eof = true;
                    break;
                }
                Ok(Ok(n)) => len += n,
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => break,
            }
        }
        if len == 0 {
            // no bytes this interval, bump mtime so waiting wal-fetch sees liveness
            file.set_modified(std::time::SystemTime::now())?;
            continue;
        }
        (file, buf) = tokio::task::spawn_blocking(move || {
            use std::io::Write;
            file.write_all(&buf[..len]).map(|()| (file, buf))
        })
        .await??;
    }
    out.sync_all().await?;
    Ok(())
}

/// Download `name` straight into `out_path` for the prefetch worker — no tmp
/// indirection, so the partial is visible at `running/<seg>` while it downloads
/// and a concurrent wal-fetch can watch it grow (wal-g prefetchFile). Created
/// exclusively after GET so an empty file never waits on candidate probes and
/// trips wal-fetch stall detection. `Ok(false)` means another prefetcher owns
/// it, so leave it untouched (wal-g O_EXCL parity). Prefetch never targets
/// history files, so the configured compression is always the preferred
/// extension. Caller creates `out_path`'s directory
pub(super) async fn download_to_running(
    settings: &Settings,
    storage: &DynStorage,
    name: &str,
    out_path: &Path,
) -> Result<bool> {
    let (_, method, body) = open_object(storage.as_ref(), name, settings.compression).await?;
    let mut out = match fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(out_path)
        .await
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
        Err(e) => return Err(e).with_context(|| format!("create {}", out_path.display())),
    };
    if let Err(e) = stream_object_into(settings, body, method, &mut out).await {
        let _ = fs::remove_file(out_path).await;
        return Err(e);
    }
    Ok(true)
}

/// Keys to try for `name`, configured compression first
fn candidate_keys(
    name: &str,
    preferred: compression::Method,
) -> impl Iterator<Item = (String, compression::Method)> {
    let fallbacks = compression::Method::ALL
        .into_iter()
        .filter(move |m| *m != preferred && m.is_available());
    std::iter::once(preferred)
        .chain(fallbacks)
        .map(move |method| {
            let ext = method.extension();
            let key = if ext.is_empty() {
                format!("{}/{}", pg::WAL_FOLDER, name)
            } else {
                format!("{}/{}.{}", pg::WAL_FOLDER, name, ext)
            };
            (key, method)
        })
}

/// Archived key & codec for `name`, preferred codec first. Probes run at once
/// so a miss, wal-push's usual case, costs one round trip
pub(super) async fn find_archived(
    storage: &dyn crate::storage::Storage,
    name: &str,
    preferred: compression::Method,
) -> Result<Option<(String, compression::Method)>> {
    let probes = candidate_keys(name, preferred).map(|(key, method)| async move {
        let hit = storage
            .exists(&key)
            .await
            .with_context(|| format!("head {key}"))?;
        anyhow::Ok(hit.then_some((key, method)))
    });
    let hits = futures::future::try_join_all(probes).await?;
    Ok(hits.into_iter().flatten().next())
}

/// Read one archived WAL object whole, over the same throttle, decrypt and
/// decompress chain [`handle`](super::fetch::handle) uses, without staging it on disk
pub async fn read_segment(
    settings: &Settings,
    storage: &DynStorage,
    name: &str,
) -> Result<Vec<u8>> {
    let preferred = if is_history_filename(name) {
        compression::Method::None
    } else {
        settings.compression
    };
    let (key, method, body) = open_object(storage.as_ref(), name, preferred).await?;
    let mut decoded =
        compression::decode(method, settings.decrypt(settings.throttle_network(body)));
    let mut bytes = Vec::new();
    decoded
        .read_to_end(&mut bytes)
        .await
        .with_context(|| format!("read {key}"))?;
    Ok(bytes)
}

/// GET each candidate key directly rather than probing existence first, so a
/// hit on configured compression costs one request
pub(super) async fn open_object(
    storage: &dyn crate::storage::Storage,
    name: &str,
    preferred: compression::Method,
) -> Result<(String, compression::Method, AsyncReader)> {
    for (key, method) in candidate_keys(name, preferred) {
        match storage.get(&key).await {
            Ok(body) => return Ok((key, method, body)),
            Err(StorageError::NotFound(_)) => continue,
            Err(e) => return Err(anyhow::Error::new(e).context(format!("get {key}"))),
        }
    }
    Err(ArchiveNotFound(name.to_string()).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn write_decoded_spans_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        let data: Vec<u8> = (0..2 * WRITE_BUF_CAPACITY + 7).map(|i| i as u8).collect();
        let mut out = fs::File::create(&path).await.unwrap();
        write_decoded(&data[..], &mut out).await.unwrap();
        assert_eq!(fs::read(&path).await.unwrap(), data);
    }

    #[tokio::test]
    async fn slow_stream_grows_file_before_chunk_fills() {
        use tokio::io::AsyncWriteExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("running");
        let mut out = fs::File::create(&path).await.unwrap();
        let (mut tx, rx) = tokio::io::duplex(64 << 10);
        let writer = tokio::spawn(async move { write_decoded(rx, &mut out).await });
        tx.write_all(&[1; 4096]).await.unwrap();
        tokio::time::sleep(WRITE_PROGRESS_INTERVAL * 3).await;
        assert_eq!(fs::metadata(&path).await.unwrap().len(), 4096);
        tx.write_all(&[2; 100]).await.unwrap();
        drop(tx);
        writer.await.unwrap().unwrap();
        assert_eq!(fs::metadata(&path).await.unwrap().len(), 4196);
    }

    #[tokio::test]
    async fn download_to_running_outcomes() {
        use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store, put_bytes};
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let seg = "000000010000000000000001";
        put_bytes(&s, &format!("wal_005/{seg}.zst"), b"not zstd".to_vec()).await;
        let settings = Settings {
            compression: compression::Method::Zstd,
            ..Default::default()
        };
        let owned = dir.path().join("owned");
        fs::write(&owned, b"").await.unwrap();
        assert!(
            !download_to_running(&settings, &s, seg, &owned)
                .await
                .unwrap()
        );
        let orphan = dir.path().join("no/such/dir");
        let e = download_to_running(&settings, &s, seg, &orphan).await;
        assert!(e.unwrap_err().to_string().contains("create"));
        // corrupt body: partial removed
        let out = dir.path().join("out");
        assert!(download_to_running(&settings, &s, seg, &out).await.is_err());
        assert!(!fs::try_exists(&out).await.unwrap());
        let e = read_segment(&settings, &s, seg).await.unwrap_err();
        assert!(e.to_string().contains("read wal_005"), "{e}");

        put_bytes(&s, "wal_005/00000002.history", b"tli".to_vec()).await;
        let h = read_segment(&settings, &s, "00000002.history")
            .await
            .unwrap();
        assert_eq!(h, b"tli");
        let s = fault_store(s, |op, _| op == Op::Get);
        let e = read_segment(&settings, &s, seg).await.unwrap_err();
        assert!(e.to_string().starts_with("get wal_005"), "{e}");
    }
}
