//! wal-prefetch: pre-stage upcoming WAL segments into a sidecar dir so
//! `wal-fetch` can promote them by rename rather than going to storage.
//!
//! Layout matches wal-g (`pg_wal/.wal-g/prefetch/`):
//!
//! ```text
//! <pg_wal>/.wal-g/prefetch/running/<seg>   — partial download
//! <pg_wal>/.wal-g/prefetch/<seg>           — ready to promote
//! ```
//!
//! wal-fetch consults `<pg_wal>/.wal-g/prefetch/<seg>` first (see
//! `super::fetch::handle`); a successful prefetch turns a network round-trip
//! into a local rename. Skipped on .history files (those re-resolve cheaply).
//!
//! Invoked two ways, mirroring wal-g: standalone (`walrus wal-prefetch`, also
//! the fork target) and triggered from wal-fetch (see `fetch::trigger_prefetch`).

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tokio::fs;

use crate::concurrency::BoundedTasks;
use crate::config::Settings;
use crate::storage::DynStorage;

use super::download::download_to_running;
use super::segment::{SegmentName, wal_segment_size};

/// `<pg_wal>/.wal-g/prefetch/`
pub const PREFETCH_SUBDIR: &str = ".wal-g/prefetch";
pub const RUNNING_SUBDIR: &str = "running";

/// Base dir holding `.wal-g/prefetch/`. `over` (resolved `WALG_PREFETCH_DIR`,
/// from `Settings::prefetch_dir`) overrides the pg_wal-relative default; honored
/// by both the writer here & the consumer in `fetch::try_promote_prefetched` so
/// the two stay in sync (wal-g parity)
fn prefetch_base<'a>(pg_wal: &'a Path, over: Option<&'a Path>) -> &'a Path {
    over.unwrap_or(pg_wal)
}

pub fn prefetch_dir(pg_wal: &Path, over: Option<&Path>) -> PathBuf {
    prefetch_base(pg_wal, over).join(PREFETCH_SUBDIR)
}

pub fn running_dir(pg_wal: &Path, over: Option<&Path>) -> PathBuf {
    prefetch_dir(pg_wal, over).join(RUNNING_SUBDIR)
}

pub fn prefetched_path(pg_wal: &Path, seg: &str, over: Option<&Path>) -> PathBuf {
    prefetch_dir(pg_wal, over).join(seg)
}

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    seed: &str,
    pg_wal: &Path,
    count: u32,
) -> Result<()> {
    if count == 0 {
        return Ok(());
    }
    let seed_seg =
        SegmentName::parse(seed).with_context(|| format!("invalid seed segment name: {seed}"))?;

    let over = settings.prefetch_dir.as_deref();
    let pre = prefetch_dir(pg_wal, over);
    let run = running_dir(pg_wal, over);
    fs::create_dir_all(&run)
        .await
        .with_context(|| format!("create {}", run.display()))?;

    // Match wal-g: try to remove prefetched segments older than `seed`.
    let _ = cleanup_stale(&pre, &run, seed_seg).await;

    let seg_size = wal_segment_size();
    let mut next = seed_seg.next(seg_size);
    // missing/transient errors don't fail the batch
    let mut tasks = BoundedTasks::new(
        settings.download_concurrency,
        "prefetch",
        |(name, res): (String, Result<()>)| {
            match res {
                Ok(()) => tracing::info!(target: "wal_prefetch", "prefetched {name}"),
                Err(e) => tracing::warn!(target: "wal_prefetch", "skip {name}: {e:#}"),
            }
            Ok(())
        },
    );

    for _ in 0..count {
        let name = next.format();
        next = next.next(seg_size);

        let ready = pre.join(&name);
        let running = run.join(&name);
        let local_in_pgwal = pg_wal.join(&name);
        // skip when ready, in-flight (running/), or already restored into pg_wal
        if fs::try_exists(&ready).await.unwrap_or(false)
            || fs::try_exists(&running).await.unwrap_or(false)
            || fs::try_exists(&local_in_pgwal).await.unwrap_or(false)
        {
            tracing::debug!(target: "wal_prefetch", "{name} already staged, skipping");
            continue;
        }
        let st = storage.clone();
        let cfg = settings.clone();
        tasks
            .spawn(async move {
                let r = fetch_one(&cfg, st, &name, &running, &ready).await;
                (name, r)
            })
            .await?;
    }
    tasks.join().await?;
    Ok(())
}

async fn fetch_one(
    settings: &Settings,
    storage: DynStorage,
    name: &str,
    running: &Path,
    ready: &Path,
) -> Result<()> {
    // Download in place at running/<seg> (candidate-ext fallback, decompression
    // and rate limits via the shared helper) so a concurrent wal-fetch can watch
    // it grow and reuse it rather than re-downloading. Promote by rename on
    // completion. Ok(false): another prefetcher already owns running/<seg>
    if download_to_running(settings, &storage, name, running).await? {
        let promoted = fs::rename(running, ready).await;
        promoted.context("move completed prefetch into place")?;
    }
    Ok(())
}

/// Remove staged segments older than `current` (already replayed) from both the
/// ready dir & `running/`, matching wal-g CleanupPrefetchDirectories. Entries
/// that don't parse as a segment name (`running/` itself, `.history`) are left
async fn cleanup_stale(pre: &Path, run: &Path, current: SegmentName) -> std::io::Result<()> {
    for dir in [pre, run] {
        let mut rd = fs::read_dir(dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            let drop_it = entry
                .file_name()
                .to_str()
                .and_then(|n| SegmentName::parse(n).ok())
                .is_some_and(|seg| seg < current);
            if drop_it {
                let _ = fs::remove_file(entry.path()).await;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::backup::test_fixtures::{fs_store, put_bytes, trace_all};

    const SEED: &str = "000000010000000000000001";

    #[tokio::test]
    async fn zero_count_and_unwritable_dir() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let settings = Settings::default();
        let file = dir.path().join("file");
        fs::write(&file, b"").await.unwrap();
        handle(&settings, s.clone(), SEED, &file, 0).await.unwrap();
        let e = handle(&settings, s, SEED, &file, 1).await.unwrap_err();
        assert!(e.to_string().starts_with("create"), "{e}");
    }

    fn seg(n: u32) -> String {
        format!("0000000100000000{n:08X}")
    }

    #[tokio::test]
    async fn skips_staged_and_leaves_owned_running() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(&dir.path().join("store"));
        let pg_wal = dir.path().join("pg_wal");
        let (pre, run) = (prefetch_dir(&pg_wal, None), running_dir(&pg_wal, None));
        fs::create_dir_all(&run).await.unwrap();
        // seg 2 ready, 3 in flight, 4 restored, 5 missing from storage
        for path in [pre.join(seg(2)), run.join(seg(3)), pg_wal.join(seg(4))] {
            fs::write(path, b"").await.unwrap();
        }
        let settings = Settings::default();
        handle(&settings, s.clone(), SEED, &pg_wal, 4)
            .await
            .unwrap();

        // running already owned by another prefetcher: left as is
        put_bytes(&s, &format!("wal_005/{}", seg(3)), b"seg".to_vec()).await;
        let (running, ready) = (run.join(seg(3)), pre.join(seg(3)));
        fetch_one(&settings, s, &seg(3), &running, &ready)
            .await
            .unwrap();
        assert!(!fs::try_exists(&ready).await.unwrap());
    }
}
