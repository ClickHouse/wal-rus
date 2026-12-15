//! wal-restore: inverse of `wal-show` gaps. Downloads every segment listed
//! as missing in a per-timeline gap into `dst` (typically a recovery's
//! `pg_wal/` or a sidecar archive directory), respecting
//! `WALG_DOWNLOAD_CONCURRENCY`
//!
//! Idempotent: segments already present in `dst` are skipped. Failures on a
//! single segment are logged but don't abort the batch — wal-receive may
//! still be filling in the freshest segments

use std::path::Path;

use anyhow::{Context, Result};
use tokio::fs;

use crate::concurrency::BoundedTasks;
use crate::config::Settings;
use crate::pg::wal::segment::{SegmentName, wal_segment_size};
use crate::pg::wal::show;
use crate::storage::DynStorage;

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    dst: &Path,
    timeline_filter: Option<u32>,
) -> Result<()> {
    fs::create_dir_all(dst)
        .await
        .with_context(|| format!("create_dir_all {}", dst.display()))?;

    let seg_size = wal_segment_size();
    let timelines = show::collect(storage.clone()).await?;
    let mut missing: Vec<SegmentName> = Vec::new();
    for t in &timelines {
        if let Some(filter) = timeline_filter
            && t.timeline != filter
        {
            continue;
        }
        for g in &t.gaps {
            // Re-expand the gap into the `missing` segments after `from`, the
            // last present segment before the gap
            let mut probe = SegmentName::parse(&g.from)?.next(seg_size);
            for _ in 0..g.missing {
                missing.push(probe);
                probe = probe.next(seg_size);
            }
        }
    }

    if missing.is_empty() {
        tracing::info!(target: "wal_restore", "no missing segments to restore");
        return Ok(());
    }
    tracing::info!(
        target: "wal_restore",
        "restoring {} segment(s) into {}",
        missing.len(),
        dst.display()
    );

    // missing/transient failures don't abort the batch (wal-receive may still
    // be filling the freshest segments)
    let mut tasks = BoundedTasks::new(
        settings.download_concurrency,
        "restore",
        |(name, res): (String, Result<()>)| {
            match res {
                Ok(()) => tracing::info!(target: "wal_restore", "restored {name}"),
                Err(e) => tracing::warn!(target: "wal_restore", "skip {name}: {e:#}"),
            }
            Ok(())
        },
    );
    for seg in missing {
        let name = seg.format();
        let dst_path = dst.join(&name);
        if fs::try_exists(&dst_path).await.unwrap_or(false) {
            continue;
        }
        let st = storage.clone();
        let cfg = settings.clone();
        tasks
            .spawn(async move {
                let r =
                    super::fetch::handle(&cfg, st, &name, &dst_path, super::fetch::Prefetch::Off)
                        .await;
                (name, r)
            })
            .await?;
    }
    tasks.join().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::backup::test_fixtures::{fs_store, put_wal_segment, trace_all};

    #[tokio::test]
    async fn restores_gap_listed_missing_but_fetchable() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let s = fs_store(&root);
        put_wal_segment(&s, "000000010000000000000001").await;
        put_wal_segment(&s, "000000010000000000000003").await;
        // list skips symlinks, get follows them: seg 2 reads as a gap yet fetches
        let wal = root.join("wal_005");
        std::fs::write(dir.path().join("seg2"), b"two").unwrap();
        std::os::unix::fs::symlink(
            dir.path().join("seg2"),
            wal.join("000000010000000000000002"),
        )
        .unwrap();
        let dst = dir.path().join("restore");
        handle(&Settings::default(), s.clone(), &dst, None)
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(dst.join("000000010000000000000002")).unwrap(),
            b"two"
        );

        let settings = Settings::default();
        let blocked = dst.join("000000010000000000000002");
        let e = handle(&settings, s, &blocked, None).await.unwrap_err();
        assert!(e.to_string().starts_with("create_dir_all"), "{e}");
    }
}
