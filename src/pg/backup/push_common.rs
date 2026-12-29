use std::collections::HashSet;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use futures::TryStreamExt;
use tokio::io::{AsyncRead, ReadBuf};

use crate::compression::{self, AsyncReader};
use crate::config::Settings;
use crate::pg::wal::segment::{SEGMENT_NAME_LEN, SegmentName, wal_segment_size};
use crate::storage::{DynStorage, PutIfAbsentOutcome, StorageError};
use crate::time::Timestamp;

use super::delta::{self, PrevBackupInfo};
use super::increment::Format as IncrementFormat;
use super::page_verify::VerifyOpts;
use super::tar_streamer::DeltaContext;
use super::{
    BACKUP_NAME_PREFIX, BackupSentinelDto, BackupSentinelDtoV2, ExtendedMetadataDto,
    FileDescription, FilesMetadataDto, METADATA_DATETIME_FORMAT, PG_CONTROL_TARNAME,
    TablespaceSpec, files_metadata_key, format_pg_lsn, metadata_key,
    parse_timeline_from_backup_name, sentinel_key, tar_partitions_prefix,
};

#[derive(Debug, Default, Clone)]
pub struct PushArgs {
    pub pgdata: Option<PathBuf>,
    pub is_permanent: bool,
    pub user_data: Option<serde_json::Value>,
    pub fast_checkpoint: bool,
    pub no_verify_checksums: bool,
    /// `WALG_TAR_SIZE_THRESHOLD` override (bytes). 0 = use the streamer default
    pub tar_size_threshold: u64,
    /// `--delta-from-wal-summaries`: build the delta map from the PG17
    /// walsummarizer instead of walking archived WAL. Source only; output
    /// encoding is `increment_format`
    pub delta_from_wal_summaries: bool,
    /// `--increment-format`: delta file wire format, `wi1` (default) or PG17
    /// `native`. Independent of the delta-map source
    pub increment_format: IncrementFormat,
    /// `--full`: explicit override to skip delta detection
    pub full: bool,
    /// `--wait-for-archive`: hold sentinel upload until backup's WAL is in storage
    pub wait_for_archive: bool,
    /// `--verify` / `WALG_VERIFY_PAGE_CHECKSUMS` on filesystem source; BASE_BACKUP
    /// verifies server-side unless `no_verify_checksums`
    pub verify_page_checksums: Option<VerifyOpts>,
}

/// Inputs to [`finalize_backup`], shared by the BASE_BACKUP & filesystem paths
pub(super) struct Finalize<'a> {
    pub settings: &'a Settings,
    pub storage: &'a DynStorage,
    pub backup_name: String,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub pg_version: i32,
    pub system_identifier: u64,
    pub uncompressed_size: i64,
    pub compressed_size: i64,
    pub data_directory: String,
    pub tablespace_spec: Option<TablespaceSpec>,
    pub tablespace_count: usize,
    pub all_files: std::collections::HashMap<String, FileDescription>,
    pub tar_file_sets: std::collections::HashMap<String, Vec<String>>,
    pub pg_control_tee: Option<Bytes>,
    pub parent: Option<&'a PrevBackupInfo>,
    pub delta_context: Option<&'a DeltaContext>,
    pub args: &'a PushArgs,
    pub start_time: Timestamp,
    pub part_count: u32,
}

/// Upload pg_control tee, files_metadata.json, sentinel & metadata. Prints the
/// backup name on success. Common tail for both backup-push source paths
pub(super) async fn finalize_backup(f: Finalize<'_>) -> Result<()> {
    let Finalize {
        settings,
        storage,
        backup_name,
        start_lsn,
        end_lsn,
        pg_version,
        system_identifier,
        uncompressed_size,
        mut compressed_size,
        data_directory,
        tablespace_spec,
        tablespace_count,
        all_files,
        tar_file_sets,
        pg_control_tee,
        parent,
        delta_context,
        args,
        start_time,
        part_count,
    } = f;

    // Upload pg_control.tar as a tee so restore can apply it last
    if let Some(bytes) = pg_control_tee {
        let ext = settings.compression.extension();
        let key = if ext.is_empty() {
            format!(
                "{}/{}",
                tar_partitions_prefix(&backup_name),
                PG_CONTROL_TARNAME
            )
        } else {
            format!(
                "{}/{}.{}",
                tar_partitions_prefix(&backup_name),
                PG_CONTROL_TARNAME,
                ext
            )
        };
        tracing::info!(target: "backup_push", "uploading separate pg_control archive to {key}");
        let raw: AsyncReader = Box::pin(std::io::Cursor::new(bytes.to_vec()));
        let compressed = compression::encode(settings.compression, raw, settings.compression_level);
        let encrypted = settings.encrypt(compressed);
        let put_counter = Arc::new(AtomicU64::new(0));
        let counting = wrap_counted_reader(encrypted, put_counter.clone());
        let throttled = settings.throttle_network(counting);
        storage
            .put(&key, throttled, None)
            .await
            .with_context(|| format!("put {key}"))?;
        compressed_size += put_counter.load(Ordering::Relaxed) as i64;
    }

    if args.wait_for_archive {
        wait_for_wal_archive(storage, &backup_name, start_lsn, end_lsn).await?;
    }

    // Emit files_metadata.json sidecar
    let files_meta = FilesMetadataDto {
        files: all_files,
        tar_file_sets,
        databases_by_names: Default::default(),
    };
    upload_json(storage, &files_metadata_key(&backup_name), &files_meta).await?;

    let hostname = hostname();
    let finish_time = Timestamp::now();

    let (incr_from_lsn, incr_from_name, incr_full_name, incr_count, incr_format) =
        increment_sentinel_fields(parent, delta_context);
    let sentinel = BackupSentinelDto {
        backup_start_lsn: NonZeroU64::new(start_lsn),
        increment_from_lsn: incr_from_lsn,
        increment_from: incr_from_name,
        increment_full_name: incr_full_name,
        increment_count: incr_count,
        increment_format: incr_format,
        pg_version,
        backup_finish_lsn: NonZeroU64::new(end_lsn),
        system_identifier: Some(system_identifier),
        uncompressed_size,
        compressed_size,
        data_catalog_size: 0,
        user_data: args.user_data.clone(),
        files_metadata_disabled: false,
        tablespace_spec: tablespace_spec.clone(),
        backup_start_chkp_num: None,
        increment_from_chkp_num: None,
    };
    let v2 = BackupSentinelDtoV2 {
        sentinel: sentinel.clone(),
        version: 2,
        start_time,
        finish_time,
        date_fmt: METADATA_DATETIME_FORMAT.into(),
        hostname: hostname.clone(),
        data_dir: data_directory.clone(),
        is_permanent: args.is_permanent,
    };
    let meta = ExtendedMetadataDto {
        start_time,
        finish_time,
        date_fmt: METADATA_DATETIME_FORMAT.into(),
        hostname,
        data_dir: data_directory,
        pg_version,
        start_lsn,
        finish_lsn: end_lsn,
        is_permanent: args.is_permanent,
        system_identifier: Some(system_identifier),
        uncompressed_size,
        compressed_size,
        user_data: args.user_data.clone(),
    };

    ensure_not_swept(storage, &backup_name).await?;
    let sentinel_key = sentinel_key(&backup_name);
    upload_json(storage, &sentinel_key, &v2).await?;
    // Retention spares backup once it lists sentinel, sweep may have raced it.
    // Failed check proves nothing, so leaves backup published
    if let Some(key) = swept_marker(storage, &backup_name).await? {
        let e = swept_error(&key, &backup_name);
        let unpublished = storage.delete(&sentinel_key).await;
        return unpublished
            .with_context(|| format!("delete {sentinel_key} after: {e:#}"))
            .and(Err(e));
    }
    // Overwrites placeholder ensure_not_swept looks for, so goes last
    upload_json(storage, &metadata_key(&backup_name), &meta).await?;
    // Writers often lack delete rights, WAL retention sweeps marker anyway
    let marker = wal_marker_key(&backup_name);
    if let Err(e) = storage.delete(&marker).await {
        tracing::warn!(target: "backup_push", "delete {marker}: {e}");
    }

    tracing::info!(
        target: "backup_push",
        "wrote {backup_name} ({} parts, {} tablespace(s), {} bytes uncompressed, {} bytes compressed)",
        part_count,
        tablespace_count,
        uncompressed_size,
        compressed_size,
    );
    println!("{backup_name}");
    Ok(())
}

/// Claim `name` before uploading data so pushes landing on one start LSN can't
/// overwrite each other, claim skipped on backends without atomic create.
/// Mirrors wal-g's reserveBackupName, so either tool sees other's claims.
/// Then place in-progress markers, see [`ensure_not_swept`]
pub(super) async fn reserve_backup_name(storage: &DynStorage, name: &str) -> Result<()> {
    use crate::pg::{BACKUP_RESERVATIONS_FOLDER, BASEBACKUP_FOLDER};
    let key = format!("{BACKUP_RESERVATIONS_FOLDER}/{BASEBACKUP_FOLDER}/{name}.json");
    let marker = serde_json::to_vec(&serde_json::json!({
        "host": hostname(),
        "pid": std::process::id(),
        "created_at": Timestamp::now(),
    }))?;
    let len = marker.len() as u64;
    let body: AsyncReader = Box::pin(std::io::Cursor::new(marker));
    // Lost response retried into 412 also lands here, refusing is the safe side
    let claimed = match storage.put_if_absent(&key, body, Some(len)).await {
        Ok(PutIfAbsentOutcome::Created) => true,
        Err(StorageError::Unimplemented(_)) => false,
        Ok(PutIfAbsentOutcome::AlreadyExists) => {
            bail!("cannot reserve backup name {name} ({key} exists), no backup data uploaded")
        }
        Err(e) => return Err(anyhow::Error::new(e).context(format!("reserve {key}"))),
    };
    // Writers without reservations leave only sentinel or data behind
    if storage.exists(&sentinel_key(name)).await? {
        bail!("backup {name} already exists");
    }
    let data = format!("{BASEBACKUP_FOLDER}/{name}/");
    let mut objects = storage.list(&data).await?;
    if claimed && objects.try_next().await?.is_some() {
        bail!("backup data for {name} already exists");
    }
    for key in [metadata_key(name), wal_marker_key(name)] {
        upload_json(storage, &key, &serde_json::json!({})).await?;
    }
    Ok(())
}

/// Sorts with start segment, so WAL retention sweeps it with that segment.
/// WAL listings skip it, name isn't a segment
fn wal_marker_key(name: &str) -> String {
    format!("{}/{name}.in_progress", crate::pg::WAL_FOLDER)
}

/// Retention only sees backups with sentinels, so it sweeps in-flight
/// backup's files & WAL when newer backup is its target. Placeholder
/// `metadata.json` goes when backup files are swept, WAL marker with WAL
async fn ensure_not_swept(storage: &DynStorage, name: &str) -> Result<()> {
    match swept_marker(storage, name).await? {
        Some(key) => Err(swept_error(&key, name)),
        None => Ok(()),
    }
}

/// In-progress marker confirmed missing, if any
async fn swept_marker(storage: &DynStorage, name: &str) -> Result<Option<String>> {
    for key in [metadata_key(name), wal_marker_key(name)] {
        if !storage.exists(&key).await.context("check backup files")? {
            return Ok(Some(key));
        }
    }
    Ok(None)
}

fn swept_error(key: &str, name: &str) -> anyhow::Error {
    anyhow::anyhow!("{key} deleted mid-backup, likely by retention; backup {name} incomplete")
}

async fn upload_json<T: serde::Serialize>(
    storage: &DynStorage,
    key: &str,
    value: &T,
) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    let len = bytes.len() as u64;
    let r: AsyncReader = Box::pin(std::io::Cursor::new(bytes));
    storage
        .put(key, r, Some(len))
        .await
        .with_context(|| format!("put {key}"))
}

/// Empty on failure: buf stays zeroed
fn hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into buf
    unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..len]).into_owned()
}

/// Wraps an AsyncReader to count bytes read (for uncompressed_size). The
/// returned `CounterHandle` clones the same atomic so the final value is
/// visible after the reader is consumed
struct CountingReader {
    inner: AsyncReader,
    counter: Arc<AtomicU64>,
}

impl AsyncRead for CountingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let r = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = &r {
            let added = buf.filled().len() - before;
            self.counter.fetch_add(added as u64, Ordering::Relaxed);
        }
        r
    }
}

pub(super) struct CounterHandle(Arc<AtomicU64>);

impl CounterHandle {
    pub(super) fn bytes(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

pub(super) fn wrap_with_counter(input: AsyncReader) -> (CounterHandle, AsyncReader) {
    let counter = Arc::new(AtomicU64::new(0));
    let r = CountingReader {
        inner: input,
        counter: counter.clone(),
    };
    (CounterHandle(counter), Box::pin(r))
}

pub(super) fn wrap_counted_reader(input: AsyncReader, counter: Arc<AtomicU64>) -> AsyncReader {
    Box::pin(CountingReader {
        inner: input,
        counter,
    })
}

/// Resolve the stored backup name. A delta backup gets a
/// `_D_<parent-without-base_>` suffix (wal-g convention; delete/list/show key
/// off it), but only when increment generation actually ran (`has_delta`). A
/// failed delta-map build falls back to a full, so the name must stay plain —
/// the sentinel reports FULL and a `_D_` name would claim a chain the
/// increments don't back
pub(super) fn resolve_backup_name(
    base_name: &str,
    parent: Option<&PrevBackupInfo>,
    has_delta: bool,
) -> String {
    match parent {
        Some(p) if has_delta => format!(
            "{base_name}_D_{}",
            p.name.strip_prefix(BACKUP_NAME_PREFIX).unwrap_or(&p.name),
        ),
        _ => base_name.to_string(),
    }
}

/// Pick the chain-root name to record under `DeltaFullName`.
/// `PrevBackupInfo.increment_full_name` is empty when the parent IS the
/// chain root (no further indirection in V2 sentinel), in which case the
/// root *is* the parent
fn resolve_increment_full_name(p: &PrevBackupInfo) -> String {
    if p.increment_full_name.is_empty() {
        p.name.clone()
    } else {
        p.increment_full_name.clone()
    }
}

/// Sentinel increment linkage `(from_lsn, from_name, full_name, count, format)`,
/// wired only when increment generation actually ran (`delta_context` set). A
/// failed delta build leaves `delta_context` None so every field stays empty &
/// the sentinel reports FULL — restore must not walk a chain whose increments
/// were never written. Shared by both backup-push source paths via
/// `finalize_backup`
fn increment_sentinel_fields(
    parent: Option<&PrevBackupInfo>,
    delta_context: Option<&DeltaContext>,
) -> (
    Option<NonZeroU64>,
    Option<String>,
    Option<String>,
    Option<i32>,
    IncrementFormat,
) {
    match (parent, delta_context) {
        (Some(p), Some(ctx)) => (
            NonZeroU64::new(p.start_lsn),
            Some(p.name.clone()),
            Some(resolve_increment_full_name(p)),
            Some(p.increment_count as i32),
            ctx.format,
        ),
        _ => (None, None, None, None, IncrementFormat::default()),
    }
}

/// PG17 wal-summaries → delta map. Returns an error if local PGDATA is absent
/// since the summaries live on the server's filesystem.
///
/// Summaries rarely span the whole `[first_used, first_not_used)` request:
/// retention drops the oldest (head gap) and the summarizer trails the backup
/// LSN (tail gap). Each uncovered span is raw-walked from the local `pg_wal`
/// (archive fallback for recycled segments) and unioned in — a few segments vs
/// re-uploading the cluster as a full backup, and no summarizer-lag race. Same
/// WAL walk as the non-summaries path, so segments resolve identically.
///
/// No overlapping summaries at all (`NoSummariesForRange`) degrades to the same
/// raw walk over the entire range rather than failing to a full backup; only a
/// gap *between* present summaries stays fatal (see `select_for_range`)
pub(super) async fn build_delta_map_from_summaries(
    settings: &Settings,
    storage: &DynStorage,
    pgdata: Option<&std::path::Path>,
    timeline: u32,
    first_used_lsn: u64,
    first_not_used_lsn: u64,
) -> Result<crate::pg::backup::delta::PagedFileDeltaMap> {
    let pgdata =
        pgdata.ok_or_else(|| anyhow!("--delta-from-wal-summaries requires local PGDATA"))?;
    let (mut map, covered_start, covered_end) = match crate::pg::wal_summaries::read_for_range(
        pgdata,
        timeline,
        first_used_lsn,
        first_not_used_lsn,
    ) {
        Ok(v) => v,
        // no summaries overlap range (retention dropped all, or summarizer not
        // yet caught up): treat whole span as one gap, raw-walked below — same
        // mechanism as a head/tail gap, just covering everything. A gap *between*
        // present summaries stays fatal (see select_for_range)
        Err(crate::pg::wal_summaries::SummaryError::NoSummariesForRange { .. }) => {
            tracing::info!(
                target: "backup_push",
                "no WAL summaries cover [{}, {}) timeline {timeline}; raw-walking whole range",
                format_pg_lsn(first_used_lsn),
                format_pg_lsn(first_not_used_lsn),
            );
            (
                crate::pg::backup::delta::PagedFileDeltaMap::new(),
                first_used_lsn,
                first_used_lsn,
            )
        }
        Err(e) => {
            return Err(e).with_context(|| {
                format!(
                    "read WAL summaries [{}, {}) timeline {timeline}",
                    format_pg_lsn(first_used_lsn),
                    format_pg_lsn(first_not_used_lsn)
                )
            });
        }
    };
    let wal_dir = pgdata.join("pg_wal");
    for (lo, hi) in [
        (first_used_lsn, covered_start),
        (covered_end, first_not_used_lsn),
    ] {
        if lo >= hi {
            continue;
        }
        tracing::info!(
            target: "backup_push",
            "WAL summaries miss [{}, {}); raw-walking it",
            format_pg_lsn(lo),
            format_pg_lsn(hi),
        );
        let gap = delta::build_delta_map_from_wal(
            settings,
            storage,
            timeline,
            lo,
            hi,
            settings.compression,
            Some(&wal_dir),
        )
        .await
        .with_context(|| {
            format!(
                "raw-walk WAL summary gap [{}, {}) timeline {timeline}",
                format_pg_lsn(lo),
                format_pg_lsn(hi)
            )
        })?;
        map.merge(gap);
    }
    Ok(map)
}

/// Upper bound on `--wait-for-archive` poll backoff, wal-g's fixed poll interval
const ARCHIVE_WAIT_MAX_POLL: Duration = Duration::from_secs(60);

/// Block until every WAL segment in `[start_lsn, end_lsn)` exists in storage
/// under a readable compression
async fn wait_for_wal_archive(
    storage: &DynStorage,
    backup_name: &str,
    start_lsn: u64,
    end_lsn: u64,
) -> Result<()> {
    let timeline =
        parse_timeline_from_backup_name(backup_name).expect("backup name carries timeline");
    let seg_size = wal_segment_size();
    let mut seg = SegmentName::from_lsn(timeline, start_lsn, seg_size);
    let last = SegmentName::from_lsn(timeline, end_lsn.saturating_sub(1), seg_size);
    tracing::info!(
        target: "backup_push",
        "waiting for WAL segments {} through {} to be archived",
        seg.format(),
        last.format(),
    );
    let mut poll = Duration::from_secs(1);
    while seg <= last {
        let archived = archived_segments(storage.as_ref(), seg, last).await?;
        let before = seg;
        while seg <= last && archived.contains(&seg) {
            seg = seg.next(seg_size);
        }
        if seg > last {
            break;
        }
        if seg != before {
            poll = Duration::from_secs(1);
        }
        ensure_not_swept(storage, backup_name).await?;
        tracing::debug!(
            target: "backup_push",
            "waiting for WAL segment {}",
            seg.format()
        );
        tokio::time::sleep(poll).await;
        poll = (poll * 2).min(ARCHIVE_WAIT_MAX_POLL);
    }
    tracing::info!(
        target: "backup_push",
        "all WAL segments required for backup are archived"
    );
    Ok(())
}

/// Segments in `[from, to]` stored under a readable compression. One listing
/// per log id keeps each prefix within that log id's segments
async fn archived_segments(
    storage: &dyn crate::storage::Storage,
    from: SegmentName,
    to: SegmentName,
) -> Result<HashSet<SegmentName>> {
    let folder = format!("{}/", crate::pg::WAL_FOLDER);
    let mut found = HashSet::new();
    for log_id in from.log_id..=to.log_id {
        let name = |seg_no| {
            SegmentName {
                timeline: from.timeline,
                log_id,
                seg_no,
            }
            .format()
        };
        let lo = name(if log_id == from.log_id {
            from.seg_no
        } else {
            0
        });
        let hi = name(if log_id == to.log_id {
            to.seg_no
        } else {
            u32::MAX
        });
        let common = lo
            .bytes()
            .zip(hi.bytes())
            .take_while(|(a, b)| a == b)
            .count();
        let prefix = format!("{folder}{}", &lo[..common]);
        let mut objects = storage
            .list(&prefix)
            .await
            .with_context(|| format!("list {prefix}"))?;
        while let Some(meta) = objects
            .try_next()
            .await
            .with_context(|| format!("list {prefix}"))?
        {
            let file = meta.key.strip_prefix(&folder).unwrap_or(&meta.key);
            let Some((name, suffix)) = file.split_at_checked(SEGMENT_NAME_LEN) else {
                continue;
            };
            let ext = match suffix.strip_prefix('.') {
                Some(ext) if !ext.is_empty() => ext,
                None if suffix.is_empty() => "",
                _ => continue,
            };
            let readable = compression::Method::from_extension(ext)
                .is_some_and(|m| m.is_available() && m.extension() == ext);
            match SegmentName::parse(name) {
                Ok(seg) if readable && (from..=to).contains(&seg) => {
                    found.insert(seg);
                }
                _ => {}
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_parent(name: &str) -> PrevBackupInfo {
        PrevBackupInfo {
            name: name.into(),
            start_lsn: 0x0200_0000,
            timeline: 1,
            finish_lsn: 0,
            increment_full_name: String::new(),
            increment_count: 1,
            is_permanent: false,
            system_identifier: None,
            user_data: None,
            parent_increment_format: None,
            parent_files: Arc::new(std::collections::HashSet::new()),
        }
    }

    /// Smallest valid WAL summary: magic, the 24-byte zero sentinel (no entries),
    /// then the CRC32C over both. Parses to an empty change set with valid
    /// coverage, isolating downstream gap-walk behaviour from summary contents
    fn minimal_summary() -> Vec<u8> {
        // BLOCK_REF_TABLE_MAGIC (postgres common/blkreftable.c)
        let mut bytes = 0x652b_137bu32.to_le_bytes().to_vec();
        bytes.extend_from_slice(&[0u8; 24]); // sentinel: end of entries
        let mut h = crate::pg::wal_summaries::Crc32cHasher::new();
        h.update(&bytes);
        bytes.extend_from_slice(&h.finalize().to_le_bytes());
        bytes
    }

    #[tokio::test]
    async fn reserve_backup_name_claims_once_and_sees_legacy_backups() {
        use crate::pg::backup::test_fixtures::{fault_store, fs_store, put_bytes};
        use tokio::io::AsyncReadExt;
        let dir = tempfile::tempdir().unwrap();
        let storage = fs_store(dir.path());
        reserve_backup_name(&storage, "base_A").await.unwrap();
        let marker = "backup_reservations/basebackups_005/base_A.json";
        let mut body = Vec::new();
        storage
            .get(marker)
            .await
            .unwrap()
            .read_to_end(&mut body)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["pid"], std::process::id());
        ensure_not_swept(&storage, "base_A").await.unwrap();
        let err = reserve_backup_name(&storage, "base_A").await.unwrap_err();
        assert!(err.to_string().contains("cannot reserve"), "{err}");

        put_bytes(&storage, &sentinel_key("base_B"), vec![]).await;
        let err = reserve_backup_name(&storage, "base_B").await.unwrap_err();
        assert_eq!(err.to_string(), "backup base_B already exists");
        put_bytes(
            &storage,
            "basebackups_005/base_C/tar_partitions/part_1.tar",
            vec![],
        )
        .await;
        let err = reserve_backup_name(&storage, "base_C").await.unwrap_err();
        assert_eq!(err.to_string(), "backup data for base_C already exists");

        // no atomic create: skip claim, still refuse existing backup
        let plain = fault_store(storage, |_, _| false);
        let err = reserve_backup_name(&plain, "base_B").await.unwrap_err();
        assert_eq!(err.to_string(), "backup base_B already exists");
        reserve_backup_name(&plain, "base_E").await.unwrap();
        ensure_not_swept(&plain, "base_E").await.unwrap();

        let blocked = fs_store(&dir.path().join("blocked"));
        put_bytes(&blocked, "backup_reservations", vec![]).await;
        let err = reserve_backup_name(&blocked, "base_D").await.unwrap_err();
        assert!(err.to_string().starts_with("reserve "), "{err}");
    }
    #[test]
    fn delta_failure_yields_plain_full_name() {
        // wal-g `_D_` suffix only when increment generation ran; a failed delta
        // map build falls back to a full whose name must not claim a chain the
        // increments don't back
        let parent = sample_parent("base_000000010000000000000002");
        let base = "base_000000010000000000000005";

        // Delta map built → `_D_<parent-stripped>` suffix
        assert_eq!(
            resolve_backup_name(base, Some(&parent), true),
            "base_000000010000000000000005_D_000000010000000000000002",
        );
        // Delta map build failed → plain full name, never `_D_`
        let full = resolve_backup_name(base, Some(&parent), false);
        assert_eq!(full, base);
        assert!(
            !full.contains("_D_"),
            "full fallback must not claim a chain"
        );
        // No parent at all → plain full name
        assert_eq!(resolve_backup_name(base, None, true), base);
    }

    #[tokio::test]
    async fn delta_map_from_summaries_requires_pgdata() {
        // Summaries live on the PG host filesystem; without local PGDATA the map
        // can't be read, so the wrapper must bail before touching disk
        let tmp = tempfile::tempdir().unwrap();
        let settings = Settings::default();
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(tmp.path()).unwrap());
        let err = build_delta_map_from_summaries(&settings, &storage, None, 1, 0x100, 0x200)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("PGDATA"), "{err:#}");
    }

    #[tokio::test]
    async fn summary_tail_gap_missing_wal_fails_to_full() {
        // Summaries cover [seg1, seg2); the tail gap [seg2, seg2+100) must raw-walk
        // segment 2, absent from both local pg_wal and the archive. That walk
        // errors, so the whole delta-map build fails — the push then takes a full
        // backup with a plain base name (no `_D_` chain it can't back)
        let seg = 0x0100_0000u64; // 16 MiB WAL segment
        let tmp = tempfile::tempdir().unwrap();
        let pgdata = tmp.path().join("pgdata");
        let summaries = pgdata.join("pg_wal/summaries");
        std::fs::create_dir_all(&summaries).unwrap();
        // timeline 1, start=seg, end=2*seg: covers exactly segment 1, no tail
        let fname = format!(
            "{:08X}{:08X}{:08X}{:08X}{:08X}.summary",
            1u32,
            0u32,
            seg as u32,
            0u32,
            (2 * seg) as u32,
        );
        std::fs::write(summaries.join(fname), minimal_summary()).unwrap();

        let bucket = tmp.path().join("bucket");
        std::fs::create_dir_all(&bucket).unwrap();
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&bucket).unwrap());
        let settings = Settings::default();

        let err = build_delta_map_from_summaries(
            &settings,
            &storage,
            Some(&pgdata),
            1,
            seg,           // first_used = parent start
            2 * seg + 100, // first_not_used: tail gap inside segment 2
        )
        .await
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("WAL summary gap"),
            "tail-gap raw walk must fail on the missing segment: {err:#}"
        );

        // Build failed → has_delta=false → plain base name, never `_D_`
        let parent = sample_parent("base_000000010000000000000001");
        let base = "base_000000010000000000000002";
        let name = resolve_backup_name(base, Some(&parent), false);
        assert_eq!(name, base);
        assert!(
            !name.contains("_D_"),
            "full fallback must not claim a chain"
        );
    }

    #[tokio::test]
    async fn corrupt_summary_fails_map_build() {
        let seg = 0x0100_0000u64;
        let tmp = tempfile::tempdir().unwrap();
        let summaries = tmp.path().join("pg_wal/summaries");
        std::fs::create_dir_all(&summaries).unwrap();
        let fname = format!("{:08X}{:016X}{:016X}.summary", 1, seg, 2 * seg);
        std::fs::write(summaries.join(fname), [0u8; 32]).unwrap();
        let storage = crate::pg::backup::test_fixtures::fs_store(tmp.path());
        let err = build_delta_map_from_summaries(
            &Settings::default(),
            &storage,
            Some(tmp.path()),
            1,
            seg,
            2 * seg,
        )
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("read WAL summaries"), "{err:#}");
    }

    #[test]
    fn delta_failure_clears_increment_sentinel_fields() {
        // delta_context None (failed/absent delta build) → every increment
        // linkage field empty so the sentinel reports FULL. finalize_backup is
        // shared by the streaming & filesystem paths, so this one gate covers both
        let parent = sample_parent("base_000000010000000000000002");
        let (from_lsn, from_name, full_name, count, format) =
            increment_sentinel_fields(Some(&parent), None);
        assert!(from_lsn.is_none());
        assert!(from_name.is_none());
        assert!(full_name.is_none());
        assert!(count.is_none());
        assert_eq!(format, IncrementFormat::default());
    }

    #[test]
    fn increment_sentinel_fields_populated_with_delta() {
        // A real delta build (delta_context set) wires full parent linkage
        let parent = sample_parent("base_000000010000000000000002");
        let ctx = DeltaContext {
            map: Arc::new(crate::pg::backup::delta::PagedFileDeltaMap::new()),
            format: IncrementFormat::default(),
            parent_files: Arc::new(std::collections::HashSet::new()),
            parent_start_lsn: None,
        };
        let (from_lsn, from_name, full_name, count, _) =
            increment_sentinel_fields(Some(&parent), Some(&ctx));
        assert_eq!(from_lsn, NonZeroU64::new(parent.start_lsn));
        assert_eq!(from_name.as_deref(), Some(parent.name.as_str()));
        assert!(full_name.is_some());
        assert_eq!(count, Some(parent.increment_count as i32));
    }

    #[tokio::test]
    async fn wait_for_archive_covers_lsn_range() {
        use crate::pg::backup::format_backup_name;
        use crate::pg::backup::test_fixtures::{fs_store, lsn_for_seg, put_bytes, trace_all};
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let storage = fs_store(dir.path());
        let name = format_backup_name(3, lsn_for_seg(10) + 1, wal_segment_size());
        let wal = |seg: u32, ext: &str| {
            let seg = SegmentName {
                timeline: 3,
                log_id: 0,
                seg_no: seg,
            }
            .format();
            format!("{}/{seg}{ext}", crate::pg::WAL_FOLDER)
        };
        reserve_backup_name(&storage, &name).await.unwrap();
        put_bytes(&storage, &wal(10, ".zst"), Vec::new()).await;
        put_bytes(&storage, &wal(11, ""), Vec::new()).await;
        // junk under segment prefix: trailing dot, glued suffix, short name
        put_bytes(&storage, &wal(12, "."), Vec::new()).await;
        put_bytes(&storage, &wal(12, "x"), Vec::new()).await;
        put_bytes(&storage, &wal(12, "")[..wal(12, "").len() - 1], Vec::new()).await;
        let wait = |end| {
            let (storage, name) = (storage.clone(), name.clone());
            async move {
                let start = lsn_for_seg(10) + 1;
                tokio::time::timeout(
                    Duration::from_millis(100),
                    wait_for_wal_archive(&storage, &name, start, end),
                )
                .await
            }
        };
        // end exactly at segment 12 boundary needs no record from segment 12
        wait(lsn_for_seg(12)).await.unwrap().unwrap();
        put_bytes(&storage, &wal(12, ".partial"), Vec::new()).await;
        assert!(wait(lsn_for_seg(12) + 1).await.is_err());
        put_bytes(&storage, &wal(12, ""), Vec::new()).await;
        wait(lsn_for_seg(12) + 1).await.unwrap().unwrap();
    }

    /// Range crossing a log id lists each log's segments separately
    #[tokio::test]
    async fn wait_for_archive_spans_log_ids() {
        use crate::pg::backup::format_backup_name;
        use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store, lsn_for_seg, put_bytes};
        let dir = tempfile::tempdir().unwrap();
        let storage = fs_store(dir.path());
        let name = format_backup_name(1, lsn_for_seg(255), wal_segment_size());
        for seg in [255, 256] {
            let seg = SegmentName::from_lsn(1, lsn_for_seg(seg), wal_segment_size());
            let key = format!("{}/{}", crate::pg::WAL_FOLDER, seg.format());
            put_bytes(&storage, &key, Vec::new()).await;
        }
        let (start, end) = (lsn_for_seg(255), lsn_for_seg(256) + 1);
        wait_for_wal_archive(&storage, &name, start, end)
            .await
            .unwrap();

        for op in [Op::List, Op::ListItem] {
            let faulty = match op {
                Op::List => fault_store(storage.clone(), |op, _| op == Op::List),
                _ => fault_store(storage.clone(), |op, _| op == Op::ListItem),
            };
            let err = wait_for_wal_archive(&faulty, &name, start, end)
                .await
                .unwrap_err();
            assert!(format!("{err:#}").contains("injected"), "{err:#}");
        }
    }

    /// Retention run by newer backup sweeps in-flight one, which must not then
    /// publish sentinel
    #[tokio::test]
    async fn retention_sweep_fails_inflight_backup() {
        use crate::pg::backup::delete::{self, DeleteModifier, DeleteOp};
        use crate::pg::backup::format_backup_name;
        use crate::pg::backup::test_fixtures::{
            Op, fault_store, fs_store, lsn_for_seg, put_bytes, put_sentinel,
        };
        let slow = format_backup_name(1, lsn_for_seg(5), wal_segment_size());
        let part = format!("{}/part_1.tar", tar_partitions_prefix(&slow));
        let seg5 = format!("{}/{}", crate::pg::WAL_FOLDER, &slow["base_".len()..]);
        let retain = DeleteOp::Retain {
            count: 1,
            modifier: DeleteModifier::Full,
            after: None,
        };
        // WAL-only sweep leaves backup files alone
        let archives = DeleteOp::Garbage {
            scope: delete::GarbageScope::Archives,
        };
        for (op, swept) in [(retain, &part), (archives, &seg5)] {
            let dir = tempfile::tempdir().unwrap();
            let storage = fs_store(dir.path());
            reserve_backup_name(&storage, &slow).await.unwrap();
            put_bytes(&storage, &part, Vec::new()).await;
            put_bytes(&storage, &seg5, Vec::new()).await;
            let fast = format_backup_name(1, lsn_for_seg(6), wal_segment_size());
            put_sentinel(&storage, &fast, &Default::default()).await;
            let plan = delete::handle(storage.clone(), op, true).await.unwrap();
            assert!(plan.objects.contains(swept), "{:?}", plan.objects);

            let err = ensure_not_swept(&storage, &slow).await.unwrap_err();
            assert!(err.to_string().contains("likely by retention"), "{err}");
            // pending WAL wait notices too instead of polling forever
            let wait = wait_for_wal_archive(&storage, &slow, lsn_for_seg(5), lsn_for_seg(6));
            let err = wait.await.unwrap_err();
            assert!(err.to_string().contains("likely by retention"), "{err}");
        }
        let dir = tempfile::tempdir().unwrap();
        let storage = fs_store(dir.path());

        let faulty = fault_store(storage, |op, _| op == Op::Exists);
        let err = ensure_not_swept(&faulty, &slow).await.unwrap_err();
        assert_eq!(err.to_string(), "check backup files");
    }

    async fn finalize_empty(storage: &DynStorage, name: &str) -> Result<()> {
        use crate::pg::backup::test_fixtures::lsn_for_seg;
        finalize_backup(Finalize {
            settings: &Settings::default(),
            storage,
            backup_name: name.to_string(),
            start_lsn: lsn_for_seg(5),
            end_lsn: lsn_for_seg(6),
            pg_version: 170000,
            system_identifier: 1,
            uncompressed_size: 0,
            compressed_size: 0,
            data_directory: String::new(),
            tablespace_spec: None,
            tablespace_count: 0,
            all_files: Default::default(),
            tar_file_sets: Default::default(),
            pg_control_tee: None,
            parent: None,
            delta_context: None,
            args: &PushArgs::default(),
            start_time: Timestamp::now(),
            part_count: 0,
        })
        .await
    }

    #[tokio::test]
    async fn finalize_without_delete_rights_publishes_sentinel() {
        use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store};
        let dir = tempfile::tempdir().unwrap();
        let storage = fault_store(fs_store(dir.path()), |op, _| op == Op::Delete);
        let name = "base_000000010000000000000005";
        reserve_backup_name(&storage, name).await.unwrap();
        finalize_empty(&storage, name).await.unwrap();
        assert!(storage.exists(&sentinel_key(name)).await.unwrap());
        assert!(storage.exists(&wal_marker_key(name)).await.unwrap());
    }

    /// Retention deleting between check & sentinel upload must not leave
    /// published backup
    #[tokio::test]
    async fn sweep_racing_sentinel_unpublishes_backup() {
        use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store};
        let name = "base_000000010000000000000005";
        for (swept, can_delete) in [
            (metadata_key(name), true),
            (wal_marker_key(name), true),
            (wal_marker_key(name), false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let inner = fs_store(dir.path());
            reserve_backup_name(&inner, name).await.unwrap();
            let file = dir.path().join(&swept);
            let storage = fault_store(inner, move |op, key| {
                if op == Op::Put && key == sentinel_key(name) {
                    std::fs::remove_file(&file).unwrap();
                }
                op == Op::Delete && !can_delete
            });
            let err = finalize_empty(&storage, name).await.unwrap_err();
            assert!(err.to_string().contains(&swept), "{err}");
            let published = storage.exists(&sentinel_key(name)).await.unwrap();
            assert_eq!(published, !can_delete);
        }
    }

    /// Marker check failing after publish says nothing about sweep
    #[tokio::test]
    async fn failed_check_after_sentinel_keeps_backup() {
        use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store};
        use std::sync::atomic::AtomicBool;
        let name = "base_000000010000000000000005";
        let dir = tempfile::tempdir().unwrap();
        let inner = fs_store(dir.path());
        reserve_backup_name(&inner, name).await.unwrap();
        let published = AtomicBool::new(false);
        let storage = fault_store(inner.clone(), move |op, key| {
            if op == Op::Put && key == sentinel_key(name) {
                published.store(true, Ordering::Relaxed);
            }
            op == Op::Exists && published.load(Ordering::Relaxed)
        });
        let err = finalize_empty(&storage, name).await.unwrap_err();
        assert_eq!(err.to_string(), "check backup files");
        assert!(inner.exists(&sentinel_key(name)).await.unwrap());
    }
}
