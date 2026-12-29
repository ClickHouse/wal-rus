//! backup-push from a local data directory (wal-g-style filesystem source)
//!
//! Walks `$PGDATA`, packs files into tar parts across N concurrent workers —
//! each worker streams one part through compression to S3 — and brackets the
//! copy with `pg_backup_start` / `pg_backup_stop` over a non-replication SQL
//! session. Output layout matches the BASE_BACKUP path (`tar_partitions/
//! part_NNN.tar.<ext>`, `pg_control.tar.<ext>`, files_metadata.json, sentinel,
//! metadata) so backup-fetch is identical
//!
//! Concurrency is the throughput win over the single-stream BASE_BACKUP path:
//! `WALG_UPLOAD_DISK_CONCURRENCY` parts pack + compress + upload simultaneously, so
//! several S3 connections and CPU cores run at once instead of one

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::task::{Context as TaskContext, Poll, ready};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use tokio::io::{AsyncBufRead, AsyncRead, AsyncWriteExt, BufReader, ReadBuf};
use tokio::sync::{Mutex, mpsc};

use crate::compression::{self, AsyncBufReader, AsyncReader};
use crate::config::Settings;
use crate::pg::backup::delta;
#[cfg(target_os = "linux")]
use crate::pg::backup::direct_read::DirectReader;
use crate::pg::backup::increment::Format as IncrementFormat;
use crate::pg::backup::page_verify::{PageChecker, VerifyOpts, VerifyingReader};
use crate::pg::backup::push_common::{self, Finalize, PushArgs};
use crate::pg::backup::tar_streamer::{
    DeltaClass, DeltaContext, IncrementBodyReader, PG_PAGE_HEADER_SIZE, PartWriter, ZERO_PAGE,
    classify_for_delta, increment_class_for_blocks, page_changed_since,
};
use crate::pg::backup::tarball::{Entry, Kind, Writer, poll_read_via_fill_buf};
use crate::pg::backup::{
    CorruptBlocksInfo, FileDescription, TablespaceSpec, format_backup_name, format_pg_lsn,
    parse_pg_lsn, tar_part_key,
};
use crate::pg::replication::PgConfig;
use crate::pg::replication::base_backup::ChannelReader;
use crate::pg::replication::conn::ReplicationConn;
use crate::storage::DynStorage;
use crate::time::Timestamp;

// walk-relative path used to detect pg_control during the tree walk
const PG_CONTROL_ENTRY: &str = "global/pg_control";
// tar entry name for the pg_control tee, restores without a files_metadata entry
const TAR_PG_CONTROL_ENTRY: &str = "/global/pg_control";

/// Coalesce file-body reads. tarball::Writer copies each body through io::copy's 8 KB
/// buffer, and every tokio::fs::File read is a blocking-pool dispatch; reading a
/// multi-GB relation in 8 KB units floods the pool and bounds single-stream
/// throughput. A BufReader turns ~CAP/8KB dispatches into one. 256 KB is the knee
/// (matches CHUNK_BYTES); peak resident is CAP × upload_disk_concurrency (one open
/// file per packer)
const FILE_READ_BUF: usize = 256 * 1024;

/// Filenames dropped from the copy, matched by basename anywhere in the tree.
/// Mirrors wal-g's `ExcludedFilenames` plus `pg_internal.init` / `recovery.signal`
/// (which pgbackrest also drops). Directories appear as empty entries (recreated
/// on restore) but aren't recursed; files are dropped entirely. `pg_control` is
/// handled separately (tee'd into `pg_control.tar`)
const EXCLUDED: &[&str] = &[
    "log",
    "pg_log",
    "pg_xlog",
    "pg_wal",
    "pgsql_tmp",
    "postgresql.auto.conf.tmp",
    "postmaster.pid",
    "postmaster.opts",
    "recovery.conf",
    "pg_dynshmem",
    "pg_notify",
    "pg_replslot",
    "pg_serial",
    "pg_stat_tmp",
    "pg_snapshots",
    "pg_subtrans",
    "pg_internal.init",
    "standby.signal",
    "recovery.signal",
];

/// True when `path` looks like a local PG data directory (so backup-push reads
/// the filesystem rather than streaming BASE_BACKUP)
pub fn is_pgdata_dir(path: &Path) -> bool {
    path.join("PG_VERSION").is_file() || path.join("global/pg_control").is_file()
}

#[derive(Clone)]
enum EntryKind {
    Dir,
    File,
}

#[derive(Clone)]
struct WalkEntry {
    kind: EntryKind,
    /// path inside the tar (relative to the data dir; tablespaces remapped
    /// under `pg_tblspc/<oid>/`)
    tar_path: String,
    /// absolute on-disk path (files only)
    abs: PathBuf,
    /// size recorded at stat time; the body is padded/truncated to match
    size: u64,
    mode: u32,
    mtime: i64,
}

/// Walk results not carried in the entry stream: tablespace list, pg_control
/// path, and the entry count for the post-walk log
struct WalkMeta {
    /// (oid, location) for each non-default tablespace
    tablespaces: Vec<(u32, String)>,
    pg_control: Option<PathBuf>,
    entry_count: usize,
}

/// Accumulates walked entries into `tar_size`-bounded batches and blocking-sends
/// each completed batch downstream. Rotation matches the old consumer-side
/// `next_batch`: split before an entry would overflow a non-empty batch, close a
/// batch once it reaches the threshold, let a lone oversize entry stand alone.
/// Runs inside `spawn_blocking`, so `blocking_send` backpressures the walk when
/// the packers fall behind, capping resident entries instead of materializing
/// the whole tree
struct Batcher {
    tar_size: u64,
    tx: mpsc::Sender<Vec<WalkEntry>>,
    cur: Vec<WalkEntry>,
    cur_size: u64,
    count: usize,
}

impl Batcher {
    fn new(tar_size: u64, tx: mpsc::Sender<Vec<WalkEntry>>) -> Self {
        Self {
            tar_size,
            tx,
            cur: Vec::new(),
            cur_size: 0,
            count: 0,
        }
    }

    fn push(&mut self, e: WalkEntry) -> Result<()> {
        if !self.cur.is_empty() && self.cur_size.saturating_add(e.size) > self.tar_size {
            self.flush()?;
        }
        self.cur_size = self.cur_size.saturating_add(e.size);
        self.count += 1;
        self.cur.push(e);
        if self.cur_size >= self.tar_size {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.cur.is_empty() {
            return Ok(());
        }
        self.cur_size = 0;
        let batch = std::mem::take(&mut self.cur);
        self.tx
            .blocking_send(batch)
            .map_err(|_| anyhow!("pack workers dropped before walk completed"))
    }
}

/// Sink threaded through the recursive walk: batches entries, records
/// tablespaces and the pg_control path
struct WalkSink {
    batcher: Batcher,
    tablespaces: Vec<(u32, String)>,
    pg_control: Option<PathBuf>,
}

#[derive(Default)]
struct WorkerResult {
    files: HashMap<String, FileDescription>,
    tar_file_sets: HashMap<String, Vec<String>>,
    compressed: i64,
    uncompressed: i64,
    max_file_no: u32,
}

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    args: PushArgs,
    cfg: PgConfig,
) -> Result<()> {
    let start_time = Timestamp::now();
    let pgdata = args
        .pgdata
        .clone()
        .ok_or_else(|| anyhow!("filesystem backup-push requires local PGDATA"))?;

    // Resolve a delta parent unless --full (matches BASE_BACKUP path)
    let parent = if args.full {
        None
    } else {
        delta::configure_delta_parent(&storage, &settings.delta, args.is_permanent).await?
    };
    let increment_format = args.increment_format;
    if let Some(p) = parent.as_ref()
        && let Some(parent_fmt) = p.parent_increment_format
        && parent_fmt != increment_format
    {
        bail!(
            "increment format mismatch: delta parent {} uses {parent_fmt:?} but \
             --increment-format requests {increment_format:?}; a chain must use one \
             format end-to-end (match the parent, or pass --full for a new chain)",
            p.name,
        );
    }

    tracing::info!(
        target: "backup_push",
        "filesystem backup-push from {} (connecting to {}:{} as {})",
        pgdata.display(),
        cfg.host,
        cfg.port,
        cfg.user,
    );
    let mut conn = ReplicationConn::connect_with(&cfg, false).await?;
    let pg_version = conn.server_pg_version();
    let system_identifier = query_u64(
        &mut conn,
        "SELECT system_identifier FROM pg_control_system()",
    )
    .await
    .context("read system_identifier")?;
    let data_directory = pgdata
        .canonicalize()
        .unwrap_or_else(|_| pgdata.clone())
        .display()
        .to_string();

    if args.delta_from_wal_summaries {
        if pg_version < 170000 {
            bail!(
                "--delta-from-wal-summaries requires PostgreSQL 17 or newer (server reports {pg_version})"
            );
        }
        let on = show_setting(&mut conn, "summarize_wal").await?;
        if on.trim() != "on" {
            bail!("--delta-from-wal-summaries requires summarize_wal=on on the server");
        }
    }

    // pg_backup_start brackets the copy; the session must stay open until stop
    let label = format!("walrus {}", Timestamp::now().basic());
    let start_lsn = backup_start(&mut conn, &label, args.fast_checkpoint).await?;
    // backup_label names backup start checkpoint (or restartpoint), earlier
    // read can predate first checkpoint after promotion
    let timeline =
        query_u64(&mut conn, "SELECT timeline_id FROM pg_control_checkpoint()").await? as u32;
    tracing::info!(
        target: "backup_push",
        "pg_backup_start: lsn={} timeline={}",
        format_pg_lsn(start_lsn),
        timeline,
    );

    let seg_size = crate::pg::wal::segment::wal_segment_size();
    let base_name = format_backup_name(timeline, start_lsn, seg_size);

    // Build the delta map now that the upper LSN bound is known. Failure drops
    // to a full backup (wal-g semantics: a partial delta is worse than a full)
    let delta_context = build_delta_context(
        settings,
        &storage,
        parent.as_ref(),
        &args,
        increment_format,
        pgdata.as_path(),
        system_identifier,
        timeline,
        start_lsn,
    )
    .await;

    // Delta backups get a `_D_<parent-without-base_>` suffix (wal-g
    // convention). delete/list/show all key off this. Chosen only after the
    // delta map built: a failed build falls back to a full, so name must not
    // claim `_D_` when sentinel reports FULL
    let backup_name =
        push_common::resolve_backup_name(&base_name, parent.as_ref(), delta_context.is_some());
    push_common::reserve_backup_name(&storage, &backup_name).await?;

    let tar_size = if args.tar_size_threshold == 0 {
        crate::pg::backup::tar_streamer::DEFAULT_TAR_SIZE_THRESHOLD
    } else {
        args.tar_size_threshold
    };

    let verify = match args.verify_page_checksums {
        Some(opts) if show_setting(&mut conn, "data_checksums").await?.trim() == "on" => Some(opts),
        Some(_) => {
            // stale pd_checksum survives pg_checksums --disable
            tracing::warn!(
                target: "backup_push",
                "data_checksums is off, skipping page checksum verification"
            );
            None
        }
        None => None,
    };

    let n_workers = settings.upload_disk_concurrency.max(1);
    tracing::info!(
        target: "backup_push",
        "packing with upload_disk_concurrency={n_workers}"
    );

    // Stream the walk into a bounded batch channel instead of materializing every
    // WalkEntry resident first. The metadata-only walk far outruns packing, so an
    // unbounded handoff would hold the whole entry list in memory; channel depth =
    // worker count, so blocking_send backpressures the walk and packing overlaps it
    let (batch_tx, batch_rx) = mpsc::channel::<Vec<WalkEntry>>(n_workers);
    let walk_pgdata = pgdata.clone();
    let walk_task =
        tokio::task::spawn_blocking(move || walk_data_dir(&walk_pgdata, tar_size, batch_tx));

    // Concurrent packing: N workers steal batches off the shared receiver, each
    // streaming one part through compression to S3. A JoinSet ensures that if
    // one worker fails, dropping the set aborts the rest (and each aborted
    // worker aborts its in-flight upload via AbortOnDrop) — nothing keeps
    // touching PGDATA / S3 after this returns and the backup session closes.
    // Dropping every receiver clone also unblocks the walk's blocking_send,
    // ending the producer
    let batch_rx = Arc::new(Mutex::new(batch_rx));
    let counter = Arc::new(AtomicU32::new(0));
    let mut set: tokio::task::JoinSet<Result<WorkerResult>> = tokio::task::JoinSet::new();
    for _ in 0..n_workers {
        let batch_rx = batch_rx.clone();
        let counter = counter.clone();
        let settings = settings.clone();
        let storage = storage.clone();
        let backup_name = backup_name.clone();
        let delta_context = delta_context.clone();
        set.spawn(async move {
            pack_worker(
                batch_rx,
                counter,
                settings,
                storage,
                backup_name,
                delta_context,
                verify,
            )
            .await
        });
    }

    let mut all_files: HashMap<String, FileDescription> = HashMap::new();
    let mut tar_file_sets: HashMap<String, Vec<String>> = HashMap::new();
    let mut compressed_size: i64 = 0;
    let mut uncompressed_size: i64 = 0;
    let mut max_file_no: u32 = 0;
    while let Some(joined) = set.join_next().await {
        let r = joined.context("pack worker join")??;
        all_files.extend(r.files);
        for (k, v) in r.tar_file_sets {
            tar_file_sets.entry(k).or_default().extend(v);
        }
        compressed_size += r.compressed;
        uncompressed_size += r.uncompressed;
        max_file_no = max_file_no.max(r.max_file_no);
    }

    // Producer closed the channel once the walk finished, so every worker has
    // drained and exited by here; its tablespace list & pg_control path are final
    let walk = walk_task.await.context("walk join")??;
    let pg_control = walk.pg_control;
    let tablespaces = walk.tablespaces;
    tracing::info!(
        target: "backup_push",
        "walked {} entries, {} tablespace(s)",
        walk.entry_count,
        tablespaces.len(),
    );

    // pg_control tee → pg_control.tar (applied last on restore). BASE_BACKUP
    // counts pg_control inline in its archive stream; here it never enters a
    // data part, so add the tee tar bytes to keep uncompressed_size consistent
    let pg_control_tee = match pg_control {
        Some(abs) => Some(build_pg_control_tar(&abs).await?),
        None => None,
    };
    if let Some(tee) = pg_control_tee.as_ref() {
        uncompressed_size += tee.len() as i64;
    }

    // pg_backup_stop: end LSN + non-exclusive backup_label / tablespace_map
    let (end_lsn, labelfile, spcmapfile) = backup_stop(&mut conn, !args.wait_for_archive).await?;
    tracing::info!(
        target: "backup_push",
        "pg_backup_stop at {}",
        format_pg_lsn(end_lsn)
    );

    // backup_label (+ tablespace_map) ship as a final part so restore writes
    // them into the data dir; they don't exist on disk in non-exclusive backup
    let label_file_no = counter.fetch_add(1, Ordering::SeqCst) + 1;
    max_file_no = max_file_no.max(label_file_no);
    let part_name = format!("part_{label_file_no:03}.tar");
    let mut label_entries: Vec<(&str, &str)> = vec![("backup_label", labelfile.as_str())];
    if !spcmapfile.trim().is_empty() {
        label_entries.push(("tablespace_map", spcmapfile.as_str()));
    }
    let label_tar = build_small_tar(&label_entries).await?;
    let key = tar_part_key(
        &backup_name,
        label_file_no,
        settings.compression.extension(),
    );
    uncompressed_size += label_tar.len() as i64;
    compressed_size += upload_bytes(settings, &storage, &key, label_tar).await? as i64;
    let now = Timestamp::now();
    for (name, _) in &label_entries {
        all_files.insert(
            (*name).to_string(),
            FileDescription {
                is_incremented: false,
                is_skipped: false,
                mtime: now,
                updates_count: 0,
                corrupt_blocks: None,
            },
        );
        tar_file_sets
            .entry(part_name.clone())
            .or_default()
            .push((*name).to_string());
    }

    let tablespace_spec = if tablespaces.is_empty() {
        None
    } else {
        let mut spec = TablespaceSpec::new(&data_directory);
        for (oid, location) in &tablespaces {
            spec.add(*oid, location);
        }
        Some(spec)
    };

    push_common::finalize_backup(Finalize {
        settings,
        storage: &storage,
        backup_name,
        start_lsn,
        end_lsn,
        pg_version,
        system_identifier,
        uncompressed_size,
        compressed_size,
        data_directory,
        tablespace_spec,
        tablespace_count: tablespaces.len(),
        all_files,
        tar_file_sets,
        pg_control_tee,
        parent: parent.as_ref(),
        delta_context: delta_context.as_ref(),
        args: &args,
        start_time,
        part_count: max_file_no,
    })
    .await
}

/// One packing worker: repeatedly steals a pre-batched part off the shared
/// receiver and packs it into a single part streamed to S3, until the producer
/// closes the channel
async fn pack_worker(
    batch_rx: Arc<Mutex<mpsc::Receiver<Vec<WalkEntry>>>>,
    counter: Arc<AtomicU32>,
    settings: Settings,
    storage: DynStorage,
    backup_name: String,
    delta_context: Option<DeltaContext>,
    verify: Option<VerifyOpts>,
) -> Result<WorkerResult> {
    let mut res = WorkerResult::default();
    loop {
        // recv() only awaits while the producer is mid-walk with nothing
        // buffered; a closed channel (walk done) yields None and ends the worker
        let batch = {
            let mut rx = batch_rx.lock().await;
            rx.recv().await
        };
        let Some(batch) = batch else { break };
        let file_no = counter.fetch_add(1, Ordering::SeqCst) + 1;
        res.max_file_no = res.max_file_no.max(file_no);
        let part_name = format!("part_{file_no:03}.tar");
        let key = tar_part_key(&backup_name, file_no, settings.compression.extension());

        // part bytes stream through the channel to a concurrent upload task
        let (byte_tx, byte_rx) = mpsc::channel::<std::io::Result<Bytes>>(4);
        let reader = ChannelReader::new(byte_rx);
        let upload = tokio::spawn(upload_part(reader, key, settings.clone(), storage.clone()));

        let counter_bytes = Arc::new(AtomicU64::new(0));
        let mut builder = Writer::new(PartWriter::new(byte_tx, counter_bytes.clone()));
        // Abort the upload if this worker errors or is cancelled before the part
        // is fully written, so it can't keep reading PGDATA / uploading after
        // backup-push has returned. Declared after `builder` so on drop it aborts
        // before the part channel closes (no finalize of a partial object)
        let upload = AbortOnDrop::new(upload);
        for e in &batch {
            let written = append_entry(
                &mut builder,
                e,
                &delta_context,
                settings.direct_io_block,
                verify,
                &mut res,
            )
            .await?;
            if written {
                res.tar_file_sets
                    .entry(part_name.clone())
                    .or_default()
                    .push(e.tar_path.clone());
            }
        }
        let mut writer = builder.finish().await.context("finish part")?;
        writer.shutdown().await.context("flush part")?;
        // Drop the writer (and its PollSender) to close the channel so the
        // upload's ChannelReader sees EOF; shutdown only flushes, it doesn't
        // close. Without this the upload never completes and the worker hangs
        drop(writer);

        // Count real tar bytes (headers, padding, dir entries), matching the
        // BASE_BACKUP path which counts its whole input archive stream rather
        // than logical file bodies
        res.uncompressed += counter_bytes.load(Ordering::Relaxed) as i64;
        res.compressed += upload.disarm().await.context("upload join")?? as i64;
    }
    Ok(res)
}

/// Append one walked entry to `builder`, recording per-file metadata. Returns
/// whether anything was written to the tar (delta-skipped files write nothing)
async fn append_entry(
    builder: &mut Writer<PartWriter>,
    e: &WalkEntry,
    delta_context: &Option<DeltaContext>,
    direct_io_block: Option<usize>,
    verify: Option<VerifyOpts>,
    res: &mut WorkerResult,
) -> Result<bool> {
    if matches!(e.kind, EntryKind::Dir) {
        let h = header(e, Kind::Directory, 0);
        builder
            .append(&h, tokio::io::empty())
            .await
            .with_context(|| format!("append dir {}", e.tar_path))?;
        return Ok(true);
    }

    match classify_for_delta(delta_context, &e.tar_path, e.size) {
        DeltaClass::Skip => {
            res.files.insert(
                e.tar_path.clone(),
                FileDescription {
                    is_incremented: false,
                    is_skipped: true,
                    mtime: mtime_dt(e.mtime),
                    updates_count: 0,
                    corrupt_blocks: None,
                },
            );
            Ok(false)
        }
        DeltaClass::Increment {
            mut header_bytes,
            mut blocks,
            mut total_size,
        } => {
            // WAL/summary candidates over-mark: every block touched in the window,
            // including pages settled below the parent's start LSN. Drop those to
            // match wal-g selectivity. One fd for prepass and body so a concurrent
            // unlink can't swap the file
            let format = delta_context
                .as_ref()
                .expect("increment implies delta context")
                .format;
            let parent_start_lsn = delta_context.as_ref().and_then(|c| c.parent_start_lsn);
            let cand_count = blocks.len();
            let abs = e.abs.clone();
            let cand = std::mem::take(&mut blocks);
            let (std_file, kept) = tokio::task::spawn_blocking(
                move || -> Result<(Option<std::fs::File>, Vec<u32>)> {
                    let file = match std::fs::File::open(&abs) {
                        Ok(f) => f,
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            return Ok((None, Vec::new()));
                        }
                        Err(err) => {
                            return Err(err).with_context(|| format!("open {}", abs.display()));
                        }
                    };
                    let kept = match parent_start_lsn {
                        Some(lsn) => filter_changed_blocks(&file, &cand, lsn.get())
                            .with_context(|| format!("page-lsn filter {}", abs.display()))?,
                        None => cand,
                    };
                    Ok((Some(file), kept))
                },
            )
            .await
            .context("join page-lsn filter")??;

            // Vanished mid-backup (DROP TABLE etc.); omit, matching wal-g
            let Some(std_file) = std_file else {
                tracing::warn!(
                    target: "backup_push",
                    "{} vanished during backup; skipping",
                    e.abs.display(),
                );
                return Ok(false);
            };

            // Filter only drops in order, so equal counts ⇒ unchanged set: keep
            // original header. Otherwise re-encode
            if kept.len() != cand_count {
                match increment_class_for_blocks(format, e.size, kept) {
                    DeltaClass::Increment {
                        header_bytes: h,
                        blocks: b,
                        total_size: t,
                    } => {
                        header_bytes = h;
                        blocks = b;
                        total_size = t;
                    }
                    _ => {
                        res.files.insert(
                            e.tar_path.clone(),
                            FileDescription {
                                is_incremented: false,
                                is_skipped: true,
                                mtime: mtime_dt(e.mtime),
                                updates_count: 0,
                                corrupt_blocks: None,
                            },
                        );
                        return Ok(false);
                    }
                }
            } else {
                blocks = kept;
            }

            // increment input reads every page up to last target, so all get checked
            let mut file = VerifyingReader::new(
                BufReader::with_capacity(FILE_READ_BUF, tokio::fs::File::from_std(std_file)),
                verify.and_then(|opts| PageChecker::for_file(&e.tar_path, e.size, opts)),
            );
            let h = header(e, Kind::Regular, total_size);
            let body = IncrementBodyReader::new(header_bytes, &mut file, blocks, e.size);
            builder
                .append(&h, body)
                .await
                .with_context(|| format!("append increment {}", e.tar_path))?;
            res.files.insert(
                e.tar_path.clone(),
                FileDescription {
                    is_incremented: true,
                    is_skipped: false,
                    mtime: mtime_dt(e.mtime),
                    updates_count: 0,
                    corrupt_blocks: finish_verify(file.checker, e).await?,
                },
            );
            Ok(true)
        }
        DeltaClass::Passthrough => {
            let Some(file) = open_walked(&e.abs, direct_io_block).await? else {
                return Ok(false);
            };
            let mut body = VerifyingReader::new(
                FixedSizeReader::new(file, e.size),
                verify.and_then(|opts| PageChecker::for_file(&e.tar_path, e.size, opts)),
            );
            let h = header(e, Kind::Regular, e.size);
            builder
                .append(&h, &mut body)
                .await
                .with_context(|| format!("append {}", e.tar_path))?;
            res.files.insert(
                e.tar_path.clone(),
                FileDescription {
                    is_incremented: false,
                    is_skipped: false,
                    mtime: mtime_dt(e.mtime),
                    updates_count: 0,
                    corrupt_blocks: finish_verify(body.checker, e).await?,
                },
            );
            Ok(true)
        }
    }
}

async fn finish_verify(
    checker: Option<PageChecker>,
    e: &WalkEntry,
) -> Result<Option<CorruptBlocksInfo>> {
    match checker {
        Some(c) => c.finish(&e.abs, &e.tar_path).await,
        None => Ok(None),
    }
}

/// Trim the WAL/summary candidate set to blocks whose on-disk page changed
/// at/after `parent_start_lsn` (wal-g `SelectNewValidPage` selectivity). One
/// positioned read of the 24-byte page header per candidate; a short read (file
/// truncated/torn since the walk) keeps the block, so the filter never drops a
/// possibly-changed page. `blocks` is ascending; the result preserves order, so
/// the caller can detect "nothing trimmed" by length alone
fn filter_changed_blocks(
    file: &std::fs::File,
    blocks: &[u32],
    parent_start_lsn: u64,
) -> std::io::Result<Vec<u32>> {
    use std::os::unix::fs::FileExt;
    let mut hdr = [0u8; PG_PAGE_HEADER_SIZE];
    let mut kept = Vec::with_capacity(blocks.len());
    for &b in blocks {
        let offset = b as u64 * delta::PG_PAGE_SIZE;
        match file.read_exact_at(&mut hdr, offset) {
            Ok(()) => {
                if page_changed_since(&hdr, parent_start_lsn) {
                    kept.push(b);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => kept.push(b),
            Err(e) => return Err(e),
        }
    }
    Ok(kept)
}

/// Open a walked file, tolerating it vanishing between the walk and the pack:
/// DROP TABLE unlinks a relation, pg_internal.init is recreated, etc. Returns
/// None on ENOENT so the caller omits it — matching wal-g, which skips a file
/// removed mid-backup; the unlink is in the WAL and replays on restore
async fn open_walked(abs: &Path, direct_io_block: Option<usize>) -> Result<Option<AsyncBufReader>> {
    let opened: std::io::Result<AsyncBufReader> = match direct_io_block {
        #[cfg(target_os = "linux")]
        Some(block) => DirectReader::open(abs.to_path_buf(), block)
            .await
            .map(|r| Box::pin(r) as _),
        _ => tokio::fs::File::open(abs)
            .await
            .map(|f| Box::pin(BufReader::with_capacity(FILE_READ_BUF, f)) as _),
    };
    match opened {
        Ok(r) => Ok(Some(r)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            tracing::warn!(
                target: "backup_push",
                "{} vanished during backup; skipping",
                abs.display(),
            );
            Ok(None)
        }
        Err(e) => Err(e).with_context(|| format!("open {}", abs.display())),
    }
}

fn header(e: &WalkEntry, kind: Kind, size: u64) -> Entry {
    Entry::new(&e.tar_path, kind, size, e.mode, e.mtime.max(0) as u64)
}

fn mtime_dt(secs: i64) -> Timestamp {
    Timestamp::from_unix(secs, 0)
}

/// Owns a spawned task handle and aborts it on drop unless `disarm`ed. Ensures
/// a per-part upload can't outlive its worker (on error or cancellation), which
/// would otherwise keep uploading after backup-push returned
struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    /// Take the handle back; the guard no longer aborts (caller awaits it)
    fn disarm(mut self) -> tokio::task::JoinHandle<T> {
        self.0.take().expect("disarm called once")
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

async fn upload_part(
    reader: ChannelReader,
    key: String,
    settings: Settings,
    storage: DynStorage,
) -> Result<u64> {
    let reader: AsyncBufReader = Box::pin(reader);
    let compressed =
        compression::encode_buffered(settings.compression, reader, settings.compression_level);
    let encrypted = settings.encrypt(compressed);
    let counter = Arc::new(AtomicU64::new(0));
    let counting = push_common::wrap_counted_reader(encrypted, counter.clone());
    let throttled = settings.throttle_network(counting);
    storage
        .put(&key, throttled, None)
        .await
        .with_context(|| format!("put {key}"))?;
    Ok(counter.load(Ordering::Relaxed))
}

/// Compress+encrypt a small in-memory tar and PUT it; returns compressed bytes
async fn upload_bytes(
    settings: &Settings,
    storage: &DynStorage,
    key: &str,
    bytes: Bytes,
) -> Result<u64> {
    let raw: AsyncReader = Box::pin(std::io::Cursor::new(bytes.to_vec()));
    let compressed = compression::encode(settings.compression, raw, settings.compression_level);
    let encrypted = settings.encrypt(compressed);
    let counter = Arc::new(AtomicU64::new(0));
    let counting = push_common::wrap_counted_reader(encrypted, counter.clone());
    let throttled = settings.throttle_network(counting);
    storage
        .put(key, throttled, None)
        .await
        .with_context(|| format!("put {key}"))?;
    Ok(counter.load(Ordering::Relaxed))
}

async fn build_pg_control_tar(abs: &Path) -> Result<Bytes> {
    let data = tokio::fs::read(abs)
        .await
        .with_context(|| format!("read {}", abs.display()))?;
    // leading-slash name matches wal-g
    let h = Entry::new(
        TAR_PG_CONTROL_ENTRY,
        Kind::Regular,
        data.len() as u64,
        0o600,
        0,
    );
    let mut b = Writer::new(Vec::new());
    b.append(&h, &data[..])
        .await
        .context("append pg_control tee")?;
    let buf = b.finish().await.context("finish pg_control tar")?;
    Ok(Bytes::from(buf))
}

async fn build_small_tar(entries: &[(&str, &str)]) -> Result<Bytes> {
    let mut b = Writer::new(Vec::new());
    for (name, content) in entries {
        let h = Entry::new(*name, Kind::Regular, content.len() as u64, 0o600, 0);
        b.append(&h, content.as_bytes()).await?;
    }
    let buf = b.finish().await.context("finish tar")?;
    Ok(Bytes::from(buf))
}

// ─── filesystem walk ────────────────────────────────────────────────────────

fn walk_data_dir(
    pgdata: &Path,
    tar_size: u64,
    tx: mpsc::Sender<Vec<WalkEntry>>,
) -> Result<WalkMeta> {
    let mut out = WalkSink {
        batcher: Batcher::new(tar_size, tx),
        tablespaces: Vec::new(),
        pg_control: None,
    };
    walk_dir(pgdata, "", &mut out)?;
    out.batcher.flush()?;
    Ok(WalkMeta {
        tablespaces: out.tablespaces,
        pg_control: out.pg_control,
        entry_count: out.batcher.count,
    })
}

fn walk_dir(dir: &Path, rel_prefix: &str, out: &mut WalkSink) -> Result<()> {
    let read = match std::fs::read_dir(dir) {
        Ok(read) => read,
        // dropped database or tablespace, WAL replay removes it anyway
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !rel_prefix.is_empty() => {
            return Ok(());
        }
        Err(e) => return Err(e).with_context(|| format!("read_dir {}", dir.display())),
    };
    for entry in read {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let ft = entry.file_type()?;
        let rel = if rel_prefix.is_empty() {
            name.clone()
        } else {
            format!("{rel_prefix}/{name}")
        };
        let abs = entry.path();

        if ft.is_symlink() {
            // Only pg_tblspc/<oid> symlinks matter: record the tablespace and
            // walk its target remapped under pg_tblspc/<oid>/
            if rel_prefix == "pg_tblspc"
                && let Ok(oid) = name.parse::<u32>()
            {
                let target = std::fs::read_link(&abs)
                    .with_context(|| format!("readlink {}", abs.display()))?;
                // DROP TABLESPACE keeps location dir, so missing one is unmounted
                std::fs::metadata(&target)
                    .with_context(|| format!("tablespace {oid} at {}", target.display()))?;
                out.tablespaces.push((oid, target.display().to_string()));
                walk_dir(&target, &rel, out)?;
            } else if rel == "pg_wal"
                && let Ok(meta) = std::fs::metadata(&abs)
                && meta.is_dir()
            {
                // initdb --waldir links pg_wal elsewhere, PG won't start without
                // it, so emit empty dir like BASE_BACKUP does
                out.batcher.push(WalkEntry {
                    kind: EntryKind::Dir,
                    tar_path: rel,
                    abs,
                    size: 0,
                    mode: meta.permissions().mode(),
                    mtime: mtime_secs(&meta),
                })?;
            }
            continue;
        }

        let excluded = EXCLUDED.contains(&name.as_str());

        // Resolve file drops before stat: an excluded file (eg pg_internal.init)
        // can vanish between readdir and stat, so stat'ing it would fail the
        // walk for a file we discard anyway. pg_control rides only in
        // pg_control.tar (applied last on restore), never a regular entry
        if ft.is_file() {
            if excluded {
                continue;
            }
            if rel == PG_CONTROL_ENTRY {
                out.pg_control = Some(abs);
                continue;
            }
        }

        let meta = match entry.metadata() {
            Ok(m) => m,
            // vanished between readdir and stat (eg DROP TABLE); the removal is
            // in the WAL and replays on restore, so dropping it stays consistent
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("stat {}", abs.display())),
        };
        let mode = meta.permissions().mode();
        let mtime = mtime_secs(&meta);

        if ft.is_dir() {
            // Emit the dir entry even when excluded so it exists on restore,
            // but don't recurse into excluded dirs
            out.batcher.push(WalkEntry {
                kind: EntryKind::Dir,
                tar_path: rel.clone(),
                abs: abs.clone(),
                size: 0,
                mode,
                mtime,
            })?;
            if !excluded {
                walk_dir(&abs, &rel, out)?;
            }
        } else if ft.is_file() {
            out.batcher.push(WalkEntry {
                kind: EntryKind::File,
                tar_path: rel,
                abs,
                size: meta.len(),
                mode,
                mtime,
            })?;
        }
    }
    Ok(())
}

fn mtime_secs(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// ─── pg_backup_start / pg_backup_stop ───────────────────────────────────────

async fn backup_start(conn: &mut ReplicationConn, label: &str, fast: bool) -> Result<u64> {
    let sql = format!("SELECT pg_backup_start('{}', {fast})", sql_lit(label));
    let rows = conn.query_rows(&sql).await.context("pg_backup_start")?;
    let lsn = first_col(&rows).ok_or_else(|| anyhow!("pg_backup_start returned no LSN"))?;
    parse_pg_lsn(&lsn).context("parse start LSN")
}

/// Returns (end_lsn, backup_label, tablespace_map)
async fn backup_stop(
    conn: &mut ReplicationConn,
    server_wait: bool,
) -> Result<(u64, String, String)> {
    let sql = format!("SELECT lsn::text, labelfile, spcmapfile FROM pg_backup_stop({server_wait})");
    let rows = conn.query_rows(&sql).await.context("pg_backup_stop")?;
    let row = rows
        .first()
        .ok_or_else(|| anyhow!("pg_backup_stop returned no row"))?;
    let lsn = row
        .first()
        .and_then(|c| c.clone())
        .ok_or_else(|| anyhow!("pg_backup_stop returned no LSN"))?;
    let labelfile = row.get(1).and_then(|c| c.clone()).unwrap_or_default();
    let spcmapfile = row.get(2).and_then(|c| c.clone()).unwrap_or_default();
    Ok((
        parse_pg_lsn(&lsn).context("parse end LSN")?,
        labelfile,
        spcmapfile,
    ))
}

async fn query_u64(conn: &mut ReplicationConn, sql: &str) -> Result<u64> {
    let rows = conn.query_rows(sql).await?;
    first_col(&rows)
        .ok_or_else(|| anyhow!("`{sql}` returned no value"))?
        .trim()
        .parse()
        .with_context(|| format!("parse u64 from `{sql}`"))
}

async fn show_setting(conn: &mut ReplicationConn, name: &str) -> Result<String> {
    let rows = conn.query_rows(&format!("SHOW {name}")).await?;
    first_col(&rows).ok_or_else(|| anyhow!("SHOW {name} returned no rows"))
}

fn first_col(rows: &[Vec<Option<String>>]) -> Option<String> {
    rows.first().and_then(|r| r.first()).and_then(|c| c.clone())
}

fn sql_lit(s: &str) -> String {
    s.replace('\'', "''")
}

#[allow(clippy::too_many_arguments)]
async fn build_delta_context(
    settings: &Settings,
    storage: &DynStorage,
    parent: Option<&delta::PrevBackupInfo>,
    args: &PushArgs,
    increment_format: IncrementFormat,
    pgdata: &Path,
    system_identifier: u64,
    timeline: u32,
    start_lsn: u64,
) -> Option<DeltaContext> {
    let p = parent.filter(|p| p.is_base_for(system_identifier, timeline, start_lsn))?;
    let map = if args.delta_from_wal_summaries {
        push_common::build_delta_map_from_summaries(
            settings,
            storage,
            Some(pgdata),
            timeline,
            p.start_lsn,
            start_lsn,
        )
        .await
    } else {
        // Serve the walk from the local pg_wal; the archive is the fallback for
        // segments PG has already recycled
        let wal_dir = pgdata.join("pg_wal");
        delta::build_delta_map_from_wal(
            settings,
            storage,
            p.timeline,
            p.start_lsn,
            start_lsn,
            settings.compression,
            Some(&wal_dir),
        )
        .await
    };
    match map {
        Ok(map) => {
            tracing::info!(
                target: "backup_push",
                "delta map: {} dirty page(s)",
                map.len(),
            );
            Some(DeltaContext {
                map: Arc::new(map),
                format: increment_format,
                parent_files: p.parent_files.clone(),
                // fs source reads page headers to trim blocks settled below
                // the parent (page-LSN final-state filter, wal-g selectivity)
                parent_start_lsn: NonZeroU64::new(p.start_lsn),
            })
        }
        Err(e) => {
            tracing::warn!(
                target: "backup_push",
                "delta map build failed ({e:#}); producing a full backup",
            );
            None
        }
    }
}

// ─── fixed-size body reader ─────────────────────────────────────────────────

/// Emits exactly `remaining` bytes from `inner`: truncates if the file grew,
/// zero-pads if it shrank, since a file can change between stat and read under
/// pg_backup_start. Keeps the tar body length matching the header size
struct FixedSizeReader<R> {
    inner: R,
    remaining: u64,
    inner_eof: bool,
}

impl<R> FixedSizeReader<R> {
    fn new(inner: R, size: u64) -> Self {
        Self {
            inner,
            remaining: size,
            inner_eof: false,
        }
    }
}

impl<R: AsyncBufRead + Unpin> AsyncBufRead for FixedSizeReader<R> {
    fn poll_fill_buf(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<std::io::Result<&[u8]>> {
        let me = self.get_mut();
        let want = usize::try_from(me.remaining).unwrap_or(usize::MAX);
        if want == 0 {
            return Poll::Ready(Ok(&[]));
        }
        if !me.inner_eof {
            let buf = ready!(Pin::new(&mut me.inner).poll_fill_buf(cx))?;
            if !buf.is_empty() {
                return Poll::Ready(Ok(&buf[..buf.len().min(want)]));
            }
            // file shorter than recorded size: pad the rest with zeros
            me.inner_eof = true;
        }
        Poll::Ready(Ok(&ZERO_PAGE[..ZERO_PAGE.len().min(want)]))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let me = self.get_mut();
        if !me.inner_eof {
            Pin::new(&mut me.inner).consume(amt);
        }
        me.remaining -= amt as u64;
    }
}

impl<R: AsyncBufRead + Unpin> AsyncRead for FixedSizeReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        poll_read_via_fill_buf(self, cx, out)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;

    use super::*;
    use crate::compression::Method;
    use crate::storage::fs::FsStorage;
    use tokio::io::AsyncReadExt;

    fn write_file(root: &Path, rel: &str, content: &[u8]) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, content).unwrap();
    }

    /// Run the streaming walk to completion and flatten every batch back into one
    /// entry list, for tests that inspect the walk's output rather than pack it
    async fn walk_collect(root: &Path, tar_size: u64) -> (Vec<WalkEntry>, WalkMeta) {
        let (tx, mut rx) = mpsc::channel::<Vec<WalkEntry>>(1024);
        let root = root.to_path_buf();
        let handle = tokio::task::spawn_blocking(move || walk_data_dir(&root, tar_size, tx));
        let mut entries = Vec::new();
        while let Some(batch) = rx.recv().await {
            entries.extend(batch);
        }
        let meta = handle.await.unwrap().unwrap();
        (entries, meta)
    }

    /// Walk into a shared receiver for driving `pack_worker`. Buffers every batch
    /// (test inputs are tiny), then drops the sender so the worker sees EOF
    async fn walk_batches(
        root: &Path,
        tar_size: u64,
    ) -> Arc<Mutex<mpsc::Receiver<Vec<WalkEntry>>>> {
        let (tx, rx) = mpsc::channel::<Vec<WalkEntry>>(1024);
        let root = root.to_path_buf();
        tokio::task::spawn_blocking(move || walk_data_dir(&root, tar_size, tx))
            .await
            .unwrap()
            .unwrap();
        Arc::new(Mutex::new(rx))
    }

    #[test]
    fn is_pgdata_dir_detects_marker() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!is_pgdata_dir(dir.path()));
        std::fs::write(dir.path().join("PG_VERSION"), b"16").unwrap();
        assert!(is_pgdata_dir(dir.path()));
    }

    #[tokio::test]
    async fn walk_excludes_dirs_files_and_tees_pg_control() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_file(root, "PG_VERSION", b"16");
        write_file(root, "base/1/1234", b"relation");
        write_file(root, "global/pg_control", b"control");
        write_file(root, "global/pg_internal.init", b"relcache");
        write_file(root, "base/1/pg_internal.init", b"relcache");
        write_file(root, "pg_wal/000000010000000000000001", b"walseg");
        write_file(root, "postmaster.pid", b"123");
        write_file(root, "standby.signal", b"");
        write_file(root, "recovery.signal", b"");

        let (entries, meta) = walk_collect(root, u64::MAX).await;
        let paths: std::collections::HashSet<&str> =
            entries.iter().map(|e| e.tar_path.as_str()).collect();

        assert!(paths.contains("PG_VERSION"));
        assert!(paths.contains("base/1/1234"));
        // excluded dir present as an (empty) entry, its contents are not
        assert!(paths.contains("pg_wal"));
        assert!(!paths.iter().any(|p| p.starts_with("pg_wal/")));
        // excluded file dropped entirely
        assert!(!paths.contains("postmaster.pid"));
        // pg_internal.init churns under relcache invalidation; dropped in every
        // directory (global + per-database) so a stat→open can't race a vanish
        assert!(!paths.iter().any(|p| p.ends_with("pg_internal.init")));
        // signal files dropped so a restore controls its own recovery state
        assert!(!paths.contains("standby.signal"));
        assert!(!paths.contains("recovery.signal"));
        // pg_control rides only in the tee, never a regular entry
        assert!(!paths.contains("global/pg_control"));
        assert_eq!(meta.pg_control, Some(root.join("global/pg_control")));

        let pg_wal = entries.iter().find(|e| e.tar_path == "pg_wal").unwrap();
        assert!(matches!(pg_wal.kind, EntryKind::Dir));
    }

    #[tokio::test]
    async fn walk_rejects_unmounted_tablespace() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"16");
        std::fs::create_dir_all(root.join("pg_tblspc")).unwrap();
        let unmounted = dir.path().join("unmounted");
        std::os::unix::fs::symlink(&unmounted, root.join("pg_tblspc/16384")).unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let err = tokio::task::spawn_blocking(move || walk_data_dir(&root, u64::MAX, tx))
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(
            err.to_string().starts_with("tablespace 16384 at "),
            "{err:#}"
        );
    }

    #[test]
    fn walk_skips_dir_dropped_mid_walk() {
        let dir = tempfile::tempdir().unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let mut out = WalkSink {
            batcher: Batcher::new(u64::MAX, tx),
            tablespaces: Vec::new(),
            pg_control: None,
        };
        walk_dir(&dir.path().join("16384"), "base/16384", &mut out).unwrap();
        assert_eq!(out.batcher.count, 0);
    }

    #[tokio::test]
    async fn walk_keeps_symlinked_pg_wal_as_dir() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"16");
        write_file(dir.path(), "wal/000000010000000000000001", b"walseg");
        write_file(dir.path(), "elsewhere", b"");
        std::os::unix::fs::symlink(dir.path().join("wal"), root.join("pg_wal")).unwrap();
        // other links, and pg_wal linked to file, stay dropped
        std::os::unix::fs::symlink(dir.path().join("wal"), root.join("other")).unwrap();
        let file_root = dir.path().join("filelink");
        write_file(&file_root, "PG_VERSION", b"16");
        std::os::unix::fs::symlink(dir.path().join("elsewhere"), file_root.join("pg_wal")).unwrap();

        let (entries, _) = walk_collect(&root, u64::MAX).await;
        let mut paths: Vec<&str> = entries.iter().map(|e| e.tar_path.as_str()).collect();
        paths.sort_unstable();
        assert_eq!(paths, ["PG_VERSION", "pg_wal"]);
        let pg_wal = entries.iter().find(|e| e.tar_path == "pg_wal").unwrap();
        assert!(matches!(pg_wal.kind, EntryKind::Dir));
        let (entries, _) = walk_collect(&file_root, u64::MAX).await;
        assert_eq!(entries.len(), 1);
    }

    /// pg_tblspc/<oid> symlinks: record (oid, on-disk target) and remap the
    /// target's contents under pg_tblspc/<oid>/ in the tar
    #[tokio::test]
    async fn walk_remaps_tablespace_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"16");
        write_file(&root, "global/pg_control", b"control");

        // external tablespace location holding a relation file
        let ts = dir.path().join("tblspc_a");
        write_file(&ts, "PG_16_202307071/16400/12345", &[9u8; 100]);
        std::fs::create_dir_all(root.join("pg_tblspc")).unwrap();
        std::os::unix::fs::symlink(&ts, root.join("pg_tblspc/16384")).unwrap();

        let (entries, meta) = walk_collect(&root, u64::MAX).await;
        let paths: std::collections::HashSet<&str> =
            entries.iter().map(|e| e.tar_path.as_str()).collect();

        // tablespace recorded by oid → on-disk target
        assert_eq!(meta.tablespaces, vec![(16384u32, ts.display().to_string())]);
        // pg_tblspc dir emitted; target contents remapped beneath the oid
        assert!(paths.contains("pg_tblspc"));
        assert!(paths.contains("pg_tblspc/16384/PG_16_202307071/16400/12345"));
        // symlinked relation file points back at its real on-disk location
        let rel = entries
            .iter()
            .find(|e| e.tar_path == "pg_tblspc/16384/PG_16_202307071/16400/12345")
            .unwrap();
        assert!(matches!(rel.kind, EntryKind::File));
        assert_eq!(rel.size, 100);
        assert_eq!(rel.abs, ts.join("PG_16_202307071/16400/12345"));
    }

    fn file_entry(path: &str, size: u64) -> WalkEntry {
        WalkEntry {
            kind: EntryKind::File,
            tar_path: path.into(),
            abs: PathBuf::new(),
            size,
            mode: 0o644,
            mtime: 0,
        }
    }

    #[tokio::test]
    async fn batcher_rotation() {
        // threshold 100: [40, 40] fits one part; next 40 alone; oversize 500 alone
        let (tx, mut rx) = mpsc::channel::<Vec<WalkEntry>>(64);
        // blocking_send must run off the runtime; flush on drop is via explicit flush
        tokio::task::spawn_blocking(move || {
            let mut b = Batcher::new(100, tx);
            for e in [
                file_entry("a", 40),
                file_entry("b", 40),
                file_entry("c", 40),
                file_entry("big", 500),
                file_entry("d", 10),
            ] {
                b.push(e).unwrap();
            }
            b.flush().unwrap();
        })
        .await
        .unwrap();

        let mut batches: Vec<Vec<String>> = Vec::new();
        while let Some(batch) = rx.recv().await {
            batches.push(batch.iter().map(|e| e.tar_path.clone()).collect());
        }
        let got: Vec<Vec<&str>> = batches
            .iter()
            .map(|b| b.iter().map(String::as_str).collect())
            .collect();
        assert_eq!(got, vec![vec!["a", "b"], vec!["c"], vec!["big"], vec!["d"]]);
    }

    #[tokio::test]
    async fn fixed_size_reader_truncates_and_pads() {
        // truncate: 6 bytes available, want 4
        let mut r = FixedSizeReader::new(std::io::Cursor::new(b"abcdef".to_vec()), 4);
        let mut out = Vec::new();
        r.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"abcd");

        // pad: 3 bytes available, want 6 → zero-filled tail
        let mut r = FixedSizeReader::new(std::io::Cursor::new(b"abc".to_vec()), 6);
        let mut out = Vec::new();
        r.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"abc\0\0\0");
    }

    /// walk → concurrent pack → read parts back: every file & dir survives
    /// byte-clean through the async packer (uncompressed for a simple check)
    #[tokio::test]
    async fn pack_roundtrip_to_storage() {
        pack_roundtrip(None).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn pack_roundtrip_direct_io() {
        use crate::pg::backup::direct_read;
        if direct_read::temp_dir_supports_o_direct() {
            pack_roundtrip(Some(2 * direct_read::ALIGN)).await;
        }
    }

    async fn pack_roundtrip(direct_io_block: Option<usize>) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"16");
        write_file(&root, "base/1/1234", &vec![7u8; 5000]);
        write_file(&root, "base/1/5678", b"small");
        write_file(&root, "global/123", &vec![3u8; 9000]);
        write_file(&root, "pg_wal/seg", b"excluded");

        // expected file bodies (pg_wal/seg is excluded by the walk)
        let expect: std::collections::HashMap<String, Vec<u8>> = [
            ("PG_VERSION".to_string(), b"16".to_vec()),
            ("base/1/1234".to_string(), vec![7u8; 5000]),
            ("base/1/5678".to_string(), b"small".to_vec()),
            ("global/123".to_string(), vec![3u8; 9000]),
        ]
        .into_iter()
        .collect();

        let store_dir = tempfile::tempdir().unwrap();
        let storage: DynStorage = Arc::new(FsStorage::new(store_dir.path()).unwrap());
        let settings = Settings {
            compression: Method::None,
            direct_io_block,
            ..Default::default()
        };

        let batch_rx = walk_batches(&root, 4096).await;
        let counter = Arc::new(AtomicU32::new(0));
        let name = "base_test";
        let res = pack_worker(
            batch_rx,
            counter,
            settings,
            storage.clone(),
            name.to_string(),
            None,
            None,
        )
        .await
        .unwrap();
        assert!(res.max_file_no >= 1);

        // read every emitted part & collect file bodies
        let mut got: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
        let mut part_bytes_total: u64 = 0;
        for file_no in 1..=res.max_file_no {
            let key = tar_part_key(name, file_no, "");
            let mut body = storage.get(&key).await.unwrap();
            let mut bytes = Vec::new();
            body.read_to_end(&mut bytes).await.unwrap();
            part_bytes_total += bytes.len() as u64;
            let mut ar = tar::Archive::new(&bytes[..]);
            for e in ar.entries().unwrap() {
                let mut e = e.unwrap();
                let p = e.path().unwrap().to_string_lossy().into_owned();
                if e.header().entry_type().is_dir() {
                    continue;
                }
                let mut c = Vec::new();
                e.read_to_end(&mut c).unwrap();
                got.insert(p, c);
            }
        }

        assert_eq!(got.len(), expect.len(), "file count mismatch: {got:?}");
        for (path, content) in &expect {
            assert_eq!(got.get(path), Some(content), "mismatch for {path}");
        }
        // excluded file never made it into a part
        assert!(!got.contains_key("pg_wal/seg"));
        // uncompressed_size counts real tar bytes (headers, padding, dir
        // entries), not just logical file bodies: with Method::None the stored
        // part bytes equal the tar bytes the PartWriter counted
        assert_eq!(
            res.uncompressed as u64, part_bytes_total,
            "uncompressed must equal actual tar part bytes"
        );
    }

    #[tokio::test]
    async fn open_walked_tolerates_missing() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let present = dir.path().join("here");
        std::fs::write(&present, b"x").unwrap();
        assert!(open_walked(&present, None).await.unwrap().is_some());
        assert!(
            open_walked(&dir.path().join("gone"), None)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// A relation unlinked between walk and pack (DROP TABLE) is dropped from the
    /// backup without failing the part, matching wal-g
    #[tokio::test]
    async fn pack_skips_file_removed_after_walk() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"16");
        write_file(&root, "base/1/1234", b"relation");
        write_file(&root, "base/1/5678", b"dropme");

        // walk records the file, then simulate DROP TABLE before the pack opens it
        let batch_rx = walk_batches(&root, 4096).await;
        std::fs::remove_file(root.join("base/1/5678")).unwrap();

        let store_dir = tempfile::tempdir().unwrap();
        let storage: DynStorage = Arc::new(FsStorage::new(store_dir.path()).unwrap());
        let settings = Settings {
            compression: Method::None,
            ..Default::default()
        };
        let res = pack_worker(
            batch_rx,
            Arc::new(AtomicU32::new(0)),
            settings,
            storage,
            "base_drop".to_string(),
            None,
            None,
        )
        .await
        .unwrap();

        assert!(res.files.contains_key("base/1/1234"));
        assert!(!res.files.contains_key("base/1/5678"));
    }

    // ─── page-LSN final-state filter (item 3) ───────────────────────────────

    const PAGE: usize = delta::PG_PAGE_SIZE as usize;

    /// One paged relation file with a valid header per block carrying the given
    /// LSN. Bytes past the header are zero — enough for the filter & wi1 decode
    fn paged_file_with_lsns(lsns: &[u64]) -> Vec<u8> {
        let mut body = vec![0u8; lsns.len() * PAGE];
        for (i, &lsn) in lsns.iter().enumerate() {
            let o = i * PAGE;
            body[o..o + 4].copy_from_slice(&((lsn >> 32) as u32).to_le_bytes()); // pd_lsn hi
            body[o + 4..o + 8].copy_from_slice(&(lsn as u32).to_le_bytes()); // pd_lsn lo
            body[o + 12..o + 14].copy_from_slice(&24u16.to_le_bytes()); // pd_lower
            body[o + 14..o + 16].copy_from_slice(&(PAGE as u16).to_le_bytes()); // pd_upper
            body[o + 16..o + 18].copy_from_slice(&(PAGE as u16).to_le_bytes()); // pd_special
            body[o + 18..o + 20].copy_from_slice(&(0x2000u16 | 4).to_le_bytes()); // BLCKSZ|v4
        }
        body
    }

    #[test]
    fn filter_changed_blocks_drops_settled() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rel");
        std::fs::write(&path, paged_file_with_lsns(&[100, 150, 250, 300])).unwrap();
        let f = std::fs::File::open(&path).unwrap();

        // parent start 200: blocks 0,1 settled below ⇒ dropped; 2,3 kept
        assert_eq!(
            filter_changed_blocks(&f, &[0, 1, 2, 3], 200).unwrap(),
            vec![2, 3]
        );
        // all candidates below parent ⇒ empty
        assert!(filter_changed_blocks(&f, &[0, 1], 200).unwrap().is_empty());
        // candidate past EOF (file has 4 blocks): short read keeps it
        assert_eq!(filter_changed_blocks(&f, &[9], 200).unwrap(), vec![9]);
    }

    fn rel(db: u32, rel_node: u32) -> crate::pg::walparser::RelFileNode {
        crate::pg::walparser::RelFileNode {
            spc_node: delta::DEFAULT_SPC_NODE,
            db_node: db,
            rel_node,
        }
    }

    /// End-to-end through pack_worker: a paged file whose WAL-candidate blocks
    /// include one settled below the parent (trimmed out of the increment) and a
    /// file whose only candidate settled below (skipped entirely)
    #[tokio::test]
    async fn delta_page_lsn_filter_trims_and_skips() {
        use crate::pg::backup::delta::PagedFileDeltaMap;
        use crate::pg::backup::increment::read_increment_header;
        use crate::pg::walparser::BlockLocation;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"16");
        // trimmed: blocks 1 (lsn 150 < 200, drop) & 3 (lsn 300, keep)
        write_file(
            &root,
            "base/16384/16400",
            &paged_file_with_lsns(&[100, 150, 100, 300]),
        );
        // skipped: only dirty block 1 (lsn 150 < 200) settled below parent
        write_file(&root, "base/16384/16401", &paged_file_with_lsns(&[50, 150]));

        let mut map = PagedFileDeltaMap::new();
        map.add_location(BlockLocation {
            rel: rel(16384, 16400),
            block_no: 1,
        });
        map.add_location(BlockLocation {
            rel: rel(16384, 16400),
            block_no: 3,
        });
        map.add_location(BlockLocation {
            rel: rel(16384, 16401),
            block_no: 1,
        });

        let parent_files: Arc<std::collections::HashSet<String>> = Arc::new(
            ["base/16384/16400", "base/16384/16401"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
        );
        let ctx = DeltaContext {
            map: Arc::new(map),
            format: IncrementFormat::Wi1,
            parent_files,
            parent_start_lsn: NonZeroU64::new(200),
        };

        let batch_rx = walk_batches(&root, 1 << 30).await;
        let store_dir = tempfile::tempdir().unwrap();
        let storage: DynStorage = Arc::new(FsStorage::new(store_dir.path()).unwrap());
        let settings = Settings {
            compression: Method::None,
            ..Default::default()
        };
        let name = "base_delta";
        let res = pack_worker(
            batch_rx,
            Arc::new(AtomicU32::new(0)),
            settings,
            storage.clone(),
            name.to_string(),
            Some(ctx),
            None,
        )
        .await
        .unwrap();

        // 16400 trimmed to an increment; 16401 settled-only ⇒ skipped
        let m400 = res.files.get("base/16384/16400").expect("16400 meta");
        assert!(m400.is_incremented && !m400.is_skipped);
        let m401 = res.files.get("base/16384/16401").expect("16401 meta");
        assert!(m401.is_skipped && !m401.is_incremented);

        // Decode the 16400 increment from the emitted parts: only block 3 survives
        let mut inc_blocks = None;
        for file_no in 1..=res.max_file_no {
            let key = tar_part_key(name, file_no, "");
            let mut bytes = Vec::new();
            storage
                .get(&key)
                .await
                .unwrap()
                .read_to_end(&mut bytes)
                .await
                .unwrap();
            let mut ar = tar::Archive::new(&bytes[..]);
            for e in ar.entries().unwrap() {
                let mut e = e.unwrap();
                if e.path().unwrap().to_string_lossy() == "base/16384/16400" {
                    let mut body = Vec::new();
                    e.read_to_end(&mut body).unwrap();
                    let h = read_increment_header(&body[..]).unwrap();
                    inc_blocks = Some(h.blocks);
                }
                // 16401 was skipped: it must not appear in any part
                assert_ne!(e.path().unwrap().to_string_lossy(), "base/16384/16401");
            }
        }
        assert_eq!(inc_blocks, Some(vec![3]), "settled block 1 must be trimmed");
    }

    use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store, put_sentinel, trace_all};
    use crate::pg::backup::test_pg::{Reply, row, serve};
    use crate::pg::backup::{
        BackupSentinelDto, BackupSentinelDtoV2, FilesMetadataDto, fetch_sentinel,
        files_metadata_key,
    };

    const START_LSN: u64 = 0x0300_0028;

    /// Serve backup SQL over a local socket. Use `stop` to answer `pg_backup_stop`.
    async fn fake_pg(version: &'static str, stop: fn() -> Reply) -> PgConfig {
        fake_pg_checksums(version, stop, "on").await
    }

    async fn fake_pg_checksums(
        version: &'static str,
        stop: fn() -> Reply,
        data_checksums: &'static str,
    ) -> PgConfig {
        serve(version, move |q| {
            if q == "SHOW data_checksums" {
                row(&[data_checksums])
            } else if q.contains("pg_control_system") {
                row(&["7"])
            } else if q.contains("pg_control_checkpoint") {
                row(&["1"])
            } else if q.contains("pg_backup_start") {
                row(&["0/3000028"])
            } else {
                assert!(q.contains("pg_backup_stop"), "unscripted query {q}");
                stop()
            }
        })
        .await
    }

    fn stop_with_spcmap() -> Reply {
        row(&[
            "0/3000100",
            "START WAL LOCATION: 0/3000028\n",
            "16384 /ts\n",
        ])
    }

    fn sql_settings() -> Settings {
        Settings {
            compression: Method::None,
            ..Default::default()
        }
    }

    fn push_args(pgdata: &Path) -> PushArgs {
        PushArgs {
            pgdata: Some(pgdata.to_path_buf()),
            ..Default::default()
        }
    }

    fn tar_names(bytes: &[u8]) -> Vec<String> {
        let mut ar = tar::Archive::new(bytes);
        ar.entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect()
    }

    /// Save `tablespace_map` from `pg_backup_stop`. Skip sockets and
    /// symlinks outside `pg_tblspc`.
    #[tokio::test]
    async fn handle_full_backup_ships_tablespace_map() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"17");
        write_file(&root, "base/1/1234", b"rel");
        std::fs::create_dir_all(root.join("pg_logical")).unwrap();
        std::os::unix::fs::symlink(root.join("PG_VERSION"), root.join("pg_logical/ln")).unwrap();
        let _sock = std::os::unix::net::UnixListener::bind(root.join("sock")).unwrap();
        let ts = dir.path().join("ts");
        write_file(&ts, "PG_17_202406281/1/5", b"spc");
        std::fs::create_dir_all(root.join("pg_tblspc")).unwrap();
        std::os::unix::fs::symlink(&ts, root.join("pg_tblspc/16384")).unwrap();

        let store = fs_store(&dir.path().join("store"));
        let cfg = fake_pg("17.2", stop_with_spcmap).await;
        let args = PushArgs {
            full: true,
            tar_size_threshold: 1 << 20,
            ..push_args(&root)
        };
        handle(&sql_settings(), store.clone(), args, cfg)
            .await
            .unwrap();

        let name = format_backup_name(1, START_LSN, crate::pg::wal::segment::wal_segment_size());
        let sentinel = fetch_sentinel(&store, &name).await.unwrap();
        let spec = sentinel.sentinel.tablespace_spec.unwrap();
        assert_eq!(spec.tablespace_names, ["16384"]);
        assert_eq!(spec.locations["16384"].location, ts.display().to_string());
        let mut part = Vec::new();
        let mut r = store.get(&tar_part_key(&name, 2, "")).await.unwrap();
        r.read_to_end(&mut part).await.unwrap();
        assert_eq!(tar_names(&part), ["backup_label", "tablespace_map"]);
        let mut data = Vec::new();
        let mut r = store.get(&tar_part_key(&name, 1, "")).await.unwrap();
        r.read_to_end(&mut data).await.unwrap();
        let names = tar_names(&data);
        assert!(names.contains(&"base/1/1234".to_string()), "{names:?}");
        assert!(
            !names.iter().any(|n| n.contains("ln") || n == "sock"),
            "{names:?}"
        );
    }

    /// Block 1 of base/1/1234 and block 0 of segment .1 carry bad checksums
    async fn push_verified(data_checksums: &'static str) -> FilesMetadataDto {
        use crate::pg::backup::page_verify::valid_page;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"17");
        let mut rel = valid_page(0, 1);
        let mut bad = valid_page(1, 2);
        bad[100] ^= 1;
        rel.extend(bad);
        write_file(&root, "base/1/1234", &rel);
        write_file(&root, "base/1/1234.1", &valid_page(0, 3));
        write_file(&root, "base/1/1234_fsm", &valid_page(9, 4));

        let store = fs_store(&dir.path().join("store"));
        let cfg = fake_pg_checksums("17.2", stop_with_spcmap, data_checksums).await;
        let args = PushArgs {
            full: true,
            verify_page_checksums: Some(VerifyOpts {
                retry: true,
                store_all: false,
            }),
            ..push_args(&root)
        };
        handle(&sql_settings(), store.clone(), args, cfg)
            .await
            .unwrap();
        let name = format_backup_name(1, START_LSN, crate::pg::wal::segment::wal_segment_size());
        crate::pg::backup::load_json(&store, &files_metadata_key(&name), 1 << 20)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn handle_verify_records_corrupt_blocks() {
        let meta = push_verified("on").await;
        let corrupt = |p: &str| meta.files[p].corrupt_blocks.clone().map(|c| c.some);
        assert_eq!(corrupt("base/1/1234"), Some(vec![1]));
        assert_eq!(corrupt("base/1/1234.1"), Some(vec![0]));
        assert_eq!(corrupt("base/1/1234_fsm"), None);

        let meta = push_verified("off").await;
        assert!(meta.files.values().all(|f| f.corrupt_blocks.is_none()));
    }

    #[tokio::test]
    async fn handle_label_upload_failure_surfaces() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"17");
        let store = fault_store(fs_store(&dir.path().join("store")), |op, k| {
            op == Op::Put && k.contains("part_002")
        });
        let cfg = fake_pg("17.2", stop_with_spcmap).await;
        let err = handle(&sql_settings(), store, push_args(&root), cfg)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("part_002"), "{err:#}");
    }

    #[tokio::test]
    async fn handle_requires_pgdata() {
        let cfg = fake_pg("17.2", stop_with_spcmap).await;
        let dir = tempfile::tempdir().unwrap();
        let err = handle(
            &sql_settings(),
            fs_store(dir.path()),
            PushArgs::default(),
            cfg,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("requires local PGDATA"), "{err:#}");
    }

    #[tokio::test]
    async fn handle_summaries_need_pg17() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "PG_VERSION", b"16");
        let cfg = fake_pg("16.3", stop_with_spcmap).await;
        let args = PushArgs {
            delta_from_wal_summaries: true,
            ..push_args(dir.path())
        };
        let err = handle(&sql_settings(), fs_store(dir.path()), args, cfg)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("PostgreSQL 17"), "{err:#}");
    }

    /// Use the original path if canonicalization fails.
    #[tokio::test]
    async fn handle_missing_pgdata_fails_walk() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = fake_pg("17.2", stop_with_spcmap).await;
        let args = push_args(&dir.path().join("missing"));
        let err = handle(&sql_settings(), fs_store(dir.path()), args, cfg)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("read_dir"), "{err:#}");
    }

    #[tokio::test]
    async fn handle_rejects_increment_format_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let seg = crate::pg::wal::segment::wal_segment_size();
        let parent = BackupSentinelDtoV2 {
            sentinel: BackupSentinelDto {
                backup_start_lsn: NonZeroU64::new(seg),
                increment_from: Some("base_root".into()),
                increment_count: Some(1),
                increment_format: IncrementFormat::Native,
                ..Default::default()
            },
            ..Default::default()
        };
        put_sentinel(&store, &format_backup_name(1, seg, seg), &parent).await;
        let mut settings = sql_settings();
        settings.delta.max_steps = 5;
        let cfg = fake_pg("17.2", stop_with_spcmap).await;
        let err = handle(&settings, store, push_args(dir.path()), cfg)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("increment format mismatch"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn backup_stop_and_query_u64_reject_empty_replies() {
        let cfg = serve("17.2", |q| {
            if q.contains("none") {
                Reply::Rows(Vec::new())
            } else {
                row(&["x"])
            }
        })
        .await;
        let mut conn = ReplicationConn::connect_with(&cfg, false).await.unwrap();
        let err = query_u64(&mut conn, "SELECT none").await.unwrap_err();
        assert!(err.to_string().contains("returned no value"), "{err:#}");
        let err = query_u64(&mut conn, "SELECT x").await.unwrap_err();
        assert!(err.to_string().contains("parse u64"), "{err:#}");

        let cfg = serve("17.2", |_| Reply::Rows(Vec::new())).await;
        let mut conn = ReplicationConn::connect_with(&cfg, false).await.unwrap();
        let err = backup_stop(&mut conn, true).await.unwrap_err();
        assert!(err.to_string().contains("no row"), "{err:#}");

        let cfg = serve("17.2", |_| Reply::Rows(vec![vec![None]])).await;
        let mut conn = ReplicationConn::connect_with(&cfg, false).await.unwrap();
        let err = backup_stop(&mut conn, true).await.unwrap_err();
        assert!(err.to_string().contains("no LSN"), "{err:#}");
    }

    #[tokio::test]
    async fn pg_control_tar_read_failure() {
        let dir = tempfile::tempdir().unwrap();
        let err = build_pg_control_tar(&dir.path().join("gone"))
            .await
            .unwrap_err();
        assert!(err.to_string().starts_with("read "), "{err:#}");
    }

    #[test]
    fn batcher_errors_once_workers_drop() {
        let (tx, rx) = mpsc::channel::<Vec<WalkEntry>>(1);
        drop(rx);
        let mut b = Batcher::new(1, tx);
        let err = b.push(file_entry("a", 1)).unwrap_err();
        assert!(err.to_string().contains("pack workers dropped"), "{err:#}");
    }

    #[tokio::test]
    async fn fixed_size_reader_pads_past_zero_page() {
        let want = ZERO_PAGE.len() * 2 + 1;
        let mut r = FixedSizeReader::new(std::io::Cursor::new(b"ab".to_vec()), want as u64);
        let mut out = Vec::new();
        r.read_to_end(&mut out).await.unwrap();
        assert_eq!(out.len(), want);
        assert!(out[2..].iter().all(|b| *b == 0));
    }

    #[tokio::test]
    async fn open_walked_surfaces_non_enoent() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, b"x").unwrap();
        let err = open_walked(&file.join("sub"), None).await.err().unwrap();
        assert!(err.to_string().starts_with("open "), "{err:#}");
    }

    /// Simulate a listed file whose path cannot be read.
    fn bogus_entry(tar_path: &str, abs: PathBuf) -> WalkEntry {
        WalkEntry {
            abs,
            ..file_entry(tar_path, 2 * PAGE as u64)
        }
    }

    /// Close the upload stream to make writes to the archive part fail.
    fn closed_part_writer() -> Writer<PartWriter> {
        let (tx, _) = mpsc::channel(1);
        Writer::new(PartWriter::new(tx, Arc::new(AtomicU64::new(0))))
    }

    fn open_part_writer() -> (Writer<PartWriter>, mpsc::Receiver<std::io::Result<Bytes>>) {
        let (tx, rx) = mpsc::channel(64);
        (
            Writer::new(PartWriter::new(tx, Arc::new(AtomicU64::new(0)))),
            rx,
        )
    }

    fn rel_ctx(parent_start_lsn: Option<u64>) -> Option<DeltaContext> {
        use crate::pg::backup::delta::PagedFileDeltaMap;
        use crate::pg::walparser::BlockLocation;
        let mut map = PagedFileDeltaMap::new();
        map.add_location(BlockLocation {
            rel: rel(16384, 16400),
            block_no: 1,
        });
        Some(DeltaContext {
            map: Arc::new(map),
            format: IncrementFormat::Wi1,
            parent_files: Arc::new(["base/16384/16400".to_string()].into()),
            parent_start_lsn: parent_start_lsn.and_then(NonZeroU64::new),
        })
    }

    #[tokio::test]
    async fn append_dir_fails_on_closed_part() {
        let mut b = closed_part_writer();
        let dir = WalkEntry {
            kind: EntryKind::Dir,
            ..file_entry("base", 0)
        };
        let err = append_entry(
            &mut b,
            &dir,
            &None,
            None,
            None,
            &mut WorkerResult::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("append dir base"), "{err:#}");
    }

    #[tokio::test]
    async fn append_increment_skips_vanished_file() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let (mut b, _rx) = open_part_writer();
        let e = bogus_entry("base/16384/16400", dir.path().join("gone"));
        let mut res = WorkerResult::default();
        let wrote = append_entry(&mut b, &e, &rel_ctx(Some(1)), None, None, &mut res)
            .await
            .unwrap();
        assert!(!wrote && res.files.is_empty());
    }

    #[tokio::test]
    async fn append_increment_open_error() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, b"x").unwrap();
        let (mut b, _rx) = open_part_writer();
        let e = bogus_entry("base/16384/16400", file.join("sub"));
        let err = append_entry(
            &mut b,
            &e,
            &rel_ctx(Some(1)),
            None,
            None,
            &mut WorkerResult::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().starts_with("open "), "{err:#}");
    }

    /// Opening a directory succeeds. Reading it fails with EISDIR.
    #[tokio::test]
    async fn append_increment_read_errors() {
        let dir = tempfile::tempdir().unwrap();
        let e = bogus_entry("base/16384/16400", dir.path().to_path_buf());

        let (mut b, _rx) = open_part_writer();
        let err = append_entry(
            &mut b,
            &e,
            &rel_ctx(Some(1)),
            None,
            None,
            &mut WorkerResult::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().starts_with("page-lsn filter"), "{err:#}");

        let (mut b, _rx) = open_part_writer();
        let err = append_entry(
            &mut b,
            &e,
            &rel_ctx(None),
            None,
            None,
            &mut WorkerResult::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().starts_with("append increment"), "{err:#}");
    }

    /// Worker failing mid-part aborts its armed upload
    #[tokio::test]
    async fn pack_worker_read_error_aborts_upload() {
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel(1);
        tx.send(vec![bogus_entry("base/1/1", dir.path().to_path_buf())])
            .await
            .unwrap();
        drop(tx);
        let err = pack_worker(
            Arc::new(Mutex::new(rx)),
            Arc::new(AtomicU32::new(0)),
            sql_settings(),
            fs_store(&dir.path().join("store")),
            "base_x".into(),
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(err.to_string().starts_with("append base/1/1"), "{err:#}");
    }

    #[tokio::test]
    async fn pack_worker_put_failure_surfaces() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("pgdata");
        write_file(&root, "PG_VERSION", b"17");
        let store = fault_store(fs_store(&dir.path().join("store")), |op, _| op == Op::Put);
        // An upload can fail before the worker sends its next part.
        let res = pack_worker(
            walk_batches(&root, 4096).await,
            Arc::new(AtomicU32::new(0)),
            sql_settings(),
            store,
            "base_x".into(),
            None,
            None,
        )
        .await;
        assert!(res.is_err());
    }

    fn sample_parent(start_lsn: u64) -> delta::PrevBackupInfo {
        delta::PrevBackupInfo {
            name: "base_000000010000000000000002".into(),
            start_lsn,
            timeline: 1,
            finish_lsn: start_lsn,
            increment_full_name: String::new(),
            increment_count: 1,
            is_permanent: false,
            system_identifier: None,
            user_data: None,
            parent_increment_format: None,
            parent_files: Default::default(),
        }
    }

    #[tokio::test]
    async fn delta_context_falls_back_to_full() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let (settings, args) = (Settings::default(), PushArgs::default());
        let build = |p, tli, start| {
            build_delta_context(
                &settings,
                &store,
                Some(p),
                &args,
                IncrementFormat::Wi1,
                dir.path(),
                7,
                tli,
                start,
            )
        };
        let parent = sample_parent(START_LSN);
        let other_cluster = delta::PrevBackupInfo {
            system_identifier: Some(8),
            ..sample_parent(START_LSN)
        };
        // new start not past parent
        assert!(build(&parent, 1, START_LSN).await.is_none());
        // forked history: restored to new timeline, or another cluster
        let later = START_LSN + (32 << 20);
        assert!(build(&parent, 2, later).await.is_none());
        assert!(build(&other_cluster, 1, later).await.is_none());
        // no WAL anywhere for the range
        assert!(build(&parent, 1, later).await.is_none());
    }

    /// Restore owner permissions so tempdir cleanup can recurse
    struct ModeGuard(PathBuf);
    impl Drop for ModeGuard {
        fn drop(&mut self) {
            std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }

    fn read_only_dir(p: &Path) -> ModeGuard {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o400)).unwrap();
        ModeGuard(p.to_path_buf())
    }

    /// Listing works without search permission. `readlink` fails.
    #[tokio::test]
    async fn walk_surfaces_tablespace_readlink_error() {
        let dir = tempfile::tempdir().unwrap();
        let spc = dir.path().join("pg_tblspc");
        std::fs::create_dir_all(&spc).unwrap();
        std::os::unix::fs::symlink(dir.path(), spc.join("16384")).unwrap();
        let _g = read_only_dir(&spc);
        let (tx, _rx) = mpsc::channel(8);
        let root = dir.path().to_path_buf();
        let err = tokio::task::spawn_blocking(move || walk_data_dir(&root, 1 << 20, tx))
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(err.to_string().starts_with("readlink "), "{err:#}");
    }

    /// Listing works without search permission. `stat` fails.
    #[tokio::test]
    async fn walk_surfaces_stat_error() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "base/f", b"x");
        let _g = read_only_dir(&dir.path().join("base"));
        let (tx, _rx) = mpsc::channel(8);
        let root = dir.path().to_path_buf();
        let err = tokio::task::spawn_blocking(move || walk_data_dir(&root, 1 << 20, tx))
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(err.to_string().starts_with("stat "), "{err:#}");
    }
}
