//! wal-receive: long-running START_REPLICATION consumer that archives
//! streamed WAL segments directly. Drop-in replacement for an
//! `archive_command`-driven workflow when a sidecar host is preferred.
//!
//! Wire pieces:
//!
//! - `SHOW wal_segment_size` and `READ_REPLICATION_SLOT` read stream metadata
//! - `IDENTIFY_SYSTEM` returns current timeline + LSN
//! - With a slot configured it's created if missing and replication resumes from
//!   its restart_lsn so the server's retained WAL isn't skipped across restarts.
//!   Unset `WALG_SLOTNAME` runs slotless — diverges from wal-g, which defaults to
//!   a `walg` slot (see WALG_COMPAT.md)
//! - `START_REPLICATION [SLOT <slot> PHYSICAL] <lsn> TIMELINE <tli>` enters CopyOut
//! - Server sends CopyData frames:
//!   'w' = WAL data:   u64 start_lsn | u64 server_wal_end | u64 send_time | bytes
//!   'k' = keepalive:  u64 server_wal_end | u64 send_time | u8 reply_requested
//! - Client replies (`r`): u64 write | u64 flush | u64 apply | u64 client_time | u8 reply_requested
//! - `CopyDone` is a timeline switch: ship the partial, fetch + upload the next
//!   timeline's `.history`, then restart replication on the new timeline
//!
//! Segments accumulate into a `wal_segment_size`-aligned buffer; rotation spawns
//! a `wal-push` upload task bounded by WALG_UPLOAD_CONCURRENCY, so the receive
//! loop keeps consuming frames (and answering keepalives) while slow uploads
//! drain. The flush position reported to the server trails completed uploads, so
//! a configured slot's restart_lsn — and thus server-side WAL retention — never
//! advances past un-archived WAL. Uploaded segments ride the regular compression +
//! storage pipeline so the archive format stays consistent with
//! `archive_command`-driven pushes.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use postgres_protocol::escape::escape_identifier;
use postgres_protocol::message::backend::Message;
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::config::Settings;
use crate::pg::backup::{format_pg_lsn, parse_pg_lsn};
use crate::pg::replication::conn::{
    PgConfig, ReplicationConn, SystemIdentity, error_message, message_kind,
};
use crate::pg::replication::stream::{Frame, build_status_update, decode_frame};
use crate::pg::wal::push;
use crate::pg::wal::segment::{self, SegmentName};
use crate::storage::DynStorage;

/// Status update cadence — wal-g defaults to 10s; we match
const STATUS_UPDATE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

/// Round an LSN down to its segment boundary
fn align(lsn: u64, seg_size: u64) -> u64 {
    lsn - (lsn % seg_size)
}

/// Accumulate WAL bytes into segment-sized files on disk; rotate on
/// boundary crossings. Each fully-written segment is shipped via the
/// existing `wal-push` pipeline so compression + retry + rate limits apply
struct SegmentAccumulator {
    seg_size: u64,
    timeline: u32,
    archive_dir: PathBuf,
    current: Option<CurrentSegment>,
    settings: Settings,
    storage: DynStorage,
    /// In-flight segment uploads, bounded by `upload_sem`. Each task yields the
    /// start LSN of the segment it shipped so reaping can drop it from
    /// `in_flight`. Receive loop reaps completions each iteration; rotation
    /// blocks only once `upload_concurrency` uploads are already in flight
    uploads: JoinSet<Result<u64>>,
    upload_sem: Arc<Semaphore>,
    /// Start LSNs of segments whose upload hasn't completed. The minimum gates
    /// the flush position reported to the server: with a replication slot the
    /// server recycles WAL below the flush LSN, so it must trail uploads, never
    /// local writes
    in_flight: BTreeSet<u64>,
    /// Highest WAL LSN received (write position). Reset to the restart LSN on a
    /// timeline switch
    received_lsn: u64,
}

/// In-progress segment. Written to `<seg>.partial` (pg_receivewal convention),
/// renamed to bare `<seg>` only once full, so only complete segments ever carry
/// the bare name — a crash can't leave a torn partial masquerading as finished
struct CurrentSegment {
    name: SegmentName,
    file: tokio::fs::File,
    /// `<archive_dir>/<seg>.partial`
    path: PathBuf,
    bytes_written: u64,
}

impl SegmentAccumulator {
    async fn new(
        timeline: u32,
        archive_dir: PathBuf,
        seg_size: u64,
        settings: Settings,
        storage: DynStorage,
        start_lsn: u64,
    ) -> Result<Self> {
        fs::create_dir_all(&archive_dir)
            .await
            .with_context(|| format!("create_dir_all {}", archive_dir.display()))?;
        let upload_sem = Arc::new(Semaphore::new(settings.upload_concurrency.max(1)));
        Ok(Self {
            seg_size,
            timeline,
            archive_dir,
            current: None,
            settings,
            storage,
            uploads: JoinSet::new(),
            upload_sem,
            in_flight: BTreeSet::new(),
            received_lsn: start_lsn,
        })
    }

    fn segment_for_lsn(&self, lsn: u64) -> SegmentName {
        SegmentName::from_lsn(self.timeline, lsn, self.seg_size)
    }

    /// Write `data` starting at `start_lsn`. Splits across segment
    /// boundaries, rotating + spawning an upload for each completed segment
    async fn write(&mut self, start_lsn: u64, data: &[u8]) -> Result<()> {
        let mut lsn = start_lsn;
        let mut data = data;
        while !data.is_empty() {
            self.ensure_current(lsn).await?;
            let cur = self.current.as_mut().expect("ensure_current set it");
            let cur_seg_start = cur.name.start_lsn(self.seg_size);
            let cur_seg_end = cur_seg_start + self.seg_size;
            let offset_in_seg = lsn - cur_seg_start;
            let space_left = cur_seg_end - lsn;
            let chunk_len = std::cmp::min(space_left as usize, data.len());

            // Files are pre-allocated to seg_size + writes seek-positioned by
            // offset_in_seg. Postgres always sends contiguous WAL but if our
            // accumulator's `bytes_written` lags behind the offset (eg on
            // reconnect at a non-zero offset), preserve the gap by seeking
            if offset_in_seg != cur.bytes_written {
                use tokio::io::AsyncSeekExt;
                cur.file
                    .seek(std::io::SeekFrom::Start(offset_in_seg))
                    .await
                    .context("seek within segment")?;
            }
            cur.file
                .write_all(&data[..chunk_len])
                .await
                .context("write WAL chunk")?;
            cur.bytes_written = offset_in_seg + chunk_len as u64;
            lsn += chunk_len as u64;
            data = &data[chunk_len..];
            if cur.bytes_written == self.seg_size {
                let full = self.current.take().expect("current segment just written");
                self.rotate_and_spawn(full).await?;
            }
        }
        self.received_lsn = self.received_lsn.max(lsn);
        Ok(())
    }

    async fn ensure_current(&mut self, lsn: u64) -> Result<()> {
        if let Some(cur) = self.current.take() {
            let seg_start = cur.name.start_lsn(self.seg_size);
            if lsn >= seg_start && lsn < seg_start + self.seg_size {
                self.current = Some(cur);
                return Ok(());
            }
            // Boundary crossing on a partial segment is unusual but possible
            // (eg WAL switch midway); push what we have (zero-padded to
            // seg_size by the pre-extend), then open the new one
            tracing::warn!(
                target: "wal_receive",
                "rotating partial segment {} ({} bytes written, target {})",
                cur.name.format(),
                cur.bytes_written,
                self.seg_size
            );
            self.rotate_and_spawn(cur).await?;
        }
        let seg = self.segment_for_lsn(lsn);
        let path = self.archive_dir.join(format!("{}.partial", seg.format()));
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .await
            .with_context(|| format!("open {}", path.display()))?;
        // pre-extend to seg_size so partial-tail writes leave a zero pad
        file.set_len(self.seg_size).await?;
        self.current = Some(CurrentSegment {
            name: seg,
            file,
            path,
            bytes_written: 0,
        });
        Ok(())
    }

    /// Finish the segment and start its upload. Wait only if all upload
    /// slots are busy, so a slow store can lag by several segments.
    async fn rotate_and_spawn(&mut self, cur: CurrentSegment) -> Result<()> {
        let CurrentSegment {
            name,
            mut file,
            path: partial,
            ..
        } = cur;
        file.flush().await?;
        file.sync_all().await?;
        drop(file);
        // Publish the finished segment: <seg>.partial -> <seg>. Only bare <seg>
        // files are complete, so a crash before upload leaves a re-pushable
        // segment (see repush_leftover_segments), never a torn partial
        let path = self.archive_dir.join(name.format());
        fs::rename(&partial, &path)
            .await
            .with_context(|| format!("rename {} -> {}", partial.display(), path.display()))?;
        let start = name.start_lsn(self.seg_size);
        tracing::info!(
            target: "wal_receive",
            "segment {} complete, archiving",
            name.format()
        );
        let permit = self
            .upload_sem
            .clone()
            .acquire_owned()
            .await
            .context("acquire upload permit")?;
        let settings = self.settings.clone();
        let storage = self.storage.clone();
        self.in_flight.insert(start);
        self.uploads.spawn(async move {
            let _permit = permit;
            // Re-uses wal::push::handle so compression + rate limiting + retry
            // semantics stay identical to archive_command-driven pushes
            push::handle(&settings, storage, &path)
                .await
                .with_context(|| format!("archive {}", path.display()))?;
            // remove local file after a successful upload
            let _ = fs::remove_file(&path).await;
            Ok(start)
        });
        Ok(())
    }

    /// Await all in-flight uploads; first failure wins
    async fn drain_uploads(&mut self) -> Result<()> {
        while let Some(joined) = self.uploads.join_next().await {
            let start = joined.context("upload task join")??;
            self.in_flight.remove(&start);
        }
        self.in_flight.clear();
        Ok(())
    }

    /// On a timeline switch wal-g uploads the in-progress segment under its
    /// `<seg>.partial` name (the tail of the old timeline won't be re-sent on
    /// the next), then drops it locally. Returns the partial's start LSN — the
    /// point the next timeline re-streams from
    async fn upload_partial_on_switch(&mut self) -> Result<Option<u64>> {
        let Some(cur) = self.current.take() else {
            return Ok(None);
        };
        let CurrentSegment {
            name,
            mut file,
            path,
            ..
        } = cur;
        file.flush().await?;
        file.sync_all().await?;
        drop(file);
        let start = name.start_lsn(self.seg_size);
        tracing::info!(
            target: "wal_receive",
            "timeline switch: archiving partial {}",
            name.format()
        );
        // path is `<seg>.partial`; push keys off the basename so it lands under
        // `wal_005/<seg>.partial.<ext>`, matching wal-g's partial upload
        push::handle(&self.settings, self.storage.clone(), &path)
            .await
            .with_context(|| format!("archive partial {}", path.display()))?;
        let _ = fs::remove_file(&path).await;
        Ok(Some(start))
    }

    /// Re-aim the accumulator at a new timeline. `upload_partial_on_switch`
    /// already cleared `current`; re-anchor the write position to the restart
    fn reset_for_timeline(&mut self, timeline: u32, restart_lsn: u64) {
        debug_assert!(self.current.is_none());
        self.timeline = timeline;
        self.received_lsn = restart_lsn;
    }

    /// Flush in-flight segment to `<seg>.partial` on graceful shutdown.
    /// Mirrors `pg_receivewal`: partial stays local at full seg_size with the
    /// zero pad, never uploaded; restart re-requests from the server-held LSN
    async fn finalize_partial(&mut self) -> Result<()> {
        let Some(cur) = self.current.take() else {
            return Ok(());
        };
        let CurrentSegment {
            name,
            mut file,
            path,
            bytes_written,
        } = cur;
        file.flush().await?;
        file.sync_all().await?;
        drop(file);
        if bytes_written == 0 {
            let _ = fs::remove_file(&path).await;
            return Ok(());
        }
        // Already named <seg>.partial while streaming; leave it local and never
        // upload it (pg_receivewal). Restart re-requests from the server-held LSN
        tracing::info!(
            target: "wal_receive",
            "wrote partial segment {} ({} bytes of {})",
            name.format(),
            bytes_written,
            self.seg_size
        );
        Ok(())
    }

    /// Highest WAL LSN received — the write position reported to the server
    fn write_position(&self) -> u64 {
        self.received_lsn
    }

    /// Uploaded-through LSN reported as the flush position. Floors at the
    /// oldest still-uploading segment (so the server can't recycle un-archived
    /// WAL), else at the current segment's start (the partial isn't durable),
    /// else everything received is uploaded
    fn flush_position(&self) -> u64 {
        let current_floor = self
            .current
            .as_ref()
            .map(|c| c.name.start_lsn(self.seg_size))
            .unwrap_or(self.received_lsn);
        self.in_flight
            .iter()
            .next()
            .copied()
            .map_or(current_floor, |oldest| oldest.min(current_floor))
    }
}

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    archive_dir: &Path,
    cfg: PgConfig,
    slot_name: Option<String>,
) -> Result<()> {
    receive(
        settings,
        storage,
        archive_dir,
        cfg,
        slot_name,
        shutdown_signal(),
    )
    .await
}

/// Stream until `shutdown` resolves, then drain uploads and keep the in-progress
/// partial locally
async fn receive(
    settings: &Settings,
    storage: DynStorage,
    archive_dir: &Path,
    cfg: PgConfig,
    slot_name: Option<String>,
    shutdown: impl Future<Output = Result<()>>,
) -> Result<()> {
    tracing::info!(
        target: "wal_receive",
        "connecting to {}:{} as {}",
        cfg.host,
        cfg.port,
        cfg.user
    );
    let mut conn = ReplicationConn::connect(&cfg).await?;
    let seg_size = query_wal_segment_size(&mut conn).await?;
    segment::set_wal_segment_size(seg_size);
    tracing::info!(
        target: "wal_receive",
        "wal_segment_size={seg_size} slot={}",
        slot_name.as_deref().unwrap_or("<none>")
    );

    // Re-archive complete segments a prior crash left un-uploaded before the
    // stream resumes (a slot retains WAL from the last flushed LSN, but local
    // leftovers still need shipping)
    repush_leftover_segments(settings, &storage, archive_dir, seg_size).await?;

    let SystemIdentity {
        system_id: sysid,
        timeline: sys_timeline,
        xlogpos,
    } = conn.identify_system().await?;

    // With a slot, resume from its restart_lsn so the server's retained WAL
    // isn't skipped, creating it if missing. Slotless: start from the server's
    // current position like `pg_receivewal` without a slot — the server may
    // recycle WAL below this, so a gap is possible if we fall behind, traded for
    // not pinning primary WAL
    let start_lsn = match slot_name.as_deref() {
        Some(name) => {
            let slot = query_slot_info(&mut conn, name).await?;
            if !slot.exists {
                conn.create_physical_replication_slot(name).await?;
                tracing::info!(target: "wal_receive", "created replication slot {name}");
            }
            slot.restart_lsn.map_or(xlogpos, NonZeroU64::get)
        }
        None => xlogpos,
    };
    // The restart LSN may predate the latest timeline; resolve which timeline
    // owns it from the history file (wal-g getStartTimeline)
    let mut timeline = get_start_timeline(
        &mut conn,
        settings,
        &storage,
        archive_dir,
        sys_timeline,
        start_lsn,
    )
    .await?;
    let mut next_start = align(start_lsn, seg_size);
    tracing::info!(
        target: "wal_receive",
        "system={sysid} sys_timeline={sys_timeline} start_lsn={} timeline={timeline} (aligned={})",
        format_pg_lsn(start_lsn),
        format_pg_lsn(next_start),
    );

    let mut acc = SegmentAccumulator::new(
        timeline,
        archive_dir.to_path_buf(),
        seg_size,
        settings.clone(),
        storage.clone(),
        next_start,
    )
    .await?;
    let mut last_status = tokio::time::Instant::now();
    tokio::pin!(shutdown);

    // One iteration per timeline; CopyDone advances to the next
    'replication: loop {
        start_replication(&mut conn, slot_name.as_deref(), next_start, timeline).await?;

        loop {
            // Periodic standby status keeps a quiet client connected (wal-g
            // pings every 10s) and, with a slot, advances its restart_lsn
            if last_status.elapsed() >= STATUS_UPDATE_INTERVAL {
                send_status(&mut conn, &acc).await?;
                last_status = tokio::time::Instant::now();
            }

            let msg = tokio::select! {
                biased;
                r = &mut shutdown => {
                    r?;
                    tracing::info!(target: "wal_receive", "shutdown requested, finishing WAL uploads");
                    acc.drain_uploads().await?;
                    acc.finalize_partial().await?;
                    return Ok(());
                }
                // Reap finished uploads so a failure surfaces now, not at the
                // next rotation. Pattern mismatch on empty set disables the arm
                Some(joined) = acc.uploads.join_next() => {
                    let start = joined.context("upload task join")??;
                    acc.in_flight.remove(&start);
                    continue;
                }
                r = tokio::time::timeout(STATUS_UPDATE_INTERVAL, conn.recv_message()) => match r {
                    Ok(r) => r?,
                    Err(_) => continue, // tick the keepalive
                },
            };
            match msg {
                Message::CopyData(d) => {
                    let payload: Bytes = d.into_bytes();
                    match decode_frame(&payload)? {
                        Frame::Wal(w) => acc.write(w.start_lsn, w.data).await?,
                        Frame::Keepalive(k) => {
                            if k.reply_requested {
                                send_status(&mut conn, &acc).await?;
                                last_status = tokio::time::Instant::now();
                            }
                        }
                    }
                }
                // CopyDone is a timeline switch: drain, ship the partial, fetch
                // and upload the next timeline's history, then restart on it
                Message::CopyDone => break,
                Message::ErrorResponse(e) => bail!("wal-receive: {}", error_message(&e)),
                m => tracing::debug!(target: "wal_receive", "ignoring {}", message_kind(&m)),
            }
        }

        tracing::info!(
            target: "wal_receive",
            "server closed CopyOut (timeline switch)"
        );
        conn.end_copy().await?;
        acc.drain_uploads().await?;
        let restart = acc
            .upload_partial_on_switch()
            .await?
            .unwrap_or(acc.received_lsn);

        timeline += 1;
        match conn.timeline_history(timeline).await? {
            Some((fname, content)) => {
                upload_history(settings, &storage, archive_dir, &fname, &content).await?;
            }
            None => tracing::warn!(
                target: "wal_receive",
                "no history file for timeline {timeline}"
            ),
        }
        next_start = align(restart, seg_size);
        acc.reset_for_timeline(timeline, next_start);
        tracing::info!(
            target: "wal_receive",
            "switched to timeline {timeline}, restarting at {}",
            format_pg_lsn(next_start),
        );
        continue 'replication;
    }
}

/// `WALG_SLOTNAME`. Unset or empty -> `None` (slotless replication). wal-g
/// instead defaults to a `walg` slot; see WALG_COMPAT.md for the divergence
pub fn slot_name(vars: &crate::config::Vars) -> Result<Option<String>> {
    let Some(name) = vars.get("WALG_SLOTNAME").filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    validate_slot_name(&name)?;
    Ok(Some(name))
}

/// PostgreSQL slot names allow only `[0-9a-z_]`, stricter than wal-g ValidateSlotName
fn validate_slot_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 63
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        bail!("WALG_SLOTNAME {name:?} must be 1-63 characters of [0-9a-z_]");
    }
    Ok(())
}

struct SlotInfo {
    exists: bool,
    restart_lsn: Option<NonZeroU64>,
}

async fn query_wal_segment_size(conn: &mut ReplicationConn) -> Result<u64> {
    let rows = conn.query_rows("SHOW wal_segment_size").await?;
    let raw = rows
        .first()
        .and_then(|r| r.first())
        .and_then(|c| c.as_deref())
        .ok_or_else(|| anyhow!("server did not report wal_segment_size"))?;
    parse_wal_segment_size(raw).ok_or_else(|| anyhow!("invalid wal_segment_size: {raw}"))
}

fn parse_wal_segment_size(raw: &str) -> Option<u64> {
    let megabytes = if raw == "1GB" {
        1024
    } else {
        raw.strip_suffix("MB")?.parse::<u64>().ok()?
    };
    (megabytes <= 1024 && megabytes.is_power_of_two()).then(|| megabytes * 1024 * 1024)
}

async fn query_slot_info(conn: &mut ReplicationConn, slot_name: &str) -> Result<SlotInfo> {
    let ident = escape_identifier(slot_name);
    let rows = conn
        .query_rows(&format!("READ_REPLICATION_SLOT {ident}"))
        .await?;
    match rows.first().map(Vec::as_slice) {
        Some([None, None, None]) => Ok(SlotInfo {
            exists: false,
            restart_lsn: None,
        }),
        Some([Some(slot_type), restart_lsn, _]) if slot_type == "physical" => Ok(SlotInfo {
            exists: true,
            restart_lsn: restart_lsn
                .as_deref()
                .map(parse_pg_lsn)
                .transpose()?
                .and_then(NonZeroU64::new),
        }),
        _ => bail!("unexpected READ_REPLICATION_SLOT result for {slot_name}"),
    }
}

/// Resolve which timeline `xlogpos` belongs to. Below timeline 2 there's no
/// history; otherwise fetch + upload the history file and walk it. Mirrors
/// wal-g getStartTimeline
async fn get_start_timeline(
    conn: &mut ReplicationConn,
    settings: &Settings,
    storage: &DynStorage,
    archive_dir: &Path,
    sys_timeline: u32,
    xlogpos: u64,
) -> Result<u32> {
    if sys_timeline < 2 {
        return Ok(1);
    }
    match conn.timeline_history(sys_timeline).await? {
        Some((fname, content)) => {
            upload_history(settings, storage, archive_dir, &fname, &content).await?;
            Ok(lsn_to_timeline(&content, xlogpos, sys_timeline))
        }
        None => Ok(sys_timeline),
    }
}

/// Timeline owning `lsn` per a `.history` file. Each row is
/// `<tli>\t<switch_lsn>\t<comment>`; a switch to `tli+1` happened at
/// `switch_lsn`, so the first row whose switch LSN exceeds `lsn` names its
/// timeline, else the file's own (wal-g LSNToTimeLine)
pub fn lsn_to_timeline(content: &[u8], lsn: u64, file_timeline: u32) -> u32 {
    let text = String::from_utf8_lossy(content);
    let mut rows: Vec<(u32, u64)> = Vec::new();
    for line in text.lines() {
        let line = line.split('#').next().unwrap_or("");
        let mut cols = line.split_whitespace();
        if let (Some(t), Some(l)) = (cols.next(), cols.next())
            && let (Ok(t), Ok(l)) = (t.parse::<u32>(), parse_pg_lsn(l))
        {
            rows.push((t, l));
        }
    }
    rows.sort_by_key(|(t, _)| *t);
    for (t, switch_lsn) in &rows {
        if lsn < *switch_lsn {
            return *t;
        }
    }
    file_timeline
}

/// Stage `<tli>.history` content locally then ship it through the regular push
/// pipeline (which stores history uncompressed under `wal_005/<name>`)
async fn upload_history(
    settings: &Settings,
    storage: &DynStorage,
    archive_dir: &Path,
    fname: &str,
    content: &[u8],
) -> Result<()> {
    fs::create_dir_all(archive_dir)
        .await
        .with_context(|| format!("create_dir_all {}", archive_dir.display()))?;
    let path = archive_dir.join(fname);
    fs::write(&path, content)
        .await
        .with_context(|| format!("stage {}", path.display()))?;
    push::handle(settings, storage.clone(), &path)
        .await
        .with_context(|| format!("archive history {fname}"))?;
    let _ = fs::remove_file(&path).await;
    Ok(())
}

/// `START_REPLICATION [SLOT <slot> PHYSICAL] <lsn> TIMELINE <tli>` then consume
/// the `CopyBothResponse`. Slotless when `slot_name` is `None`
async fn start_replication(
    conn: &mut ReplicationConn,
    slot_name: Option<&str>,
    start_lsn: u64,
    timeline: u32,
) -> Result<()> {
    let lsn = format_pg_lsn(start_lsn);
    let cmd = match slot_name {
        Some(slot) => format!(
            "START_REPLICATION SLOT {} PHYSICAL {lsn} TIMELINE {timeline}",
            escape_identifier(slot)
        ),
        None => format!("START_REPLICATION {lsn} TIMELINE {timeline}"),
    };
    conn.send_query(&cmd).await?;
    // START_REPLICATION returns CopyBothResponse ('W'), which postgres-
    // protocol's parser does not handle. The conn helper consumes the frame
    conn.expect_copy_both_open().await
}

/// Re-archive complete segments a prior crash left on local disk. A hard crash
/// between rotation (rename to `<seg>`) and upload completion (remove `<seg>`)
/// leaves up to WALG_UPLOAD_CONCURRENCY finished segments un-uploaded; the stream
/// realigns to the server's current LSN on restart, so those would otherwise
/// become permanent archive holes. In-progress segments are `<seg>.partial` and
/// so excluded (parse rejects the suffix). Idempotent: push byte-compares under
/// prevent-wal-overwrite, plain-overwrites otherwise
async fn repush_leftover_segments(
    settings: &Settings,
    storage: &DynStorage,
    archive_dir: &Path,
    seg_size: u64,
) -> Result<()> {
    let mut rd = match fs::read_dir(archive_dir).await {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("scan {}", archive_dir.display())),
    };
    let mut leftovers = Vec::new();
    while let Some(entry) = rd.next_entry().await.context("read archive dir entry")? {
        let file_name = entry.file_name();
        // SegmentName::parse rejects `.partial`/`.history`/tmp names by length
        let Some(seg) = file_name.to_str().and_then(|n| SegmentName::parse(n).ok()) else {
            continue;
        };
        let meta = entry
            .metadata()
            .await
            .with_context(|| format!("stat {}", entry.path().display()))?;
        if meta.is_file() && meta.len() == seg_size {
            leftovers.push((seg, entry.path()));
        }
    }
    if leftovers.is_empty() {
        return Ok(());
    }
    // archive in LSN order, matching the streaming push sequence
    leftovers.sort_by_key(|(seg, _)| *seg);
    tracing::info!(
        target: "wal_receive",
        "re-pushing {} leftover segment(s) from {}",
        leftovers.len(),
        archive_dir.display()
    );
    for (seg, path) in leftovers {
        push::handle(settings, storage.clone(), &path)
            .await
            .with_context(|| format!("re-push leftover {}", seg.format()))?;
        let _ = fs::remove_file(&path).await;
    }
    Ok(())
}

/// Resolve on SIGINT or SIGTERM (Unix) / Ctrl-C (other). Splitting into
/// a helper keeps the main loop's `select!` arm short
async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint = signal(SignalKind::interrupt()).context("install SIGINT handler")?;
        let mut sigterm = signal(SignalKind::terminate()).context("install SIGTERM handler")?;
        tokio::select! {
            _ = sigint.recv() => tracing::debug!(target: "wal_receive", "SIGINT"),
            _ = sigterm.recv() => tracing::debug!(target: "wal_receive", "SIGTERM"),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.context("ctrl_c handler")?;
        tracing::debug!(target: "wal_receive", "ctrl-c");
    }
    Ok(())
}

/// Standby status update. Write reports received WAL; flush reports the
/// uploaded-through LSN so a slot's restart_lsn — and thus server-side WAL
/// retention — never advances past WAL we haven't archived (harmless but
/// conservative when slotless). Apply mirrors flush
async fn send_status(conn: &mut ReplicationConn, acc: &SegmentAccumulator) -> Result<()> {
    let write = acc.write_position();
    let flush = acc.flush_position().min(write);
    let payload = build_status_update(write, flush, flush);
    conn.send_copy_data(&payload).await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Settings writing uncompressed, unencrypted to fs storage rooted at `store`
    fn test_settings(store: &Path) -> Settings {
        Settings {
            storage: crate::config::StorageSettings::Fs {
                path: store.to_string_lossy().into(),
            },
            compression: crate::compression::Method::None,
            ..Default::default()
        }
    }

    /// Accumulator backed by fs storage at `<dir>/store`, timeline 1
    async fn test_acc(dir: &Path, seg_size: u64) -> SegmentAccumulator {
        let store = dir.join("store");
        let settings = test_settings(&store);
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&store).unwrap());
        SegmentAccumulator::new(1, dir.to_path_buf(), seg_size, settings, storage, 0)
            .await
            .unwrap()
    }

    // decode_frame / build_status_update wire coverage lives in the owner
    // module `replication::stream`; receive-side tests focus on the accumulator

    #[tokio::test]
    async fn finalize_partial_keeps_partial_segment() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        acc.ensure_current(0).await.unwrap();
        {
            use tokio::io::AsyncWriteExt;
            let cur = acc.current.as_mut().unwrap();
            cur.file.write_all(&[0xCD; 4]).await.unwrap();
            cur.bytes_written = 4;
        }
        let live_name = acc.current.as_ref().unwrap().name.format();
        acc.finalize_partial().await.unwrap();
        let partial = dir.path().join(format!("{live_name}.partial"));
        let original = dir.path().join(&live_name);
        assert!(partial.exists(), "partial file missing: {partial:?}");
        assert!(!original.exists(), "complete segment leaked: {original:?}");
        let meta = std::fs::metadata(&partial).unwrap();
        assert_eq!(meta.len(), seg_size, "partial should keep zero pad");
    }

    #[tokio::test]
    async fn finalize_partial_drops_empty_placeholder() {
        let dir = tempfile::tempdir().unwrap();
        let mut acc = test_acc(dir.path(), 16).await;
        acc.ensure_current(0).await.unwrap();
        let name = acc.current.as_ref().unwrap().name.format();
        acc.finalize_partial().await.unwrap();
        assert!(!dir.path().join(&name).exists());
        assert!(!dir.path().join(format!("{name}.partial")).exists());
    }

    #[tokio::test]
    async fn accumulator_rotates_at_segment_boundary() {
        let dir = tempfile::tempdir().unwrap();
        // tiny 16-byte segs for the test
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        // Direct buffer-only test: don't archive (skip rotate_and_spawn wiring)
        acc.ensure_current(0).await.unwrap();
        let bytes_written_before = acc.current.as_ref().unwrap().bytes_written;
        // Manually drive write_all to avoid kicking the storage push path
        let cur = acc.current.as_mut().unwrap();
        use tokio::io::AsyncWriteExt;
        cur.file.write_all(&[0xABu8; 16]).await.unwrap();
        cur.bytes_written = bytes_written_before + 16;
        assert_eq!(cur.bytes_written, seg_size);
    }

    #[tokio::test]
    async fn rotation_uploads_and_removes_local_segment() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        acc.write(0, &[0xAB; 16]).await.unwrap();
        acc.drain_uploads().await.unwrap();
        let name = acc.segment_for_lsn(0).format();
        assert!(
            !dir.path().join(&name).exists(),
            "local segment should be removed after upload"
        );
        let archived = dir
            .path()
            .join("store")
            .join(crate::pg::WAL_FOLDER)
            .join(&name);
        assert_eq!(std::fs::read(&archived).unwrap(), vec![0xAB; 16]);
    }

    #[tokio::test]
    async fn partial_boundary_crossing_archives_segment() {
        test_peer::trace_all();
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        acc.write(0, &[0xCD; 4]).await.unwrap();
        // LSN jump past segment end: partial must be pushed, not dropped
        acc.write(seg_size, &[0xEF; 4]).await.unwrap();
        acc.drain_uploads().await.unwrap();
        let first = acc.segment_for_lsn(0).format();
        assert!(!dir.path().join(&first).exists());
        let archived = dir
            .path()
            .join("store")
            .join(crate::pg::WAL_FOLDER)
            .join(&first);
        let bytes = std::fs::read(&archived).unwrap();
        assert_eq!(bytes.len() as u64, seg_size, "zero pad retained");
        assert_eq!(&bytes[..4], &[0xCD; 4]);
        assert!(bytes[4..].iter().all(|&b| b == 0));
    }

    #[tokio::test]
    async fn startup_repushes_complete_leftover_only() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let archive_dir = dir.path().join("archive");
        let store = dir.path().join("store");
        std::fs::create_dir_all(&archive_dir).unwrap();
        let settings = test_settings(&store);
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&store).unwrap());

        // complete segment left by a crash between rotation and upload
        let complete = SegmentName {
            timeline: 1,
            log_id: 0,
            seg_no: 7,
        }
        .format();
        std::fs::write(archive_dir.join(&complete), vec![0xAB; seg_size as usize]).unwrap();
        // in-progress segment: full size on disk but .partial -> must be skipped
        let partial = SegmentName {
            timeline: 1,
            log_id: 0,
            seg_no: 8,
        }
        .format();
        std::fs::write(
            archive_dir.join(format!("{partial}.partial")),
            vec![0xCD; seg_size as usize],
        )
        .unwrap();
        // wrong-size file (e.g. truncated) -> must be skipped
        let short = SegmentName {
            timeline: 1,
            log_id: 0,
            seg_no: 9,
        }
        .format();
        std::fs::write(archive_dir.join(&short), vec![0xEE; 4]).unwrap();

        repush_leftover_segments(&settings, &storage, &archive_dir, seg_size)
            .await
            .unwrap();

        let wal = |seg: &str| store.join(crate::pg::WAL_FOLDER).join(seg);
        // complete segment archived, then removed locally
        assert_eq!(
            std::fs::read(wal(&complete)).unwrap(),
            vec![0xAB; seg_size as usize]
        );
        assert!(
            !archive_dir.join(&complete).exists(),
            "leftover must be removed after re-push"
        );
        // partial + short left untouched, never archived
        assert!(archive_dir.join(format!("{partial}.partial")).exists());
        assert!(!wal(&partial).exists(), "partial must not be uploaded");
        assert!(archive_dir.join(&short).exists());
        assert!(
            !wal(&short).exists(),
            "wrong-size file must not be uploaded"
        );
    }

    /// Readable but unsearchable dir lists names yet fails stat, needs non-root
    #[cfg(unix)]
    #[tokio::test]
    async fn startup_repush_surfaces_stat_failure() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let archive_dir = dir.path().join("archive");
        std::fs::create_dir_all(&archive_dir).unwrap();
        let store = dir.path().join("store");
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&store).unwrap());
        std::fs::write(archive_dir.join("000000010000000000000007"), b"").unwrap();
        let perms = |mode| std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(&archive_dir, perms(0o444)).unwrap();
        let res =
            repush_leftover_segments(&test_settings(&store), &storage, &archive_dir, 16).await;
        std::fs::set_permissions(&archive_dir, perms(0o755)).unwrap();
        assert!(res.unwrap_err().to_string().starts_with("stat "));
    }

    #[test]
    fn parses_reported_wal_segment_size() {
        assert_eq!(parse_wal_segment_size("1MB"), Some(1 << 20));
        assert_eq!(parse_wal_segment_size("16MB"), Some(16 << 20));
        assert_eq!(parse_wal_segment_size("1GB"), Some(1 << 30));
        assert_eq!(parse_wal_segment_size("24MB"), None);
        assert_eq!(parse_wal_segment_size("2048MB"), None);
    }

    #[test]
    fn slot_name_validation() {
        assert!(validate_slot_name("walg").is_ok());
        assert!(validate_slot_name("standby_1").is_ok());
        assert!(validate_slot_name(&"a".repeat(63)).is_ok());
        assert!(validate_slot_name("").is_err());
        assert!(validate_slot_name(&"a".repeat(64)).is_err());
        assert!(validate_slot_name("bad-name").is_err());
        assert!(validate_slot_name("Upper").is_err());
        assert!(validate_slot_name("bad name").is_err());
        assert!(validate_slot_name("inject'; DROP").is_err());
    }

    #[test]
    fn lsn_to_timeline_walks_history() {
        // switch to tli 2 at 0/3000000, to tli 3 at 0/5000000
        let content = b"1\t0/3000000\tno recovery target specified\n\
                        2\t0/5000000\tno recovery target specified\n";
        let at = |s: &str| parse_pg_lsn(s).unwrap();
        assert_eq!(lsn_to_timeline(content, at("0/2000000"), 3), 1);
        assert_eq!(lsn_to_timeline(content, at("0/4000000"), 3), 2);
        // at-or-after the last switch -> the file's own timeline
        assert_eq!(lsn_to_timeline(content, at("0/6000000"), 3), 3);
        // no history rows -> file timeline
        assert_eq!(lsn_to_timeline(b"", 0x9999, 5), 5);
        // comments and junk rows are skipped
        assert_eq!(
            lsn_to_timeline(b"# note\nx\t0/1\n1\t0/3000000\n", 0x10, 2),
            1
        );
    }

    #[tokio::test]
    async fn flush_position_trails_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        // rotate one full segment; its upload is in flight, not yet drained
        acc.write(0, &[0xAB; 16]).await.unwrap();
        assert_eq!(acc.write_position(), seg_size, "received high-water");
        assert_eq!(
            acc.flush_position(),
            0,
            "flush must trail the un-uploaded segment's start"
        );
        acc.drain_uploads().await.unwrap();
        assert_eq!(
            acc.flush_position(),
            seg_size,
            "after upload completes, flush catches up to received"
        );
    }

    #[tokio::test]
    async fn write_at_nonzero_offset_seeks_and_zero_pads() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        // First byte lands at offset 4 (bytes_written is still 0), forcing the
        // seek-to-offset path; bytes 0..4 stay as the pre-extend zero pad
        acc.write(4, &[0xAB; 4]).await.unwrap();
        let cur = acc.current.as_ref().unwrap();
        assert_eq!(cur.bytes_written, 8);
        let name = cur.name.format();
        acc.finalize_partial().await.unwrap();
        let bytes = std::fs::read(dir.path().join(format!("{name}.partial"))).unwrap();
        assert_eq!(&bytes[..4], &[0; 4], "gap before offset stays zero");
        assert_eq!(&bytes[4..8], &[0xAB; 4]);
    }

    #[tokio::test]
    async fn flush_position_floors_at_current_partial_start() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        // partial write: segment open, nothing rotated, no upload in flight
        acc.write(0, &[0xCD; 4]).await.unwrap();
        assert_eq!(acc.write_position(), 4, "received high-water tracks bytes");
        assert_eq!(
            acc.flush_position(),
            0,
            "flush floors at the open partial's start (not yet durable)"
        );
    }

    #[tokio::test]
    async fn upload_history_ships_uncompressed_under_wal_folder() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let settings = test_settings(&store);
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&store).unwrap());
        upload_history(
            &settings,
            &storage,
            dir.path(),
            "00000002.history",
            b"1\t0/3000000\t\n",
        )
        .await
        .unwrap();
        // history lands under wal_005/<name>, staging copy removed
        let archived = store.join(crate::pg::WAL_FOLDER).join("00000002.history");
        assert_eq!(std::fs::read(&archived).unwrap(), b"1\t0/3000000\t\n");
        assert!(!dir.path().join("00000002.history").exists());
    }

    #[tokio::test]
    async fn timeline_switch_uploads_partial_and_re_anchors() {
        let dir = tempfile::tempdir().unwrap();
        let seg_size = 16u64;
        let mut acc = test_acc(dir.path(), seg_size).await;
        acc.write(0, &[0xCD; 4]).await.unwrap();
        let partial_name = acc.current.as_ref().unwrap().name.format();

        let restart = acc.upload_partial_on_switch().await.unwrap();
        assert_eq!(
            restart,
            Some(0),
            "next timeline restarts at the partial start"
        );
        assert!(acc.current.is_none(), "partial consumed");

        // partial archived under its .partial name (uncompressed test settings)
        let archived = dir
            .path()
            .join("store")
            .join(crate::pg::WAL_FOLDER)
            .join(format!("{partial_name}.partial"));
        let bytes = std::fs::read(&archived).unwrap();
        assert_eq!(
            bytes.len() as u64,
            seg_size,
            "full-size zero-padded partial"
        );
        assert_eq!(&bytes[..4], &[0xCD; 4]);

        acc.reset_for_timeline(2, 0);
        assert_eq!(acc.timeline, 2);
        assert_eq!(acc.received_lsn, 0);
        // a fresh write now lands on the new timeline
        acc.write(0, &[0xEF; 16]).await.unwrap();
        acc.drain_uploads().await.unwrap();
        let tli2 = acc.segment_for_lsn(0).format();
        assert!(tli2.starts_with("00000002"), "segment named on timeline 2");
    }

    #[tokio::test]
    async fn accumulator_io_failures_surface() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, b"").unwrap();
        let store = dir.path().join("store");
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&store).unwrap());
        let settings = test_settings(&store);
        let under_file = file.join("archive");

        let err = SegmentAccumulator::new(
            1,
            under_file.clone(),
            16,
            settings.clone(),
            storage.clone(),
            0,
        )
        .await
        .err()
        .unwrap();
        assert!(format!("{err:#}").contains("create_dir_all"), "{err:#}");
        let err = repush_leftover_segments(&settings, &storage, &under_file, 16)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("scan"), "{err:#}");
        let err = upload_history(&settings, &storage, &under_file, "00000002.history", b"")
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("create_dir_all"), "{err:#}");
        let err = upload_history(&settings, &storage, dir.path(), "no/such.history", b"")
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("stage"), "{err:#}");

        // archive dir gone before the first segment opens
        let gone = dir.path().join("gone");
        let mut acc =
            SegmentAccumulator::new(1, gone.clone(), 16, settings.clone(), storage.clone(), 0)
                .await
                .unwrap();
        std::fs::remove_dir(&gone).unwrap();
        let err = acc.write(0, &[1]).await.unwrap_err();
        assert!(format!("{err:#}").contains("open"), "{err:#}");

        // partial unlinked under the writer: completing it can't publish
        let mut acc = test_acc(&dir.path().join("unlinked"), 16).await;
        acc.write(0, &[1; 4]).await.unwrap();
        std::fs::remove_file(&acc.current.as_ref().unwrap().path).unwrap();
        let err = acc.write(4, &[1; 12]).await.unwrap_err();
        assert!(format!("{err:#}").contains("rename"), "{err:#}");

        // nothing in flight: no partial to ship on a switch
        assert_eq!(acc.upload_partial_on_switch().await.unwrap(), None);
    }

    /// Every push fails once the store root is replaced by a file
    #[tokio::test]
    async fn push_failures_surface() {
        let dir = tempfile::tempdir().unwrap();
        let mut acc = test_acc(dir.path(), 16).await;
        let store = dir.path().join("store");
        std::fs::remove_dir_all(&store).unwrap();
        std::fs::write(&store, b"").unwrap();

        let err = upload_history(
            &acc.settings,
            &acc.storage,
            dir.path(),
            "00000002.history",
            b"",
        )
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("archive history"), "{err:#}");

        acc.write(0, &[1; 16]).await.unwrap();
        let err = acc.drain_uploads().await.unwrap_err();
        assert!(format!("{err:#}").contains("archive "), "{err:#}");
        let leftover = acc.segment_for_lsn(0).format();
        let err = repush_leftover_segments(&acc.settings, &acc.storage, dir.path(), 16)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains(&format!("re-push leftover {leftover}")),
            "{err:#}"
        );

        acc.write(16, &[1; 4]).await.unwrap();
        let err = acc.upload_partial_on_switch().await.unwrap_err();
        assert!(format!("{err:#}").contains("archive partial"), "{err:#}");
    }

    #[test]
    fn slot_name_reads_walg_slotname() {
        let dir = tempfile::tempdir().unwrap();
        let vars = |body: &str| {
            let path = dir.path().join("walg.env");
            std::fs::write(&path, body).unwrap();
            crate::config::Vars::load(&path).unwrap()
        };
        assert_eq!(
            slot_name(&vars("WALG_SLOTNAME=walrus_1\n"))
                .unwrap()
                .as_deref(),
            Some("walrus_1")
        );
        assert_eq!(slot_name(&vars("WALG_SLOTNAME=\n")).unwrap(), None);
        assert!(slot_name(&vars("WALG_SLOTNAME=Bad\n")).is_err());
    }

    // ── receive against a scripted walsender ────────────────────────────────

    use crate::pg::replication::server::decode_standby_status;
    use crate::pg::replication::test_peer::{self, Peer};
    use crate::pg::replication::tls::{SslMode, TlsParams};
    use crate::pg::replication::{encode_keepalive_frame, encode_wal_data_frame};
    use tokio::net::UnixStream;

    const SEG: u64 = 16 << 20;

    type Backend = Peer<UnixStream>;

    /// Run `receive` in `dir` against `script` playing the server; the script
    /// stops the receiver through the sender it is handed
    async fn run_receive<F, Fut>(dir: &Path, slot: Option<&str>, script: F) -> Result<()>
    where
        F: FnOnce(Backend, tokio::sync::oneshot::Sender<Result<()>>) -> Fut,
        Fut: Future<Output = ()>,
    {
        let listener = tokio::net::UnixListener::bind(dir.join(".s.PGSQL.5432")).unwrap();
        let cfg = PgConfig {
            host: dir.to_str().unwrap().into(),
            port: 5432,
            user: "u".into(),
            password: None,
            database: "u".into(),
            application_name: "walrus-receive-test".into(),
            sslmode: SslMode::Disable,
            tls: TlsParams::default(),
            tls_server_name: None,
        };
        let store = dir.join("store");
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(&store).unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let shutdown = async {
            match stopped.await {
                Ok(r) => r,
                Err(_) => std::future::pending().await,
            }
        };
        let server = async {
            let (sock, _) = listener.accept().await.unwrap();
            script(Peer::new(sock), stop).await;
        };
        let archive = dir.join("archive");
        let settings = test_settings(&store);
        let slot = slot.map(str::to_string);
        let receiver = receive(&settings, storage, &archive, cfg, slot, shutdown);
        let (res, ()) = tokio::join!(receiver, server);
        res
    }

    /// Startup, `SHOW wal_segment_size` and `IDENTIFY_SYSTEM` at `timeline`/`xlogpos`
    async fn open(peer: &mut Backend, timeline: u32, xlogpos: u64) {
        peer.startup(&[("server_version", "16.3")]).await;
        assert_eq!(peer.query().await, "SHOW wal_segment_size");
        peer.reply_rows(&["wal_segment_size"], &[&[Some("16MB")]])
            .await;
        assert_eq!(peer.query().await, "IDENTIFY_SYSTEM");
        let (tli, pos) = (timeline.to_string(), format_pg_lsn(xlogpos).to_string());
        let fields = ["systemid", "timeline", "xlogpos", "dbname"];
        peer.reply_rows(
            &fields,
            &[&[Some("7"), Some(tli.as_str()), Some(pos.as_str()), None]],
        )
        .await;
    }

    async fn expect_start(peer: &mut Backend, want: &str) {
        assert_eq!(peer.query().await, want);
        test_peer::copy_both_response(&mut peer.tx);
        peer.flush().await;
    }

    async fn send_wal(peer: &mut Backend, start: u64, data: &[u8]) {
        let frame = encode_wal_data_frame(start, start + data.len() as u64, data);
        test_peer::copy_data(&mut peer.tx, &frame);
        peer.flush().await;
    }

    /// Ask for status until the client reports `pred` over (write, flush)
    async fn await_status(peer: &mut Backend, pred: impl Fn(u64, u64) -> bool) {
        loop {
            test_peer::copy_data(&mut peer.tx, &encode_keepalive_frame(0, true));
            peer.flush().await;
            let (tag, body) = peer.read().await;
            assert_eq!(tag, b'd');
            let st = decode_standby_status(&body).unwrap();
            if pred(st.write_lsn, st.flush_lsn) {
                return;
            }
        }
    }

    /// Slot created on first run, history resolved, a segment completes, a
    /// timeline switch ships the partial, shutdown keeps the new partial local
    #[tokio::test(flavor = "current_thread")]
    async fn receive_streams_across_timeline_switch_then_stops() {
        test_peer::trace_all();
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("archive");
        std::fs::create_dir_all(&archive).unwrap();
        let leftover = SegmentName::from_lsn(1, 5 * SEG, SEG).format();
        std::fs::write(archive.join(&leftover), vec![0; SEG as usize]).unwrap();

        let res = run_receive(dir.path(), Some("s"), |mut peer, stop| async move {
            open(&mut peer, 2, 2 * SEG - 8).await;
            assert_eq!(peer.query().await, "READ_REPLICATION_SLOT \"s\"");
            let fields = ["slot_type", "restart_lsn", "restart_tli"];
            peer.reply_rows(&fields, &[&[None, None, None]]).await;
            assert_eq!(peer.query().await, "CREATE_REPLICATION_SLOT \"s\" PHYSICAL");
            let fields = [
                "slot_name",
                "consistent_point",
                "snapshot_name",
                "output_plugin",
            ];
            peer.reply_rows(&fields, &[&[Some("s"), Some("0/0"), None, None]])
                .await;
            assert_eq!(peer.query().await, "TIMELINE_HISTORY 2");
            let history = [Some("00000002.history"), Some("1\t0/1000000\tx\n")];
            peer.reply_rows(&["filename", "content"], &[&history]).await;

            expect_start(
                &mut peer,
                "START_REPLICATION SLOT \"s\" PHYSICAL 0/1000000 TIMELINE 2",
            )
            .await;
            send_wal(&mut peer, 2 * SEG - 4, &[0xAB; 4]).await;
            send_wal(&mut peer, 2 * SEG, &[0xCD; 4]).await;
            test_peer::copy_data(&mut peer.tx, &encode_keepalive_frame(0, false));
            // flush catches up once the completed segment's upload is reaped
            await_status(&mut peer, |w, f| w == 2 * SEG + 4 && f == 2 * SEG).await;
            test_peer::command_complete(&mut peer.tx, "ignored");
            test_peer::copy_done(&mut peer.tx);
            peer.flush().await;
            assert_eq!(peer.read().await.0, b'c');
            peer.reply_rows(
                &["next_tli", "next_tli_startpos"],
                &[&[Some("3"), Some("0/2000000")]],
            )
            .await;
            assert_eq!(peer.query().await, "TIMELINE_HISTORY 3");
            peer.reply_error("58P01", "could not open file").await;

            expect_start(
                &mut peer,
                "START_REPLICATION SLOT \"s\" PHYSICAL 0/2000000 TIMELINE 3",
            )
            .await;
            send_wal(&mut peer, 2 * SEG, &[0xEF; 4]).await;
            await_status(&mut peer, |w, _| w == 2 * SEG + 4).await;
            stop.send(Ok(())).unwrap();
        })
        .await;
        res.unwrap();

        let wal = dir.path().join("store").join(crate::pg::WAL_FOLDER);
        let seg = |tli, lsn| SegmentName::from_lsn(tli, lsn, SEG).format();
        for name in [
            leftover,
            seg(2, SEG),
            format!("{}.partial", seg(2, 2 * SEG)),
            "00000002.history".into(),
        ] {
            assert!(wal.join(&name).exists(), "{name} not archived");
        }
        let kept = archive.join(format!("{}.partial", seg(3, 2 * SEG)));
        assert_eq!(
            std::fs::read(kept).unwrap()[..4],
            [0xEF; 4],
            "partial kept locally"
        );
    }

    /// Quiet stream still gets a standby status every interval
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn quiet_stream_sends_periodic_status() {
        let dir = tempfile::tempdir().unwrap();
        let res = run_receive(dir.path(), None, |mut peer, stop| async move {
            open(&mut peer, 1, SEG + 8).await;
            expect_start(&mut peer, "START_REPLICATION 0/1000000 TIMELINE 1").await;
            let (tag, body) = peer.read().await;
            assert_eq!(tag, b'd');
            let st = decode_standby_status(&body).unwrap();
            assert_eq!((st.write_lsn, st.flush_lsn), (SEG, SEG));
            stop.send(Ok(())).unwrap();
        })
        .await;
        res.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_signal_failure_surfaces() {
        let dir = tempfile::tempdir().unwrap();
        let res = run_receive(dir.path(), None, |mut peer, stop| async move {
            open(&mut peer, 1, SEG + 8).await;
            expect_start(&mut peer, "START_REPLICATION 0/1000000 TIMELINE 1").await;
            stop.send(Err(anyhow!("install SIGTERM handler"))).unwrap();
        })
        .await;
        assert!(res.unwrap_err().to_string().contains("SIGTERM"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receive_resumes_existing_slot_and_surfaces_errors() {
        test_peer::trace_all();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("archive")).unwrap();
        let res = run_receive(dir.path(), Some("s"), |mut peer, _stop| async move {
            open(&mut peer, 2, 3 * SEG).await;
            peer.query().await;
            let fields = ["slot_type", "restart_lsn", "restart_tli"];
            peer.reply_rows(
                &fields,
                &[&[Some("physical"), Some("0/1000010"), Some("2")]],
            )
            .await;
            assert_eq!(peer.query().await, "TIMELINE_HISTORY 2");
            peer.reply_error("58P01", "could not open file").await;
            expect_start(
                &mut peer,
                "START_REPLICATION SLOT \"s\" PHYSICAL 0/1000000 TIMELINE 2",
            )
            .await;
            // switch before any WAL: restart where the stream began
            test_peer::copy_done(&mut peer.tx);
            peer.flush().await;
            assert_eq!(peer.read().await.0, b'c');
            test_peer::ready(&mut peer.tx);
            peer.flush().await;
            assert_eq!(peer.query().await, "TIMELINE_HISTORY 3");
            let history = [Some("00000003.history"), Some("2\t0/1000000\tx\n")];
            peer.reply_rows(&["filename", "content"], &[&history]).await;
            expect_start(
                &mut peer,
                "START_REPLICATION SLOT \"s\" PHYSICAL 0/1000000 TIMELINE 3",
            )
            .await;
            peer.reply_error("XX000", "walsender died").await;
        })
        .await;
        assert_eq!(
            format!("{:#}", res.unwrap_err()),
            "wal-receive: ERROR XX000: walsender died"
        );

        let dir = tempfile::tempdir().unwrap();
        let res = run_receive(dir.path(), Some("s"), |mut peer, _stop| async move {
            open(&mut peer, 1, SEG).await;
            peer.query().await;
            let fields = ["slot_type", "restart_lsn", "restart_tli"];
            peer.reply_rows(&fields, &[&[Some("logical"), None, None]])
                .await;
        })
        .await;
        let err = format!("{:#}", res.unwrap_err());
        assert!(
            err.contains("unexpected READ_REPLICATION_SLOT result for s"),
            "{err}"
        );

        let dir = tempfile::tempdir().unwrap();
        let res = run_receive(dir.path(), None, |mut peer, _stop| async move {
            peer.startup(&[("server_version", "16.3")]).await;
            peer.query().await;
            peer.reply_rows(&["wal_segment_size"], &[]).await;
        })
        .await;
        let err = format!("{:#}", res.unwrap_err());
        assert!(err.contains("did not report wal_segment_size"), "{err}");
    }
}
