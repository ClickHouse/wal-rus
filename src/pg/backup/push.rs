//! backup-push: streaming BASE_BACKUP via the postgres replication protocol
//!
//! Pipeline:
//!   BASE_BACKUP archive (per tablespace) → tar_streamer (path remap +
//!   per-file metadata + part rotation at WALG_TAR_SIZE_THRESHOLD) →
//!   compression → counting reader → Storage::put
//!
//! The data dir's `global/pg_control` is teed into a separate `pg_control.tar`
//! so `backup-fetch` can apply it last (matches wal-g's restore ordering)
//!
//! Local PGDATA is optional; absent it, the sentinel records the PG-reported
//! `data_directory` and we never touch the local filesystem

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use tokio::sync::mpsc;

use crate::compression::{self, AsyncBufReader, AsyncReader};
use crate::concurrency::BoundedTasks;
use crate::config::Settings;
use crate::pg::backup::delta;
use crate::pg::backup::tar_streamer::{self, DeltaContext, StreamerOpts, tablespace_prefix};
use crate::pg::backup::{
    BACKUP_NAME_PREFIX, FileDescription, TablespaceSpec, format_backup_name, format_pg_lsn,
    tar_part_key,
};
use crate::pg::replication::PgConfig;
use crate::pg::replication::base_backup::{
    BackupEvent, BaseBackupOpts, ChannelReader, Tablespace, max_rate_kib_from_bytes,
    run_base_backup,
};
use crate::pg::replication::conn::ReplicationConn;
use crate::storage::DynStorage;
use crate::time::Timestamp;

pub use super::push_common::PushArgs;
use super::push_common::{
    Finalize, build_delta_map_from_summaries, finalize_backup, reserve_backup_name,
    resolve_backup_name, wrap_counted_reader, wrap_with_counter,
};

/// Entry name (post-remap) that should be teed into a standalone tar so
/// restore can apply it last
const PG_CONTROL_ENTRY: &str = "global/pg_control";

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    args: PushArgs,
    cfg: PgConfig,
) -> Result<()> {
    // A local PGDATA directory selects the filesystem source (wal-g
    // semantics): walks the data dir & packs parts concurrently. Without a
    // readable local pgdata, fall through to the single-stream BASE_BACKUP path
    if let Some(pgdata) = args.pgdata.as_deref()
        && super::fs_push::is_pgdata_dir(pgdata)
    {
        return super::fs_push::handle(settings, storage, args, cfg).await;
    }

    let start_time = Timestamp::now();

    // Resolve a delta parent if WALG_DELTA_MAX_STEPS > 0 (or --delta-from-
    // wal-summaries). When found, build a delta map after BackupEvent::Start
    // (its end-LSN is only known then) & feed it into the streamer
    //
    // `--full` short-circuits delta detection entirely (matches wal-g's
    // `--full` flag). Output encoding is `--increment-format` (wi1 default),
    // independent of whether the map came from WAL walk or wal-summaries
    let parent = if args.full {
        None
    } else {
        delta::configure_delta_parent(&storage, &settings.delta, args.is_permanent).await?
    };
    let increment_format = args.increment_format;
    if let Some(p) = parent.as_ref() {
        // A restore chain reconstructs linearly via increment_from, so it must
        // use one format end-to-end: wal-g can't read native, & each apply
        // assumes the parent state was written by the same scheme. Refuse to
        // extend a delta parent with a different format (full parents start a
        // fresh chain, so they're unconstrained)
        if let Some(parent_fmt) = p.parent_increment_format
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
            "delta parent {} (count={}, start_lsn={}, format={:?})",
            p.name,
            p.increment_count,
            format_pg_lsn(p.start_lsn),
            increment_format,
        );
    }

    tracing::info!(
        target: "backup_push",
        "connecting to {}:{} as {} (db={})",
        cfg.host,
        cfg.port,
        cfg.user,
        cfg.database
    );
    let mut conn = ReplicationConn::connect(&cfg).await?;
    let pg_version = conn.server_pg_version();
    let system_identifier = conn.identify_system().await?.system_id;
    let data_directory = match args.pgdata.as_ref() {
        Some(p) => p
            .canonicalize()
            .unwrap_or_else(|_| p.clone())
            .display()
            .to_string(),
        None => fetch_setting(&mut conn, "data_directory")
            .await
            .unwrap_or_default(),
    };

    // `--delta-from-wal-summaries`: server-side preconditions checked up
    // front. PG17 + summarize_wal=on are hard requirements; abort early on
    // either miss. The map itself is built once BackupEvent::Start delivers
    // the new start LSN, since `[parent.start_lsn, this.start_lsn)` is the
    // input range for both wal-summary & WAL-walk paths
    if args.delta_from_wal_summaries {
        if pg_version < 170000 {
            bail!(
                "--delta-from-wal-summaries requires PostgreSQL 17 or newer (server reports {pg_version})"
            );
        }
        let on = fetch_setting(&mut conn, "summarize_wal").await?;
        if on.trim() != "on" {
            bail!("--delta-from-wal-summaries requires summarize_wal=on on the server");
        }
        if parent.is_some() && args.pgdata.is_none() {
            bail!(
                "--delta-from-wal-summaries requires local PGDATA: WAL summaries live on \
                 the PG host filesystem & cannot be read remotely"
            );
        }
    }

    let label = format!("walrus {}", Timestamp::now().basic());
    let max_rate_kib = max_rate_kib_from_bytes(settings.disk_rate_limit);
    if let Some(rate) = max_rate_kib {
        tracing::info!(
            target: "backup_push",
            "BASE_BACKUP rate limited to {rate} kB/s (WALG_DISK_RATE_LIMIT)",
        );
    }
    let opts = BaseBackupOpts {
        label: label.clone(),
        fast_checkpoint: args.fast_checkpoint,
        no_verify_checksums: args.no_verify_checksums,
        max_rate_kib,
        // wal-g push uploads tablespaces separately and ships WAL via
        // `wal-push`; inlining the segments would duplicate them
        wal: false,
        // finalize_backup polls storage instead
        no_wait: args.wait_for_archive,
    };

    let (tx, mut rx) = mpsc::channel::<Result<BackupEvent>>(2);
    let pump = tokio::spawn(run_base_backup(conn, opts, tx));

    let tar_size = if args.tar_size_threshold == 0 {
        tar_streamer::DEFAULT_TAR_SIZE_THRESHOLD
    } else {
        args.tar_size_threshold
    };

    let mut start_lsn = None;
    let mut backup_name: Option<String> = None;
    let mut uncompressed_size: i64 = 0;
    let mut compressed_size: i64 = 0;
    let mut file_no: u32 = 0;
    let mut tablespace_list: Vec<Tablespace> = Vec::new();
    let mut end_lsn: Option<u64> = None;
    let mut all_files: std::collections::HashMap<String, FileDescription> =
        std::collections::HashMap::new();
    let mut tar_file_sets: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    let mut pg_control_tee: Option<Bytes> = None;
    // Built when BackupEvent::Start arrives, then shared by every tablespace
    // streamer for this push. Stays None for full backups
    let mut delta_context: Option<DeltaContext> = None;

    while let Some(event) = rx.recv().await {
        let event = event?;
        match event {
            BackupEvent::Start(info) => {
                start_lsn = Some(info.start_lsn);
                tablespace_list = info.tablespaces.clone();
                let seg_size = crate::pg::wal::segment::wal_segment_size();
                let base_name = format_backup_name(info.timeline, info.start_lsn, seg_size);
                debug_assert!(base_name.starts_with(BACKUP_NAME_PREFIX));
                tracing::info!(
                    target: "backup_push",
                    "BASE_BACKUP started: lsn={} timeline={} tablespaces={}",
                    format_pg_lsn(info.start_lsn),
                    info.timeline,
                    info.tablespaces.len()
                );

                // Build the delta map once we know the upper LSN bound. WAL
                // walk vs wal-summaries decided by --delta-from-wal-summaries.
                // Failures here drop us to a full backup rather than aborting
                // (wal-g semantics: a partial delta is worse than a full)
                if let Some(p) = parent.as_ref() {
                    let span = info.start_lsn.saturating_sub(p.start_lsn);
                    if info.start_lsn <= p.start_lsn {
                        tracing::warn!(
                            target: "backup_push",
                            "new start LSN {:X} <= parent {:X}; producing a full backup",
                            info.start_lsn,
                            p.start_lsn,
                        );
                    } else if args.delta_from_wal_summaries {
                        match build_delta_map_from_summaries(
                            settings,
                            &storage,
                            args.pgdata.as_deref(),
                            info.timeline,
                            p.start_lsn,
                            info.start_lsn,
                        )
                        .await
                        {
                            Ok(map) => {
                                tracing::info!(
                                    target: "backup_push",
                                    "delta map built from wal-summaries: \
                                     {} dirty page(s) over {} bytes of WAL",
                                    map.len(),
                                    span,
                                );
                                delta_context = Some(DeltaContext {
                                    map: Arc::new(map),
                                    format: increment_format,
                                    parent_files: p.parent_files.clone(),
                                    // stream source has no random page access
                                    parent_start_lsn: None,
                                });
                            }
                            Err(e) => {
                                tracing::warn!(
                                    target: "backup_push",
                                    "delta map from wal-summaries failed ({e:#}); \
                                     producing a full backup",
                                );
                            }
                        }
                    } else {
                        match delta::build_delta_map_from_wal(
                            settings,
                            &storage,
                            p.timeline,
                            p.start_lsn,
                            info.start_lsn,
                            settings.compression,
                            None,
                        )
                        .await
                        {
                            Ok(map) => {
                                tracing::info!(
                                    target: "backup_push",
                                    "delta map built from WAL walk: \
                                     {} dirty page(s) over {} bytes of WAL",
                                    map.len(),
                                    span,
                                );
                                delta_context = Some(DeltaContext {
                                    map: Arc::new(map),
                                    format: increment_format,
                                    parent_files: p.parent_files.clone(),
                                    // stream source has no random page access
                                    parent_start_lsn: None,
                                });
                            }
                            Err(e) => {
                                tracing::warn!(
                                    target: "backup_push",
                                    "delta map from WAL walk failed ({e:#}); \
                                     producing a full backup",
                                );
                            }
                        }
                    }
                }

                let name =
                    resolve_backup_name(&base_name, parent.as_ref(), delta_context.is_some());
                reserve_backup_name(&storage, &name).await?;
                backup_name = Some(name);
            }
            BackupEvent::Archive { meta, body } => {
                let name = backup_name.as_ref().expect("pump sends Start first");
                let is_data_dir = meta.is_data_dir();
                let prefix = if is_data_dir {
                    None
                } else {
                    Some(tablespace_prefix(meta.oid))
                };
                let tee_names = if is_data_dir {
                    vec![PG_CONTROL_ENTRY.to_string()]
                } else {
                    Vec::new()
                };
                let archive_reader: AsyncReader = Box::pin(ChannelReader::new(body));
                let (counter_handle, counted) = wrap_with_counter(archive_reader);

                let streamer_opts = StreamerOpts {
                    prefix,
                    tee_names,
                    max_tar_size: tar_size,
                    starting_file_no: file_no,
                    queue_depth: settings.upload_queue,
                    delta_context: delta_context.clone(),
                };
                let archive_label = if is_data_dir {
                    "base.tar".to_string()
                } else {
                    format!("{}.tar", meta.oid)
                };
                tracing::info!(
                    target: "backup_push",
                    "streaming {archive_label} via tarball streamer (threshold={tar_size} bytes, \
                     upload_concurrency={}, upload_queue={})",
                    settings.upload_concurrency,
                    settings.upload_queue,
                );
                let (mut parts_rx, streamer_task) = tar_streamer::start(counted, streamer_opts);

                let mut uploads =
                    BoundedTasks::new(settings.upload_concurrency, "upload", |r: Result<u64>| {
                        compressed_size += r? as i64;
                        Ok(())
                    });
                while let Some(part_res) = parts_rx.recv().await {
                    let part =
                        part_res.with_context(|| format!("streamer part: {archive_label}"))?;
                    let key = tar_part_key(name, part.file_no, settings.compression.extension());
                    tracing::info!(target: "backup_push", "uploading {archive_label} to {key}");
                    file_no = file_no.max(part.file_no);

                    let s = storage.clone();
                    let cfg = settings.clone();
                    uploads
                        .spawn(async move {
                            let reader: AsyncBufReader = Box::pin(part.reader);
                            let compressed = compression::encode_buffered(
                                cfg.compression,
                                reader,
                                cfg.compression_level,
                            );
                            let encrypted = cfg.encrypt(compressed);
                            let counter = Arc::new(AtomicU64::new(0));
                            let counting = wrap_counted_reader(encrypted, counter.clone());
                            let throttled = cfg.throttle_network(counting);
                            s.put(&key, throttled, None)
                                .await
                                .with_context(|| format!("put {key}"))?;
                            Ok(counter.load(Ordering::Relaxed))
                        })
                        .await?;
                }

                let result = streamer_task
                    .await
                    .context("streamer task join")?
                    .with_context(|| format!("streamer task: {archive_label}"))?;
                uploads.join().await?;
                file_no = result.last_file_no;
                uncompressed_size += counter_handle.bytes() as i64;
                for (name, meta) in result.files {
                    all_files.insert(
                        name,
                        FileDescription {
                            is_incremented: meta.is_incremented,
                            is_skipped: meta.is_skipped,
                            mtime: meta.mtime,
                            updates_count: 0,
                            corrupt_blocks: None,
                        },
                    );
                }
                for (k, v) in result.tar_file_sets {
                    tar_file_sets.entry(k).or_default().extend(v);
                }
                if is_data_dir && let Some(t) = result.tee_bytes {
                    pg_control_tee = Some(t);
                }
            }
            BackupEvent::Finish(info) => {
                end_lsn = Some(info.end_lsn);
                tracing::info!(
                    target: "backup_push",
                    "BASE_BACKUP finished at {}",
                    format_pg_lsn(info.end_lsn)
                );
            }
        }
    }

    pump.await.context("join base backup stream task")?;

    let backup_name = backup_name.ok_or_else(|| anyhow!("no start info received"))?;
    let start_lsn = start_lsn.ok_or_else(|| anyhow!("no start LSN received"))?;
    let end_lsn = end_lsn.ok_or_else(|| anyhow!("no end LSN received"))?;

    // Build TablespaceSpec from non-default tablespaces. Mirrors wal-g
    let user_tablespaces: Vec<&Tablespace> =
        tablespace_list.iter().filter(|t| !t.is_default()).collect();
    let tablespace_spec = if user_tablespaces.is_empty() {
        None
    } else {
        let mut spec = TablespaceSpec::new(&data_directory);
        for t in &user_tablespaces {
            spec.add(t.oid, &t.location);
        }
        Some(spec)
    };

    finalize_backup(Finalize {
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
        tablespace_count: tablespace_list.len(),
        all_files,
        tar_file_sets,
        pg_control_tee,
        parent: parent.as_ref(),
        delta_context: delta_context.as_ref(),
        args: &args,
        start_time,
        part_count: file_no,
    })
    .await
}

async fn fetch_setting(conn: &mut ReplicationConn, name: &str) -> Result<String> {
    let rows = conn.query_rows(&format!("SHOW {name}")).await?;
    rows.into_iter()
        .next()
        .and_then(|cols| cols.into_iter().next().flatten())
        .ok_or_else(|| anyhow!("SHOW {name} returned no rows"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg::backup::increment::Format;
    use crate::pg::backup::test_fixtures::{
        Op, fault_store, fs_store, lsn_for_seg, one_record_segment, put_bytes, trace_all,
    };
    use crate::pg::backup::test_pg::{Reply, base_backup, row, serve, tar_of};
    use crate::pg::backup::{BackupSentinelDtoV2, load_json, sentinel_key};

    const SPC_OID: u32 = 16400;

    /// Fake walsender for one BASE_BACKUP at segment `seg`
    async fn pg(version: &'static str, summarize_wal: &'static str, seg: u64) -> PgConfig {
        let page = vec![0u8; 8192];
        let base = tar_of(&[
            ("PG_VERSION", b"17"),
            ("global/pg_control", &page),
            ("base/16384/16385", &page),
        ]);
        pg_with(version, summarize_wal, seg, base).await
    }

    async fn pg_with(
        version: &'static str,
        summarize_wal: &'static str,
        seg: u64,
        base: Vec<u8>,
    ) -> PgConfig {
        let page = vec![0u8; 8192];
        let spc = tar_of(&[("PG_17_202406281/16384/16390", &page)]);
        serve(version, move |q| match q {
            "IDENTIFY_SYSTEM" => row(&["7000000000000000001", "1", "0/3000000", "postgres"]),
            "SHOW data_directory" => Reply::Rows(Vec::new()),
            "SHOW summarize_wal" => row(&[summarize_wal]),
            _ => base_backup(
                1,
                lsn_for_seg(seg),
                lsn_for_seg(seg) + 0x100,
                &[(SPC_OID, "/srv/spc")],
                &[("base.tar", &base), (&format!("{SPC_OID}.tar"), &spc)],
            ),
        })
        .await
    }

    fn settings(max_steps: u32) -> Settings {
        let mut s = Settings {
            compression: crate::compression::Method::None,
            disk_rate_limit: 1 << 20,
            ..Default::default()
        };
        s.delta.max_steps = max_steps;
        s
    }

    fn args() -> PushArgs {
        PushArgs {
            tar_size_threshold: 1 << 20,
            ..Default::default()
        }
    }

    async fn push(s: &Settings, store: &DynStorage, a: PushArgs, seg: u64) -> Result<()> {
        handle(s, store.clone(), a, pg("17.2", "on", seg).await).await
    }

    async fn sentinel(store: &DynStorage, name: &str) -> BackupSentinelDtoV2 {
        load_json(store, &sentinel_key(name), 1 << 20)
            .await
            .unwrap()
    }

    fn name(seg: u64) -> String {
        format_backup_name(1, lsn_for_seg(seg), lsn_for_seg(1))
    }

    async fn put_wal(store: &DynStorage, seg: u64) {
        let key = format!("{}/{}", crate::pg::WAL_FOLDER, &name(seg)[5..]);
        put_bytes(store, &key, one_record_segment(7)).await;
    }

    #[tokio::test]
    async fn full_push_records_tablespaces() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let a = PushArgs {
            pgdata: Some(dir.path().join("absent")),
            ..args()
        };
        push(&settings(0), &store, a, 2).await.unwrap();
        let v2 = sentinel(&store, &name(2)).await;
        let spec = v2.sentinel.tablespace_spec.unwrap();
        assert!(v2.data_dir.ends_with("absent"), "{}", v2.data_dir);
        assert_eq!(spec.tablespace_names, [SPC_OID.to_string()]);
    }

    #[tokio::test]
    async fn delta_from_wal_walk_then_format_mismatch() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let s = settings(3);
        push(&s, &store, args(), 2).await.unwrap();
        put_wal(&store, 2).await;
        push(&s, &store, args(), 3).await.unwrap();
        let delta = format!("{}_D_{}", name(3), &name(2)[5..]);
        let v2 = sentinel(&store, &delta).await;
        assert_eq!(v2.sentinel.increment_from.as_deref(), Some(&*name(2)));

        // second step records chain root from parent's increment_full_name
        put_wal(&store, 3).await;
        push(&s, &store, args(), 4).await.unwrap();
        let delta = format!("{}_D_{}", name(4), &delta[5..]);
        let v2 = sentinel(&store, &delta).await;
        assert_eq!(v2.sentinel.increment_full_name.as_deref(), Some(&*name(2)));

        let a = PushArgs {
            increment_format: Format::Native,
            ..args()
        };
        let err = push(&s, &store, a, 5).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("increment format mismatch"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn failed_or_empty_delta_span_falls_back_to_full() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let s = settings(1);
        push(&s, &store, args(), 3).await.unwrap();
        // parent at same LSN: span empty, falls back to full of a taken name
        let err = push(&s, &store, args(), 3).await.unwrap_err();
        assert!(format!("{err:#}").contains("cannot reserve"), "{err:#}");
        // no archived WAL for [seg 3, seg 4)
        push(&s, &store, args(), 4).await.unwrap();
        assert!(
            sentinel(&store, &name(4))
                .await
                .sentinel
                .increment_from
                .is_none()
        );
    }

    #[tokio::test]
    async fn summaries_preconditions() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let s = settings(1);
        let a = PushArgs {
            delta_from_wal_summaries: true,
            ..args()
        };
        let old = pg("16.4", "on", 2).await;
        let err = handle(&s, store.clone(), a.clone(), old).await.unwrap_err();
        assert!(format!("{err:#}").contains("PostgreSQL 17"), "{err:#}");
        let off = pg("17.2", "off", 2).await;
        let err = handle(&s, store.clone(), a.clone(), off).await.unwrap_err();
        assert!(format!("{err:#}").contains("summarize_wal=on"), "{err:#}");

        push(&s, &store, args(), 2).await.unwrap();
        let err = push(&s, &store, a, 3).await.unwrap_err();
        assert!(format!("{err:#}").contains("local PGDATA"), "{err:#}");
    }

    /// No summaries dir: whole span raw-walked from archive, then a span with
    /// no WAL anywhere fails the walk & falls back to full
    #[tokio::test]
    async fn summaries_delta_raw_walks_uncovered_span() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path().join("store").as_path());
        let pgdata = dir.path().join("pgdata");
        std::fs::create_dir_all(pgdata.join("pg_wal")).unwrap();
        let s = settings(3);
        let a = PushArgs {
            pgdata: Some(pgdata),
            delta_from_wal_summaries: true,
            ..args()
        };
        push(&s, &store, args(), 2).await.unwrap();
        put_wal(&store, 2).await;
        push(&s, &store, a.clone(), 3).await.unwrap();
        let delta = format!("{}_D_{}", name(3), &name(2)[5..]);
        assert!(
            sentinel(&store, &delta)
                .await
                .sentinel
                .increment_from
                .is_some()
        );

        push(&s, &store, a, 5).await.unwrap();
        assert!(
            sentinel(&store, &name(5))
                .await
                .sentinel
                .increment_from
                .is_none()
        );
    }

    #[tokio::test]
    async fn upload_errors_surface() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let fails: [fn(Op, &str) -> bool; 3] = [
            |op, k| op == Op::Put && k.contains("part_"),
            |op, k| op == Op::Put && k.contains(crate::pg::backup::PG_CONTROL_TARNAME),
            |op, k| op == Op::Put && k.ends_with(crate::pg::backup::FILES_METADATA_FILENAME),
        ];
        for fail in fails {
            let store = fault_store(fs_store(dir.path()), fail);
            let err = push(&settings(0), &store, args(), 2).await.unwrap_err();
            assert!(format!("{err:#}").contains("injected Put"), "{err:#}");
        }
    }

    #[tokio::test]
    async fn corrupt_archive_fails_streamer() {
        trace_all();
        let dir = tempfile::tempdir().unwrap();
        let store = fs_store(dir.path());
        let cfg = pg_with("17.2", "on", 2, vec![1u8; 512]).await;
        let err = handle(&settings(0), store, args(), cfg).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("streamer task: base.tar"),
            "{err:#}"
        );
    }
}
