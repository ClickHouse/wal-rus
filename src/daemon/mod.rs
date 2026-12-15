//! Daemon mode
//!
//! Wire-compatible with wal-g's `internal/daemon/` socket protocol so we can
//! serve as a drop-in archive_command target while sharing PG hosts
//!
//! Protocol per message: 1 byte type, 2 byte big-endian length (includes the
//! 3-byte header), then optional argument body. Arg body for >=2 args is:
//! 1 byte arg-count, then per-arg [u16 BE length, bytes]. With 1 arg the body
//! is the raw arg bytes. Replies are a bare type byte with no length

pub mod client;
pub mod protocol;
mod systemd;
mod uploader;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};

use crate::config::Settings;
use crate::pg::wal;
use crate::storage::DynStorage;

use protocol::{MessageType, parse_args, read_message};
use uploader::Uploader;

/// pg_wal lives directly under PGDATA; archive_command passes a bare segment
/// name while restore_command passes a `pg_wal/`-relative path
const PG_WAL: &str = "pg_wal";

/// `WALG_DAEMON_WAL_UPLOAD_TIMEOUT` default, matching wal-g
pub const DEFAULT_PUSH_TIMEOUT: Duration = Duration::from_secs(60);

/// Per-daemon shared state: the standing uploader, the resolved PGDATA used
/// to turn PG's `%f`/`%p` arguments into absolute paths, and the per-push
/// upload deadline
struct Daemon {
    uploader: Arc<Uploader>,
    pgdata: Option<PathBuf>,
    push_timeout: Duration,
}

pub async fn serve(
    socket: &Path,
    settings: Settings,
    storage: DynStorage,
    push_timeout: Duration,
    pgdata: Option<PathBuf>,
) -> Result<()> {
    if socket.exists() {
        std::fs::remove_file(socket)
            .with_context(|| format!("remove stale socket {}", socket.display()))?;
    }
    let listener =
        UnixListener::bind(socket).with_context(|| format!("bind {}", socket.display()))?;
    tracing::info!("daemon listening on {}", socket.display());

    // One standing uploader shared across connections holds the look-ahead
    // pool + in-process bookkeeping (see uploader.rs)
    let daemon = Arc::new(Daemon {
        uploader: Arc::new(Uploader::new(Arc::new(settings), storage)),
        pgdata,
        push_timeout,
    });

    spawn_sigusr1_listener()?;
    #[cfg(target_os = "linux")]
    {
        systemd::notify("READY=1");
        systemd::spawn_watchdog();
    }

    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(handle_conn(stream, daemon.clone()));
    }
}

/// Reload logging config on SIGUSR1, matching wal-g's signal handler
fn spawn_sigusr1_listener() -> Result<()> {
    let mut sig = signal(SignalKind::user_defined1()).context("listen for SIGUSR1")?;
    tokio::spawn(async move {
        // recv yields None only once the runtime shuts down, dropping this task
        loop {
            sig.recv().await;
            crate::log::reconfigure();
            tracing::info!("reloaded logging config (SIGUSR1)");
        }
    });
    Ok(())
}

/// Resolve a daemon WAL path the way wal-g's getFullPath does. PG's
/// archive_command passes `%f` (bare segment name) and restore_command `%p`
/// (`pg_wal/RECOVERYXLOG`, relative to the data dir); both resolve under
/// PGDATA. walrus's own client sends absolute paths, honored as-is. Without
/// PGDATA, relative args stay cwd-relative (pre-PGDATA behavior)
fn resolve_pgdata_path(arg: &str, pgdata: Option<&Path>, under_pg_wal: bool) -> PathBuf {
    let p = Path::new(arg);
    if p.is_absolute() {
        return p.to_path_buf();
    }
    let Some(base) = pgdata else {
        return p.to_path_buf();
    };
    // wal-push receives a bare name (%f), so prepend pg_wal unless the caller
    // already did; wal-fetch's %p starts with pg_wal and joins directly
    if under_pg_wal && !p.starts_with(PG_WAL) {
        base.join(PG_WAL).join(p)
    } else {
        base.join(p)
    }
}

async fn handle_conn(mut stream: UnixStream, daemon: Arc<Daemon>) {
    while let Ok((msg_type, body)) = read_message(&mut stream).await {
        let result = dispatch(msg_type, body, &daemon).await;
        let errored = result.is_err();
        let resp = result.unwrap_or_else(|e| {
            tracing::error!("op {msg_type:?} failed: {e:#}");
            MessageType::Error
        });
        if let Err(e) = stream.write_u8(resp as u8).await {
            tracing::error!("could not send daemon reply: {e}");
            break;
        }
        // wal-g's ProcessConnection closes on any handler error and after the
        // terminal WalPush/WalFetch; only a successful Check loops for more
        if errored || matches!(msg_type, MessageType::WalPush | MessageType::WalFetch) {
            break;
        }
    }
    stream.shutdown().await.ok();
}

async fn dispatch(
    msg_type: MessageType,
    body: Vec<u8>,
    daemon: &Arc<Daemon>,
) -> Result<MessageType> {
    match msg_type {
        MessageType::Check => Ok(MessageType::Ok),
        MessageType::WalPush => {
            let arg = single_arg(&body)?;
            let path = resolve_pgdata_path(&arg, daemon.pgdata.as_deref(), true);
            let push = daemon.uploader.wal_push(&path);
            if daemon.push_timeout.is_zero() {
                push.await?;
            } else {
                tokio::time::timeout(daemon.push_timeout, push)
                    .await
                    .map_err(|_| anyhow!("wal-push timed out after {:?}", daemon.push_timeout))??;
            }
            Ok(MessageType::Ok)
        }
        MessageType::WalFetch => {
            let args = parse_args(&body)?;
            if args.len() != 2 {
                anyhow::bail!("wal-fetch expects 2 args, got {}", args.len());
            }
            let dst = resolve_pgdata_path(&args[1], daemon.pgdata.as_deref(), false);
            match wal::fetch::handle(
                daemon.uploader.settings(),
                daemon.uploader.storage(),
                &args[0],
                &dst,
                wal::fetch::Prefetch::InProcess,
            )
            .await
            {
                Ok(()) => Ok(MessageType::Ok),
                Err(e) if e.downcast_ref::<wal::fetch::ArchiveNotFound>().is_some() => {
                    Ok(MessageType::ArchiveNonExistence)
                }
                Err(e) => Err(e),
            }
        }
        other => anyhow::bail!("unsupported message type {other:?}"),
    }
}

fn single_arg(body: &[u8]) -> Result<String> {
    // wal-g sends a single arg as the raw bytes (no length prefix), per getMessage()
    String::from_utf8(body.to_vec()).context("non-utf8 arg")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_bare_name_resolves_under_pg_wal() {
        let base = Path::new("/var/lib/pg/data");
        let p = resolve_pgdata_path("000000010000000000000001", Some(base), true);
        assert_eq!(p, base.join("pg_wal/000000010000000000000001"));
    }

    #[test]
    fn push_history_file_resolves_under_pg_wal() {
        let base = Path::new("/var/lib/pg/data");
        let p = resolve_pgdata_path("00000002.history", Some(base), true);
        assert_eq!(p, base.join("pg_wal/00000002.history"));
    }

    #[test]
    fn fetch_relative_dest_resolves_under_pgdata() {
        // restore_command passes %p, already pg_wal-prefixed
        let base = Path::new("/var/lib/pg/data");
        let p = resolve_pgdata_path("pg_wal/RECOVERYXLOG", Some(base), false);
        assert_eq!(p, base.join("pg_wal/RECOVERYXLOG"));
    }

    #[test]
    fn push_relative_already_under_pg_wal_not_doubled() {
        let base = Path::new("/var/lib/pg/data");
        let p = resolve_pgdata_path("pg_wal/000000010000000000000001", Some(base), true);
        assert_eq!(p, base.join("pg_wal/000000010000000000000001"));
    }

    #[test]
    fn absolute_arg_wins_over_pgdata() {
        // walrus's own client sends absolute paths
        let base = Path::new("/var/lib/pg/data");
        let abs = "/mnt/wal/000000010000000000000001";
        assert_eq!(resolve_pgdata_path(abs, Some(base), true), Path::new(abs));
        assert_eq!(resolve_pgdata_path(abs, Some(base), false), Path::new(abs));
    }

    #[test]
    fn no_pgdata_keeps_relative_arg() {
        let p = resolve_pgdata_path("000000010000000000000001", None, true);
        assert_eq!(p, Path::new("000000010000000000000001"));
    }

    fn test_daemon(store: &Path, push_timeout: Duration) -> Arc<Daemon> {
        let settings = Settings {
            storage: crate::config::StorageSettings::Fs {
                path: store.to_string_lossy().into(),
            },
            compression: crate::compression::Method::None,
            ..Default::default()
        };
        let storage: DynStorage = Arc::new(crate::storage::fs::FsStorage::new(store).unwrap());
        Arc::new(Daemon {
            uploader: Arc::new(Uploader::new(Arc::new(settings), storage)),
            pgdata: None,
            push_timeout,
        })
    }

    #[tokio::test]
    async fn dispatch_rejects_unsupported_message_type() {
        let dir = tempfile::tempdir().unwrap();
        let d = test_daemon(&dir.path().join("store"), DEFAULT_PUSH_TIMEOUT);
        // a response-only type is never a valid request
        assert!(dispatch(MessageType::Ok, Vec::new(), &d).await.is_err());
    }

    #[tokio::test]
    async fn wal_fetch_requires_two_args() {
        let dir = tempfile::tempdir().unwrap();
        let d = test_daemon(&dir.path().join("store"), DEFAULT_PUSH_TIMEOUT);
        let body = protocol::encode_args(&["only-one-arg"]).unwrap();
        assert!(dispatch(MessageType::WalFetch, body, &d).await.is_err());
    }

    #[tokio::test]
    async fn wal_fetch_missing_archive_maps_to_non_existence() {
        let dir = tempfile::tempdir().unwrap();
        let d = test_daemon(&dir.path().join("store"), DEFAULT_PUSH_TIMEOUT);
        let dst = dir.path().join("dst-seg");
        let body =
            protocol::encode_args(&["000000010000000000000099", dst.to_str().unwrap()]).unwrap();
        let resp = dispatch(MessageType::WalFetch, body, &d).await.unwrap();
        assert_eq!(resp, MessageType::ArchiveNonExistence);
    }

    /// Log this thread's tracing output to `path`; current_thread tasks log
    /// here too
    fn capture_logs(path: &Path) -> tracing::subscriber::DefaultGuard {
        let file = std::fs::File::create(path).unwrap();
        let sub = tracing_subscriber::fmt()
            .with_writer(file)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_default(sub)
    }

    async fn wait_for_log(path: &Path, needle: &str) {
        while !std::fs::read_to_string(path).unwrap().contains(needle) {
            tokio::task::yield_now().await;
        }
    }

    /// Opening a FIFO for reading blocks until a writer opens it.
    fn fifo_segment(dir: &Path) -> PathBuf {
        use std::os::unix::ffi::OsStrExt;
        let path = dir.join("000000010000000000000001");
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: c is a valid NUL-terminated path
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        path
    }

    /// Unblock the reader by opening the FIFO for writing.
    async fn release_fifo(path: PathBuf) {
        tokio::task::spawn_blocking(move || std::fs::write(path, b"x"))
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn wal_push_times_out_on_stalled_upload() {
        let dir = tempfile::tempdir().unwrap();
        let d = test_daemon(&dir.path().join("store"), Duration::from_millis(1));
        let fifo = fifo_segment(dir.path());
        let body = fifo.to_str().unwrap().as_bytes().to_vec();
        let err = dispatch(MessageType::WalPush, body, &d).await.unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
        release_fifo(fifo).await;
    }

    #[tokio::test]
    async fn conn_ends_when_client_leaves_before_reply() {
        let dir = tempfile::tempdir().unwrap();
        let d = test_daemon(&dir.path().join("store"), DEFAULT_PUSH_TIMEOUT);
        let (server, mut client) = UnixStream::pair().unwrap();
        protocol::write_message(&mut client, MessageType::Check, &[])
            .await
            .unwrap();
        drop(client);
        // A buffered request can still be read after the client closes its socket.
        handle_conn(server, d).await;
    }

    #[tokio::test]
    async fn sigusr1_reloads_logging() {
        let dir = tempfile::tempdir().unwrap();
        let logs = dir.path().join("log");
        let _guard = capture_logs(&logs);
        spawn_sigusr1_listener().unwrap();
        // SAFETY: tokio's SIGUSR1 handler is registered above
        assert_eq!(unsafe { libc::raise(libc::SIGUSR1) }, 0);
        wait_for_log(&logs, "reloaded logging config").await;
    }

    #[tokio::test]
    async fn wal_fetch_write_failure_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        let seg = "000000010000000000000001";
        std::fs::create_dir_all(store.join(crate::pg::WAL_FOLDER)).unwrap();
        std::fs::write(store.join(crate::pg::WAL_FOLDER).join(seg), b"wal").unwrap();
        let d = test_daemon(&store, DEFAULT_PUSH_TIMEOUT);
        // destination parent is a regular file
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, b"").unwrap();
        let dst = blocker.join("out");
        let body = protocol::encode_args(&[seg, dst.to_str().unwrap()]).unwrap();
        dispatch(MessageType::WalFetch, body, &d).await.unwrap_err();
    }

    #[tokio::test]
    async fn wal_push_with_zero_timeout_skips_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        // zero timeout takes the no-deadline branch
        let d = test_daemon(&store, Duration::ZERO);
        let seg = "000000010000000000000001";
        let seg_path = dir.path().join(seg);
        std::fs::write(&seg_path, vec![0u8; 32]).unwrap();
        let resp = dispatch(
            MessageType::WalPush,
            seg_path.to_str().unwrap().as_bytes().to_vec(),
            &d,
        )
        .await
        .unwrap();
        assert_eq!(resp, MessageType::Ok);
        assert!(store.join(crate::pg::WAL_FOLDER).join(seg).exists());
    }
}
