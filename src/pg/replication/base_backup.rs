//! BASE_BACKUP issuer + archive-iteration pump
//!
//! Tagged CopyData ('d'/'p'/'n'/'m') within one CopyOut
//!
//! Design: a tokio task owns the connection and drives the protocol forward,
//! emitting BackupEvents over a tokio mpsc channel. The controller spawns
//! per-archive byte channels so the upload pipeline can wrap a `ChannelReader`
//! as `AsyncReader` for `Storage::put`

use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, Bytes};
use postgres_protocol::message::backend::Message;
use std::pin::Pin;
use std::task::{Context as TaskCtx, Poll};
use tokio::io::{AsyncBufRead, AsyncRead};
use tokio::sync::mpsc;

use crate::pg::backup::parse_pg_lsn;
use crate::pg::replication::conn::{ReplicationConn, error_message, message_kind};

#[derive(Debug, Clone, Default)]
pub struct BaseBackupOpts {
    pub label: String,
    pub fast_checkpoint: bool,
    pub no_verify_checksums: bool,
    pub max_rate_kib: Option<i32>,
    /// Include WAL segments covering `[start_lsn, end_lsn]` inside the
    /// data-dir archive so a standby can reach consistency without fetching WAL
    pub wal: bool,
    /// Skip server-side wait for WAL archiving at backup end
    pub no_wait: bool,
}

/// PG `BASE_BACKUP ... MAX_RATE` accepts kB/s within these bounds
/// (src/include/backup/basebackup.h). Out-of-range is a protocol error, not a
/// clamp, so callers must pre-clamp
const MAX_RATE_LOWER_KIB: i64 = 32;
const MAX_RATE_UPPER_KIB: i64 = 1_048_576;

/// Convert a bytes/sec budget (WALG_DISK_RATE_LIMIT) into a `MAX_RATE` argument
/// in kB/s. None when unset (0)
pub fn max_rate_kib_from_bytes(bytes_per_sec: u64) -> Option<i32> {
    if bytes_per_sec == 0 {
        return None;
    }
    let kib = (bytes_per_sec / 1024) as i64;
    Some(kib.clamp(MAX_RATE_LOWER_KIB, MAX_RATE_UPPER_KIB) as i32)
}

#[derive(Debug, Clone)]
pub struct ArchiveMeta {
    pub name: String,
    pub oid: u32,
    pub path: String,
}

impl ArchiveMeta {
    pub fn is_data_dir(&self) -> bool {
        self.oid == 0
    }
}

#[derive(Debug, Clone)]
pub struct Tablespace {
    pub oid: u32,
    pub location: String,
    pub size: Option<i64>,
}

impl Tablespace {
    /// PostgreSQL reports a NULL OID for the data directory
    pub fn is_default(&self) -> bool {
        self.oid == 0
    }
}

#[derive(Debug, Clone)]
pub struct StartInfo {
    pub start_lsn: u64,
    pub timeline: u32,
    pub tablespaces: Vec<Tablespace>,
}

#[derive(Debug, Clone)]
pub struct EndInfo {
    pub end_lsn: u64,
    pub timeline: u32,
}

pub enum BackupEvent {
    Start(StartInfo),
    Archive {
        meta: ArchiveMeta,
        body: mpsc::Receiver<std::io::Result<Bytes>>,
    },
    Finish(EndInfo),
}

/// Channel-fed AsyncRead. Yields each Bytes as a single read; partial reads
/// just hold remaining tail
pub struct ChannelReader {
    rx: mpsc::Receiver<std::io::Result<Bytes>>,
    leftover: Bytes,
    closed: bool,
}

impl ChannelReader {
    pub fn new(rx: mpsc::Receiver<std::io::Result<Bytes>>) -> Self {
        Self {
            rx,
            leftover: Bytes::new(),
            closed: false,
        }
    }
}

impl AsyncRead for ChannelReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskCtx<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.closed && self.leftover.is_empty() {
            return Poll::Ready(Ok(()));
        }
        // Loop so an empty Bytes payload (eg, an empty CopyData frame) doesn't
        // get mistaken for EOF by the downstream reader. AsyncRead semantics:
        // Ready(Ok) with zero filled bytes = EOF; the caller can never receive
        // an empty buf-write unless the producer is truly done
        while self.leftover.is_empty() {
            match self.rx.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.closed = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(Some(Ok(b))) => self.leftover = b,
            }
        }
        let n = std::cmp::min(self.leftover.len(), buf.remaining());
        let chunk = self.leftover.split_to(n);
        buf.put_slice(&chunk);
        Poll::Ready(Ok(()))
    }
}

/// Feed leftover `Bytes` slice directly, skipping a per-read memcpy
impl AsyncBufRead for ChannelReader {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut TaskCtx<'_>) -> Poll<std::io::Result<&[u8]>> {
        let this = self.get_mut();
        // Same empty-payload guard as poll_read: an empty CopyData frame must
        // not be reported as EOF (empty slice ≡ EOF for AsyncBufRead callers)
        while this.leftover.is_empty() {
            if this.closed {
                return Poll::Ready(Ok(&[]));
            }
            match this.rx.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.closed = true;
                    return Poll::Ready(Ok(&[]));
                }
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(Some(Ok(b))) => this.leftover = b,
            }
        }
        Poll::Ready(Ok(&this.leftover))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        self.get_mut().leftover.advance(amt);
    }
}

/// Drive a BASE_BACKUP session, emitting events on `events`.
/// Returns when the session is fully drained or an error occurs
pub async fn run_base_backup(
    mut conn: ReplicationConn,
    opts: BaseBackupOpts,
    events: mpsc::Sender<Result<BackupEvent>>,
) {
    let res = run_inner(&mut conn, opts, &events).await;
    if let Err(e) = res {
        let _ = events.send(Err(e)).await;
    }
}

async fn run_inner(
    conn: &mut ReplicationConn,
    opts: BaseBackupOpts,
    events: &mpsc::Sender<Result<BackupEvent>>,
) -> Result<()> {
    let cmd = build_base_backup_sql(&opts);
    tracing::debug!(target: "base_backup", "sending {cmd}");
    conn.send_query(&cmd).await?;

    let (start_lsn, timeline) = read_lsn_row(conn).await.context("read start info")?;
    let tablespaces = read_tablespaces(conn).await.context("read tablespaces")?;
    let start = StartInfo {
        start_lsn,
        timeline,
        tablespaces: tablespaces.clone(),
    };
    if events.send(Ok(BackupEvent::Start(start))).await.is_err() {
        return Ok(());
    }

    stream_archives(conn, events, &tablespaces).await?;

    let (end_lsn, end_timeline) = read_lsn_row(conn).await.context("read end info")?;
    expect_command_complete(conn).await?;
    expect_ready_for_query(conn).await?;

    let _ = events
        .send(Ok(BackupEvent::Finish(EndInfo {
            end_lsn,
            timeline: end_timeline,
        })))
        .await;
    Ok(())
}

fn build_base_backup_sql(opts: &BaseBackupOpts) -> String {
    let label = quote_pg_str(&opts.label);
    let mut parts: Vec<String> = vec![format!("LABEL {label}")];
    parts.push(format!(
        "CHECKPOINT '{}'",
        if opts.fast_checkpoint {
            "fast"
        } else {
            "spread"
        }
    ));
    parts.push(format!("WAL {}", opts.wal));
    parts.push("TABLESPACE_MAP true".into());
    parts.push("MANIFEST 'no'".into());
    if opts.no_verify_checksums {
        parts.push("VERIFY_CHECKSUMS false".into());
    }
    if let Some(rate) = opts.max_rate_kib {
        parts.push(format!("MAX_RATE {rate}"));
    }
    if opts.no_wait {
        parts.push("WAIT false".into());
    }
    format!("BASE_BACKUP ({})", parts.join(", "))
}

fn quote_pg_str(s: &str) -> String {
    let escaped = s.replace('\'', "''");
    format!("'{escaped}'")
}

async fn read_lsn_row(conn: &mut ReplicationConn) -> Result<(u64, u32)> {
    let rows = conn.collect_command_rows().await?;
    let cols = rows.first().ok_or_else(|| anyhow!("no LSN row received"))?;
    if cols.len() != 2 {
        bail!("expected 2 cols for LSN row, got {}", cols.len());
    }
    let lsn_text = cols[0]
        .as_deref()
        .ok_or_else(|| anyhow!("null LSN column"))?;
    let tli_text = cols[1]
        .as_deref()
        .ok_or_else(|| anyhow!("null timeline column"))?;
    Ok((
        parse_pg_lsn(lsn_text)?,
        tli_text.parse().context("tli is not an int")?,
    ))
}

async fn read_tablespaces(conn: &mut ReplicationConn) -> Result<Vec<Tablespace>> {
    let rows = conn.collect_command_rows().await?;
    let mut out = Vec::with_capacity(rows.len());
    for cols in rows {
        if cols.len() < 3 {
            bail!("tablespace row needs 3 cols, got {}", cols.len());
        }
        let oid: u32 = match cols[0].as_deref() {
            Some(s) => s.parse().context("tablespace oid")?,
            None => 0,
        };
        let location = cols[1].clone().unwrap_or_default();
        let size: Option<i64> = match cols[2].as_deref() {
            Some(s) => Some(s.parse().context("tablespace size int")?),
            None => None,
        };
        out.push(Tablespace {
            oid,
            location,
            size,
        });
    }
    Ok(out)
}

async fn stream_archives(
    conn: &mut ReplicationConn,
    events: &mpsc::Sender<Result<BackupEvent>>,
    tablespaces: &[Tablespace],
) -> Result<()> {
    // singleton CopyOutResponse opens; tagged CopyData inside until CopyDone
    match conn.recv_message().await? {
        Message::CopyOutResponse(_) => {}
        Message::ErrorResponse(e) => bail!("base backup copy-out open: {}", error_message(&e)),
        m => bail!(
            "base backup copy-out open: unexpected message {:?}",
            message_kind(&m)
        ),
    }

    let mut current_tx: Option<mpsc::Sender<std::io::Result<Bytes>>> = None;
    let mut in_manifest = false;

    loop {
        match conn.recv_message().await? {
            Message::CopyData(d) => {
                let bytes = d.into_bytes();
                if bytes.is_empty() {
                    bail!("base backup copy: empty CopyData payload");
                }
                let tag = bytes[0];
                let body = bytes.slice(1..);
                match tag {
                    b'd' => {
                        if in_manifest {
                            continue;
                        }
                        if let Some(tx) = current_tx.as_ref()
                            && tx.send(Ok(body)).await.is_err()
                        {
                            current_tx = None;
                        }
                    }
                    b'p' => {} // progress counter, ignored
                    b'n' => {
                        if in_manifest {
                            bail!("base backup copy: 'n' tag inside manifest stream");
                        }
                        // dropping prior tx (if any) signals EOF on prior archive reader
                        let (name, path) = parse_archive_header(&body)?;
                        let meta = make_archive(tablespaces, name, path)?;
                        let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(8);
                        current_tx = Some(tx);
                        if events
                            .send(Ok(BackupEvent::Archive { meta, body: rx }))
                            .await
                            .is_err()
                        {
                            // consumer dropped; drain stream until CopyDone
                            current_tx = None;
                        }
                    }
                    b'm' => {
                        // manifest stream - we did not request it; swallow
                        tracing::warn!(
                            target: "base_backup",
                            "manifest stream received unexpectedly; ignoring"
                        );
                        in_manifest = true;
                        let _ = current_tx.take();
                    }
                    other => bail!(
                        "base backup copy: unexpected CopyData tag {:?}",
                        other as char
                    ),
                }
            }
            Message::CopyDone => return Ok(()),
            Message::ErrorResponse(e) => bail!("base backup copy: {}", error_message(&e)),
            m => bail!(
                "base backup copy: unexpected message {:?}",
                message_kind(&m)
            ),
        }
    }
}

pub fn parse_archive_header(body: &[u8]) -> Result<(String, String)> {
    let name_end = body
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| anyhow!("archive header missing NUL after name"))?;
    let rest = &body[name_end + 1..];
    let path_end = rest
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| anyhow!("archive header missing NUL after path"))?;
    let name = std::str::from_utf8(&body[..name_end])
        .context("archive name utf8")?
        .to_string();
    let path = std::str::from_utf8(&rest[..path_end])
        .context("archive path utf8")?
        .to_string();
    Ok((name, path))
}

pub fn make_archive(tablespaces: &[Tablespace], name: String, path: String) -> Result<ArchiveMeta> {
    if name == "base.tar" {
        return Ok(ArchiveMeta { name, oid: 0, path });
    }
    let oid_str = name
        .strip_suffix(".tar")
        .ok_or_else(|| anyhow!("unrecognized archive name: {name}"))?;
    let oid: u32 = oid_str
        .parse()
        .with_context(|| format!("non-numeric OID in archive name: {name}"))?;
    if !tablespaces.iter().any(|t| t.oid == oid) {
        bail!("archive {name} for unknown tablespace OID {oid}");
    }
    Ok(ArchiveMeta { name, oid, path })
}

async fn expect_command_complete(conn: &mut ReplicationConn) -> Result<()> {
    match conn.recv_message().await? {
        Message::CommandComplete(_) => Ok(()),
        Message::ErrorResponse(e) => bail!("expect CommandComplete: {}", error_message(&e)),
        m => bail!("expected CommandComplete, got {}", message_kind(&m)),
    }
}

async fn expect_ready_for_query(conn: &mut ReplicationConn) -> Result<()> {
    match conn.recv_message().await? {
        Message::ReadyForQuery(_) => Ok(()),
        Message::ErrorResponse(e) => bail!("expect ReadyForQuery: {}", error_message(&e)),
        m => bail!("expected ReadyForQuery, got {}", message_kind(&m)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncBufReadExt as _BufReadExt;
    use tokio::io::AsyncReadExt as _ReadExt;

    /// Empty archive chunks must not signal EOF
    #[tokio::test]
    async fn channel_reader_skips_empty_payloads() {
        let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(16);
        let mut reader = ChannelReader::new(rx);

        // pump: real, empty, real, real, close
        tokio::spawn(async move {
            tx.send(Ok(Bytes::from_static(b"hello "))).await.unwrap();
            tx.send(Ok(Bytes::new())).await.unwrap();
            tx.send(Ok(Bytes::from_static(b"world"))).await.unwrap();
            tx.send(Ok(Bytes::from_static(b"!"))).await.unwrap();
            // drop tx -> EOF
        });

        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();
        assert_eq!(&out, b"hello world!");
    }

    /// Same empty-payload guard, but on the AsyncBufRead path the codec uses.
    /// Drives partial `consume` so leftover tail survives across fill_buf.
    #[tokio::test]
    async fn channel_reader_bufread_skips_empty_payloads() {
        let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(16);
        let mut reader = ChannelReader::new(rx);

        tokio::spawn(async move {
            tx.send(Ok(Bytes::from_static(b"hello "))).await.unwrap();
            tx.send(Ok(Bytes::new())).await.unwrap();
            tx.send(Ok(Bytes::from_static(b"world"))).await.unwrap();
            tx.send(Ok(Bytes::from_static(b"!"))).await.unwrap();
        });

        let mut out = Vec::new();
        loop {
            let chunk = reader.fill_buf().await.unwrap();
            if chunk.is_empty() {
                break;
            }
            // consume one byte at a time to exercise the leftover tail
            out.push(chunk[0]);
            reader.consume(1);
        }
        assert_eq!(&out, b"hello world!");
    }

    #[tokio::test]
    async fn channel_reader_eof_error_and_full_buffer() {
        let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(4);
        let mut reader = ChannelReader::new(rx);
        tx.send(Ok(Bytes::from_static(b"x"))).await.unwrap();
        // no room in the caller's buffer: ready without consuming
        let mut cx = TaskCtx::from_waker(std::task::Waker::noop());
        let mut empty = tokio::io::ReadBuf::new(&mut []);
        let polled = Pin::new(&mut reader).poll_read(&mut cx, &mut empty);
        assert!(matches!(polled, Poll::Ready(Ok(()))));
        tx.send(Err(std::io::Error::other("read broke")))
            .await
            .unwrap();
        drop(tx);
        let mut out = Vec::new();
        let err = reader.read_to_end(&mut out).await.unwrap_err();
        assert_eq!(err.to_string(), "read broke");
        assert_eq!(out, b"x");
        assert_eq!(reader.read(&mut [0; 4]).await.unwrap(), 0, "EOF");
        assert_eq!(reader.read(&mut [0; 4]).await.unwrap(), 0, "EOF stays EOF");

        let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(4);
        let mut reader = ChannelReader::new(rx);
        tx.send(Err(std::io::Error::other("fill broke")))
            .await
            .unwrap();
        drop(tx);
        let err = reader.fill_buf().await.unwrap_err();
        assert_eq!(err.to_string(), "fill broke");
        assert!(reader.fill_buf().await.unwrap().is_empty(), "EOF");
        assert!(reader.fill_buf().await.unwrap().is_empty(), "EOF stays EOF");
    }

    #[test]
    fn parses_archive_header_data_dir() {
        // base.tar\0\0
        let body = b"base.tar\0\0";
        let (n, p) = parse_archive_header(body).unwrap();
        assert_eq!(n, "base.tar");
        assert_eq!(p, "");
    }

    #[test]
    fn parses_archive_header_with_path() {
        let mut body = Vec::new();
        body.extend_from_slice(b"16384.tar");
        body.push(0);
        body.extend_from_slice(b"/var/lib/pg/ts1");
        body.push(0);
        let (n, p) = parse_archive_header(&body).unwrap();
        assert_eq!(n, "16384.tar");
        assert_eq!(p, "/var/lib/pg/ts1");
    }

    #[test]
    fn rejects_archive_header_missing_path_nul() {
        let mut body = Vec::new();
        body.extend_from_slice(b"base.tar");
        body.push(0);
        body.extend_from_slice(b"/path-no-nul");
        assert!(parse_archive_header(&body).is_err());
    }

    #[test]
    fn rejects_archive_header_missing_name_nul() {
        assert!(parse_archive_header(b"base").is_err());
    }

    #[test]
    fn make_archive_data_dir() {
        let a = make_archive(&[], "base.tar".into(), String::new()).unwrap();
        assert_eq!(a.name, "base.tar");
        assert_eq!(a.oid, 0);
        assert!(a.is_data_dir());
    }

    #[test]
    fn make_archive_known_tablespace() {
        let ts = vec![Tablespace {
            oid: 16384,
            location: "/loc".into(),
            size: None,
        }];
        let a = make_archive(&ts, "16384.tar".into(), "/path".into()).unwrap();
        assert_eq!(a.oid, 16384);
        assert!(!a.is_data_dir());
    }

    #[test]
    fn make_archive_rejects_unknown_oid() {
        let ts: Vec<Tablespace> = vec![];
        assert!(make_archive(&ts, "99999.tar".into(), String::new()).is_err());
    }

    #[test]
    fn make_archive_rejects_bad_name() {
        assert!(make_archive(&[], "manifest.json".into(), String::new()).is_err());
        assert!(make_archive(&[], "xyz.tar".into(), String::new()).is_err());
    }

    #[test]
    fn build_base_backup_command() {
        let opts = BaseBackupOpts {
            label: "walrus".into(),
            fast_checkpoint: true,
            no_verify_checksums: false,
            max_rate_kib: None,
            wal: false,
            no_wait: false,
        };
        let s = build_base_backup_sql(&opts);
        assert!(s.starts_with("BASE_BACKUP ("));
        assert!(s.contains("LABEL 'walrus'"));
        assert!(s.contains("CHECKPOINT 'fast'"));
        assert!(s.contains("WAL false"));
        assert!(s.contains("MANIFEST 'no'"));
        assert!(!s.contains("VERIFY_CHECKSUMS"));
        assert!(!s.contains("WAIT"));
        let s = build_base_backup_sql(&BaseBackupOpts {
            no_wait: true,
            ..opts
        });
        assert!(s.contains("WAIT false"));
    }

    /// `WAL true` flips the option from default-false to inlining
    /// WAL segments in the data-dir tar
    #[test]
    fn build_base_backup_command_with_wal() {
        let opts = BaseBackupOpts {
            label: "walrus".into(),
            fast_checkpoint: true,
            no_verify_checksums: false,
            max_rate_kib: None,
            wal: true,
            no_wait: false,
        };
        let s = build_base_backup_sql(&opts);
        assert!(s.contains("WAL true"));
        assert!(!s.contains("WAL false"));
    }

    #[test]
    fn build_base_backup_command_optional_clauses() {
        let s = build_base_backup_sql(&BaseBackupOpts {
            no_verify_checksums: true,
            max_rate_kib: Some(64),
            ..Default::default()
        });
        assert!(s.contains("CHECKPOINT 'spread'"), "{s}");
        assert!(s.contains("VERIFY_CHECKSUMS false"), "{s}");
        assert!(s.contains("MAX_RATE 64"), "{s}");
    }

    #[test]
    fn quotes_label_with_apostrophe() {
        assert_eq!(quote_pg_str("it's"), "'it''s'");
    }

    #[test]
    fn max_rate_kib_conversion() {
        // unset → no MAX_RATE
        assert_eq!(max_rate_kib_from_bytes(0), None);
        // 8 MiB/s → 8192 kB/s (wal-g divides bytes by 1024)
        assert_eq!(max_rate_kib_from_bytes(8 * 1024 * 1024), Some(8192));
        // below PG's 32 kB/s floor clamps up rather than degrading to unlimited
        assert_eq!(max_rate_kib_from_bytes(1), Some(32));
        assert_eq!(max_rate_kib_from_bytes(31 * 1024), Some(32));
        assert_eq!(max_rate_kib_from_bytes(32 * 1024), Some(32));
        // above PG's 1 GiB/s ceiling clamps down (effectively unlimited anyway)
        assert_eq!(
            max_rate_kib_from_bytes(2 * 1024 * 1024 * 1024),
            Some(1_048_576)
        );
    }

    use bytes::BytesMut;
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

    use crate::pg::replication::conn::ReplicationConn;
    use crate::pg::replication::test_peer::{
        command_complete, copy_data, copy_done, copy_out_response, data_row, error, ready,
        row_description,
    };

    fn lsn_row(buf: &mut BytesMut, cols: &[Option<&[u8]>]) {
        row_description(buf, &["recptr", "tli"]);
        data_row(buf, cols);
        command_complete(buf, "BASE_BACKUP");
    }

    /// Start LSN row then tablespace result set of `tablespaces`
    fn start_rows(buf: &mut BytesMut, tablespaces: &[&[Option<&[u8]>]]) {
        lsn_row(buf, &[Some(b"0/3000000"), Some(b"1")]);
        row_description(buf, &["spcoid", "spclocation", "size"]);
        for t in tablespaces {
            data_row(buf, t);
        }
        command_complete(buf, "BASE_BACKUP");
    }

    fn fake_archive_header(name: &str, path: &str) -> Vec<u8> {
        let mut v = Vec::new();
        v.push(b'n');
        v.extend_from_slice(name.as_bytes());
        v.push(0);
        v.extend_from_slice(path.as_bytes());
        v.push(0);
        v
    }

    /// Drives a scripted BASE_BACKUP response and verifies our pump emits
    /// the expected archives + finish info
    #[tokio::test]
    async fn pump_streams_data_dir() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = BytesMut::new();

            start_rows(&mut buf, &[]);
            copy_out_response(&mut buf);

            let header = fake_archive_header("base.tar", "");
            copy_data(&mut buf, &header);

            let mut chunk1 = vec![b'd'];
            chunk1.extend_from_slice(b"hello-tar-bytes-1");
            copy_data(&mut buf, &chunk1);

            let mut chunk2 = vec![b'd'];
            chunk2.extend_from_slice(b"and-more-2");
            copy_data(&mut buf, &chunk2);

            copy_done(&mut buf);

            lsn_row(&mut buf, &[Some(b"0/3001000"), Some(b"1")]);
            command_complete(&mut buf, "BASE_BACKUP");
            ready(&mut buf);

            sock.write_all(&buf).await.unwrap();

            let _ = tokio::time::timeout(Duration::from_millis(500), async {
                let mut tmp = [0u8; 4096];
                let _ = sock.read(&mut tmp).await;
            })
            .await;
        });

        let client = TcpStream::connect(addr).await.unwrap();
        let conn = ReplicationConn::from_test_socket(client);

        let (tx, mut rx) = mpsc::channel::<anyhow::Result<BackupEvent>>(2);
        let opts = BaseBackupOpts {
            label: "test".into(),
            fast_checkpoint: true,
            no_verify_checksums: false,
            max_rate_kib: None,
            wal: false,
            no_wait: false,
        };
        let pump = tokio::spawn(run_base_backup(conn, opts, tx));

        let mut start_seen = false;
        let mut archives: Vec<(String, Vec<u8>)> = Vec::new();
        let mut finish_lsn: Option<u64> = None;
        while let Some(evt) = rx.recv().await {
            match evt.unwrap() {
                BackupEvent::Start(info) => {
                    assert_eq!(info.start_lsn, 0x0300_0000);
                    assert_eq!(info.timeline, 1);
                    assert!(info.tablespaces.is_empty());
                    start_seen = true;
                }
                BackupEvent::Archive { meta, mut body } => {
                    let mut data = Vec::new();
                    while let Some(chunk) = body.recv().await {
                        data.extend_from_slice(&chunk.unwrap());
                    }
                    archives.push((meta.name, data));
                }
                BackupEvent::Finish(info) => {
                    finish_lsn = Some(info.end_lsn);
                }
            }
        }
        pump.await.unwrap();

        assert!(start_seen, "missing Start event");
        assert_eq!(archives.len(), 1);
        assert_eq!(archives[0].0, "base.tar");
        assert_eq!(archives[0].1, b"hello-tar-bytes-1and-more-2");
        assert_eq!(finish_lsn, Some(0x0300_1000));
    }

    /// Run BASE_BACKUP against a backend replying with `script`, draining each
    /// archive into (name, bytes). First error event ends the run
    async fn run_script(script: &[u8]) -> Result<Vec<(String, Vec<u8>)>> {
        let (client, mut server) = tokio::io::duplex(1 << 20);
        server.write_all(script).await.unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        let conn = ReplicationConn::from_test_socket(client);
        let pump = run_base_backup(conn, BaseBackupOpts::default(), tx);
        let collect = async {
            let mut archives = Vec::new();
            while let Some(evt) = rx.recv().await {
                if let BackupEvent::Archive { meta, mut body } = evt? {
                    let mut data = Vec::new();
                    while let Some(chunk) = body.recv().await {
                        data.extend_from_slice(&chunk.unwrap());
                    }
                    archives.push((meta.name, data));
                }
            }
            Ok(archives)
        };
        let ((), res) = tokio::join!(pump, collect);
        res
    }

    fn tagged(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut v = vec![tag];
        v.extend_from_slice(body);
        v
    }

    /// End LSN row, CommandComplete, ReadyForQuery
    fn finish(buf: &mut BytesMut) {
        lsn_row(buf, &[Some(b"0/3001000"), Some(b"1")]);
        command_complete(buf, "BASE_BACKUP");
        ready(buf);
    }

    #[tokio::test]
    async fn unrequested_manifest_is_swallowed() {
        crate::pg::replication::test_peer::trace_all();
        let mut buf = BytesMut::new();
        start_rows(&mut buf, &[&[Some(b"16384"), Some(b"/ts"), None]]);
        copy_out_response(&mut buf);
        copy_data(&mut buf, &fake_archive_header("16384.tar", "/ts"));
        copy_data(&mut buf, &tagged(b'd', b"tar"));
        copy_data(&mut buf, &tagged(b'm', b""));
        copy_data(&mut buf, &tagged(b'd', b"{manifest}"));
        copy_done(&mut buf);
        finish(&mut buf);
        let archives = run_script(&buf).await.unwrap();
        assert_eq!(archives, [("16384.tar".to_string(), b"tar".to_vec())]);
    }

    #[tokio::test]
    async fn malformed_sessions_surface_errors() {
        let ts_row = |cols: &[Option<&[u8]>]| {
            let mut buf = BytesMut::new();
            lsn_row(&mut buf, &[Some(b"0/1"), Some(b"1")]);
            row_description(&mut buf, &["spcoid", "spclocation", "size"]);
            data_row(&mut buf, cols);
            command_complete(&mut buf, "BASE_BACKUP");
            buf
        };
        let lsn = |cols: &[Option<&[u8]>]| {
            let mut buf = BytesMut::new();
            lsn_row(&mut buf, cols);
            buf
        };
        let in_copy = |frames: &[&[u8]]| {
            let mut buf = BytesMut::new();
            start_rows(&mut buf, &[]);
            copy_out_response(&mut buf);
            for f in frames {
                buf.extend_from_slice(f);
            }
            buf
        };
        let after_copy = |tail: &[u8]| {
            let mut buf = in_copy(&[]);
            copy_done(&mut buf);
            lsn_row(&mut buf, &[Some(b"0/2"), Some(b"1")]);
            buf.extend_from_slice(tail);
            buf
        };
        let msg = |f: fn(&mut BytesMut)| {
            let mut buf = BytesMut::new();
            f(&mut buf);
            buf
        };
        let err = msg(|b| error(b, &[(b'S', "ERROR"), (b'C', "XX000"), (b'M', "boom")]));
        let frame = |payload: &[u8]| {
            let mut buf = BytesMut::new();
            copy_data(&mut buf, payload);
            buf
        };
        let header = frame(&fake_archive_header("base.tar", ""));
        let rfq = msg(ready);
        let cases: [(BytesMut, &str); 16] = [
            (
                lsn(&[Some(b"0/1"), Some(b"1"), None]),
                "expected 2 cols for LSN row, got 3",
            ),
            (lsn(&[None, Some(b"1")]), "null LSN column"),
            (lsn(&[Some(b"0/1"), None]), "null timeline column"),
            (ts_row(&[None, None]), "tablespace row needs 3 cols, got 2"),
            (ts_row(&[None, None, Some(b"x")]), "tablespace size int"),
            (
                msg(|b| {
                    start_rows(b, &[]);
                    error(b, &[(b'M', "no backup")]);
                }),
                "copy-out open:  : no backup",
            ),
            (
                msg(|b| {
                    start_rows(b, &[]);
                    ready(b);
                }),
                "copy-out open: unexpected message \"ReadyForQuery\"",
            ),
            (in_copy(&[&frame(b"")]), "empty CopyData payload"),
            (
                in_copy(&[&frame(b"m"), &header]),
                "'n' tag inside manifest stream",
            ),
            (in_copy(&[&frame(b"x")]), "unexpected CopyData tag 'x'"),
            (in_copy(&[&err]), "base backup copy: ERROR XX000: boom"),
            (
                in_copy(&[&rfq]),
                "base backup copy: unexpected message \"ReadyForQuery\"",
            ),
            (
                after_copy(&err),
                "expect CommandComplete: ERROR XX000: boom",
            ),
            (
                after_copy(&rfq),
                "expected CommandComplete, got ReadyForQuery",
            ),
            (
                after_copy(&[&msg(|b| command_complete(b, "BASE_BACKUP"))[..], &err].concat()),
                "expect ReadyForQuery: ERROR XX000: boom",
            ),
            (
                after_copy(&msg(|b| {
                    command_complete(b, "BASE_BACKUP");
                    command_complete(b, "BASE_BACKUP");
                })),
                "expected ReadyForQuery, got CommandComplete",
            ),
        ];
        for (script, needle) in cases {
            let err = run_script(&script).await.unwrap_err();
            assert!(format!("{err:#}").contains(needle), "{needle}: {err:#}");
        }
    }

    /// Stop when the event receiver closes. Discard archive data if its
    /// reader closes.
    #[tokio::test(flavor = "current_thread")]
    async fn dropped_consumers_drain_quietly() {
        let mut buf = BytesMut::new();
        start_rows(&mut buf, &[]);
        copy_out_response(&mut buf);
        copy_data(&mut buf, &fake_archive_header("base.tar", ""));
        // Send enough chunks to fill the archive channel.
        for _ in 0..9 {
            copy_data(&mut buf, &tagged(b'd', b"chunk"));
        }
        copy_data(&mut buf, &fake_archive_header("base.tar", ""));
        copy_done(&mut buf);
        finish(&mut buf);

        let script = buf.freeze();
        let start = |cap: usize| {
            let script = script.clone();
            async move {
                let (client, mut server) = tokio::io::duplex(1 << 20);
                server.write_all(&script).await.unwrap();
                let (tx, rx) = mpsc::channel(cap);
                let conn = ReplicationConn::from_test_socket(client);
                (
                    run_base_backup(conn, BaseBackupOpts::default(), tx),
                    rx,
                    server,
                )
            }
        };

        let (pump, rx, _server) = start(1).await;
        drop(rx);
        pump.await;

        // Close the event receiver after Start while sending Archive.
        let (pump, mut rx, _server) = start(1).await;
        let consumer = async {
            assert!(matches!(rx.recv().await, Some(Ok(BackupEvent::Start(_)))));
            drop(rx);
        };
        tokio::join!(pump, consumer);

        let (pump, mut rx, _server) = start(4).await;
        let consumer = async {
            let mut finished = false;
            while let Some(evt) = rx.recv().await {
                // dropping each archive body unread
                finished |= matches!(evt, Ok(BackupEvent::Finish(_)));
            }
            finished
        };
        let ((), finished) = tokio::join!(pump, consumer);
        assert!(finished, "pump runs to Finish without archive readers");
    }
}
