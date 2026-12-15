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
        if n == 0 {
            // buf had no room; do not signal EOF, just yield with no progress
            // and wake when the caller calls again
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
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
    tracing::debug!(target = "base_backup", "issuing: {cmd}");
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
                            target = "base_backup",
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

    use bytes::{BufMut, BytesMut};
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

    use crate::pg::replication::conn::ReplicationConn;

    fn write_msg(buf: &mut BytesMut, tag: u8, body: &[u8]) {
        buf.put_u8(tag);
        buf.put_i32(4 + body.len() as i32);
        buf.put_slice(body);
    }

    fn write_cstr(buf: &mut BytesMut, s: &str) {
        buf.put_slice(s.as_bytes());
        buf.put_u8(0);
    }

    fn fake_row_description(buf: &mut BytesMut, fields: &[&str]) {
        let mut body = BytesMut::new();
        body.put_i16(fields.len() as i16);
        for f in fields {
            write_cstr(&mut body, f);
            body.put_i32(0);
            body.put_i16(0);
            body.put_i32(25);
            body.put_i16(-1);
            body.put_i32(-1);
            body.put_i16(0);
        }
        write_msg(buf, b'T', &body);
    }

    fn fake_data_row(buf: &mut BytesMut, cols: &[&[u8]]) {
        let mut body = BytesMut::new();
        body.put_i16(cols.len() as i16);
        for c in cols {
            body.put_i32(c.len() as i32);
            body.put_slice(c);
        }
        write_msg(buf, b'D', &body);
    }

    fn fake_command_complete(buf: &mut BytesMut, tag: &str) {
        let mut body = BytesMut::new();
        write_cstr(&mut body, tag);
        write_msg(buf, b'C', &body);
    }

    fn fake_ready_for_query(buf: &mut BytesMut) {
        write_msg(buf, b'Z', b"I");
    }

    fn fake_copy_out_response(buf: &mut BytesMut, ncols: u16) {
        let mut body = BytesMut::new();
        body.put_u8(0);
        body.put_i16(ncols as i16);
        for _ in 0..ncols {
            body.put_i16(0);
        }
        write_msg(buf, b'H', &body);
    }

    fn fake_copy_done(buf: &mut BytesMut) {
        write_msg(buf, b'c', &[]);
    }

    fn fake_copy_data(buf: &mut BytesMut, payload: &[u8]) {
        write_msg(buf, b'd', payload);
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

            fake_row_description(&mut buf, &["recptr", "tli"]);
            fake_data_row(&mut buf, &[b"0/3000000", b"1"]);
            fake_command_complete(&mut buf, "BASE_BACKUP");

            fake_row_description(&mut buf, &["spcoid", "spclocation", "size"]);
            fake_command_complete(&mut buf, "BASE_BACKUP");

            fake_copy_out_response(&mut buf, 0);

            let header = fake_archive_header("base.tar", "");
            fake_copy_data(&mut buf, &header);

            let mut chunk1 = vec![b'd'];
            chunk1.extend_from_slice(b"hello-tar-bytes-1");
            fake_copy_data(&mut buf, &chunk1);

            let mut chunk2 = vec![b'd'];
            chunk2.extend_from_slice(b"and-more-2");
            fake_copy_data(&mut buf, &chunk2);

            fake_copy_done(&mut buf);

            fake_row_description(&mut buf, &["recptr", "tli"]);
            fake_data_row(&mut buf, &[b"0/3001000", b"1"]);
            fake_command_complete(&mut buf, "BASE_BACKUP");

            fake_command_complete(&mut buf, "BASE_BACKUP");
            fake_ready_for_query(&mut buf);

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
}
