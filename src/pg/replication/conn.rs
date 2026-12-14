//! Replication-mode pg connection: startup, auth, framed message I/O
//!
//! Auth supports trust, cleartext password, and SCRAM-SHA-256. MD5 password
//! is rejected (deprecated; modern PG defaults to SCRAM)
//!
//! Transport: TCP by default; if PGHOST begins with `/` it's interpreted as a
//! libpq-style Unix socket directory & we connect to `<host>/.s.PGSQL.<port>`.
//! TLS negotiation is skipped on Unix sockets to mirror libpq

use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, BytesMut};
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UnixStream};

use crate::config::Vars;

use super::tls::{SocketStream, SslMode, TlsParams, maybe_upgrade};

#[derive(Debug, Clone)]
pub struct PgConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Option<String>,
    pub database: String,
    pub application_name: String,
    pub sslmode: SslMode,
    pub tls: TlsParams,
    /// Expected server cert SAN name if different from server address
    pub tls_server_name: Option<String>,
}

impl PgConfig {
    pub fn resolve(vars: &Vars) -> Result<Self> {
        let host = vars.get("PGHOST").unwrap_or_else(|| "localhost".into());
        let port: u16 = vars
            .get("PGPORT")
            .unwrap_or_else(|| "5432".into())
            .parse()
            .context("PGPORT")?;
        let user = vars
            .get("PGUSER")
            .or_else(|| vars.get("USER"))
            .ok_or_else(|| anyhow!("PGUSER not set"))?;
        let password = vars.get("PGPASSWORD");
        let database = vars.get("PGDATABASE").unwrap_or_else(|| user.clone());
        let sslmode = match vars.get("PGSSLMODE") {
            None => SslMode::Prefer,
            Some(s) => SslMode::parse(&s)?,
        };
        let tls = TlsParams::resolve(vars);
        Ok(Self {
            host,
            port,
            user,
            password,
            database,
            application_name: "walrus".into(),
            sslmode,
            tls,
            tls_server_name: None,
        })
    }

    /// Name TLS verification and SNI use: `tls_server_name`, else `host`
    pub fn tls_name(&self) -> &str {
        self.tls_server_name.as_deref().unwrap_or(&self.host)
    }
}

/// `IDENTIFY_SYSTEM` result
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SystemIdentity {
    pub system_id: u64,
    pub timeline: u32,
    pub xlogpos: u64,
}

impl SystemIdentity {
    /// Parse the `systemid`, `timeline`, `xlogpos` columns of the result row
    pub fn from_row(cols: &[Option<String>]) -> Result<Self> {
        let col = |i: usize, name: &str| {
            cols.get(i)
                .and_then(|c| c.as_deref())
                .ok_or_else(|| anyhow!("IDENTIFY_SYSTEM missing {name}"))
        };
        Ok(Self {
            system_id: col(0, "systemid")?.parse().context("parse systemid")?,
            timeline: col(1, "timeline")?.parse().context("parse timeline")?,
            xlogpos: crate::pg::backup::parse_pg_lsn(col(2, "xlogpos")?)?,
        })
    }
}

pub struct ReplicationConn {
    socket: Box<dyn SocketStream>,
    rx: BytesMut,
    tx: BytesMut,
    pub server_params: Vec<(String, String)>,
    pub tls: bool,
    /// Queries sent whose `ReadyForQuery` is unread, nonzero after caller
    /// drops a query future or bails on `ErrorResponse`
    unread_queries: u32,
}

impl ReplicationConn {
    #[cfg(test)]
    pub(crate) fn from_test_socket(socket: TcpStream) -> Self {
        Self {
            socket: Box::new(socket),
            rx: BytesMut::with_capacity(64 * 1024),
            tx: BytesMut::with_capacity(8 * 1024),
            server_params: vec![("server_version".into(), "16.3".into())],
            tls: false,
            unread_queries: 0,
        }
    }

    /// Replication-mode connection (`replication=true`); the streaming path
    pub async fn connect(cfg: &PgConfig) -> Result<Self> {
        Self::connect_with(cfg, true).await
    }

    /// Connect with or without the `replication` startup parameter. Filesystem
    /// backups use a normal SQL session for `pg_backup_start` and `pg_backup_stop`
    pub async fn connect_with(cfg: &PgConfig, replication: bool) -> Result<Self> {
        let (socket, tls): (Box<dyn SocketStream>, bool) = if cfg.host.starts_with('/') {
            let path = format!("{}/.s.PGSQL.{}", cfg.host.trim_end_matches('/'), cfg.port);
            let sock = UnixStream::connect(&path)
                .await
                .with_context(|| format!("connect to unix:{path}"))?;
            tracing::debug!(path = %path, "replication socket via unix domain");
            (Box::new(sock), false)
        } else {
            let addr = format!("{}:{}", cfg.host, cfg.port);
            let raw = TcpStream::connect(&addr)
                .await
                .with_context(|| format!("connect to {addr}"))?;
            let (sock, used_tls) = maybe_upgrade(raw, cfg.tls_name(), cfg.sslmode, &cfg.tls)
                .await
                .with_context(|| format!("tls negotiation against {addr}"))?;
            if used_tls {
                tracing::debug!(host = %cfg.host, "tls established for replication socket");
            } else if cfg.sslmode != SslMode::Disable {
                tracing::debug!(host = %cfg.host, "replication socket continued unencrypted");
            }
            (sock, used_tls)
        };
        let mut conn = ReplicationConn {
            socket,
            rx: BytesMut::with_capacity(64 * 1024),
            tx: BytesMut::with_capacity(8 * 1024),
            server_params: Vec::new(),
            tls,
            unread_queries: 0,
        };

        let params: [(&str, &str); _] = [
            ("user", cfg.user.as_str()),
            ("database", cfg.database.as_str()),
            ("application_name", cfg.application_name.as_str()),
            ("client_encoding", "UTF8"),
            ("replication", "true"),
        ];
        let params = if replication {
            &params[..]
        } else {
            &params[..4]
        };
        frontend::startup_message(params.iter().copied(), &mut conn.tx)?;
        conn.flush().await?;

        conn.do_auth(cfg).await?;
        conn.await_ready_for_query().await?;

        let ver = conn
            .server_param("server_version")
            .ok_or_else(|| anyhow!("server did not send server_version"))?;
        let version = parse_server_version(ver)
            .ok_or_else(|| anyhow!("cannot parse server_version: {ver}"))?;
        if version < 150000 {
            bail!("PostgreSQL 15 or newer is required (server reports {ver})");
        }
        Ok(conn)
    }

    pub fn server_param(&self, name: &str) -> Option<&str> {
        self.server_params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| &v[..])
    }

    /// Finishes sending and skips replies of earlier queries so they aren't
    /// read as this query's, making query helpers cancel safe outside copy mode
    pub async fn send_query(&mut self, q: &str) -> Result<()> {
        self.flush().await?;
        while self.unread_queries > 0 {
            match self.recv_message().await? {
                Message::CopyOutResponse(_)
                | Message::CopyInResponse(_)
                | Message::CopyData(_)
                | Message::CopyDone => bail!("query abandoned in copy mode, reconnect"),
                _ => {}
            }
        }
        let base = self.tx.len();
        if let Err(e) = frontend::query(q, &mut self.tx) {
            // drop partial frame
            self.tx.truncate(base);
            return Err(e.into());
        }
        self.unread_queries += 1;
        self.flush().await
    }

    /// Send a CopyData payload (used to deliver standby status updates
    /// during a START_REPLICATION session)
    pub async fn send_copy_data(&mut self, payload: &[u8]) -> Result<()> {
        let msg = frontend::CopyData::new(payload)
            .map_err(|e| anyhow::anyhow!("copy-data frame: {e}"))?;
        msg.write(&mut self.tx);
        self.flush().await
    }

    /// Run a simple query, collecting every `DataRow` as text columns.
    /// NULL columns map to `None`
    pub async fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        self.send_query(sql).await?;
        let mut rows = Vec::new();
        loop {
            match self.recv_message().await? {
                Message::DataRow(row) => rows.push(data_row_text(&row)?),
                Message::ReadyForQuery(_) => break,
                Message::ErrorResponse(e) => bail!("query `{sql}`: {}", error_message(&e)),
                _ => {}
            }
        }
        Ok(rows)
    }

    /// `IDENTIFY_SYSTEM`, needs a replication connection
    pub async fn identify_system(&mut self) -> Result<SystemIdentity> {
        let rows = self.query_rows("IDENTIFY_SYSTEM").await?;
        SystemIdentity::from_row(
            rows.first()
                .ok_or_else(|| anyhow!("IDENTIFY_SYSTEM returned no rows"))?,
        )
    }

    /// Collect the current result set's `DataRow`s as text columns, consuming
    /// up to and including the terminating `CommandComplete`. Unlike
    /// [`query_rows`](Self::query_rows) it neither sends a query nor waits for
    /// `ReadyForQuery`, so it suits replication commands like `BASE_BACKUP`
    /// that emit several result sets interleaved with CopyOut streams. NULL
    /// columns map to `None`
    pub async fn collect_command_rows(&mut self) -> Result<Vec<Vec<Option<String>>>> {
        let mut rows = Vec::new();
        loop {
            match self.recv_message().await? {
                Message::RowDescription(_) => {}
                Message::DataRow(row) => rows.push(data_row_text(&row)?),
                Message::CommandComplete(_) => break,
                Message::ErrorResponse(e) => bail!("result set: {}", error_message(&e)),
                m => bail!("result set: unexpected message {:?}", message_kind(&m)),
            }
        }
        Ok(rows)
    }

    /// `CREATE_REPLICATION_SLOT <name> PHYSICAL`. A pre-existing slot
    /// (`duplicate_object`, 42710) is treated as success so a restart after a
    /// crash between the existence check and creation is idempotent
    pub async fn create_physical_replication_slot(&mut self, name: &str) -> Result<()> {
        let ident = postgres_protocol::escape::escape_identifier(name);
        self.send_query(&format!("CREATE_REPLICATION_SLOT {ident} PHYSICAL"))
            .await?;
        loop {
            match self.recv_message().await? {
                Message::ReadyForQuery(_) => return Ok(()),
                Message::ErrorResponse(e) => {
                    if error_code(&e) == "42710" {
                        // already exists; drain the trailing ReadyForQuery
                        self.await_ready_for_query().await?;
                        return Ok(());
                    }
                    bail!("CREATE_REPLICATION_SLOT {name}: {}", error_message(&e));
                }
                _ => {}
            }
        }
    }

    /// `TIMELINE_HISTORY <tli>` -> (history filename, file contents). Returns
    /// `Ok(None)` when the server has no history file for the timeline
    /// (`undefined_file`, 58P01), mirroring wal-g's `getStartTimeline` guard
    pub async fn timeline_history(&mut self, timeline: u32) -> Result<Option<(String, Vec<u8>)>> {
        self.send_query(&format!("TIMELINE_HISTORY {timeline}"))
            .await?;
        let mut out = None;
        loop {
            match self.recv_message().await? {
                Message::DataRow(row) => {
                    let cols = data_row_bytes(&row)?;
                    let name = cols
                        .first()
                        .and_then(|c| c.as_ref())
                        .map(|b| String::from_utf8_lossy(b).into_owned())
                        .unwrap_or_else(|| format!("{timeline:08X}.history"));
                    let content = cols.get(1).and_then(|c| c.clone()).unwrap_or_default();
                    out = Some((name, content));
                }
                Message::ReadyForQuery(_) => break,
                Message::ErrorResponse(e) => {
                    if error_code(&e) == "58P01" {
                        self.await_ready_for_query().await?;
                        return Ok(None);
                    }
                    bail!("TIMELINE_HISTORY {timeline}: {}", error_message(&e));
                }
                _ => {}
            }
        }
        Ok(out)
    }

    /// Send a client `CopyDone` ('c') and drain the server's
    /// `CommandComplete`/`ReadyForQuery` so the connection returns to simple-
    /// query mode (used after a server `CopyDone` ends a replication stream)
    pub async fn end_copy(&mut self) -> Result<()> {
        frontend::copy_done(&mut self.tx);
        self.flush().await?;
        loop {
            match self.recv_message().await? {
                Message::ReadyForQuery(_) => return Ok(()),
                Message::ErrorResponse(e) => bail!("end copy: {}", error_message(&e)),
                _ => {}
            }
        }
    }

    pub async fn recv_message(&mut self) -> Result<Message> {
        loop {
            if let Some(msg) = Message::parse(&mut self.rx)? {
                if let Message::ParameterStatus(ps) = &msg {
                    let n = ps.name()?.to_string();
                    let v = ps.value()?.to_string();
                    if let Some(slot) = self.server_params.iter_mut().find(|(k, _)| k == &n) {
                        slot.1 = v;
                    } else {
                        self.server_params.push((n, v));
                    }
                    continue;
                }
                if let Message::NoticeResponse(_) = &msg {
                    continue;
                }
                if let Message::ReadyForQuery(_) = &msg {
                    self.unread_queries = self.unread_queries.saturating_sub(1);
                }
                return Ok(msg);
            }
            let n = self.socket.read_buf(&mut self.rx).await?;
            if n == 0 {
                bail!("postgres connection closed unexpectedly");
            }
        }
    }

    /// Pre-parse `CopyBothResponse` ('W') — sent by START_REPLICATION but not
    /// recognized by postgres-protocol's `Message::parse`. Drains the message
    /// from the read buffer & returns Ok; if the next message is anything
    /// else, defers to `recv_message` so callers see a typed error/event
    pub async fn expect_copy_both_open(&mut self) -> Result<()> {
        // Ensure at least 5 bytes (1 tag + 4 length) in rx
        while self.rx.len() < 5 {
            let n = self.socket.read_buf(&mut self.rx).await?;
            if n == 0 {
                bail!("postgres connection closed during START_REPLICATION");
            }
        }
        if self.rx[0] != b'W' {
            // Delegate to the normal parser for non-W tags (ErrorResponse,
            // ParameterStatus, NoticeResponse, etc.)
            let msg = self.recv_message().await?;
            return match msg {
                Message::CopyOutResponse(_) => Ok(()),
                Message::ErrorResponse(e) => bail!("START_REPLICATION: {}", error_message(&e)),
                other => bail!(
                    "START_REPLICATION: unexpected message {:?}",
                    message_kind(&other)
                ),
            };
        }
        // 'W' CopyBothResponse: tag(1) + len(4) + format(1) + ncols(2) + ncols*i16
        let len = u32::from_be_bytes(self.rx[1..5].try_into().unwrap()) as usize;
        let total = 1 + len;
        while self.rx.len() < total {
            let n = self.socket.read_buf(&mut self.rx).await?;
            if n == 0 {
                bail!("postgres connection closed inside CopyBothResponse");
            }
        }
        let _ = self.rx.split_to(total);
        Ok(())
    }

    /// `server_version_num` form, eg 160003
    pub fn server_pg_version(&self) -> i32 {
        self.server_param("server_version")
            .and_then(parse_server_version)
            .unwrap_or_default()
    }

    /// Cancel-safe: `tx` keeps only what the socket has not taken, so a
    /// caller that drops this future mid-frame (a `select!` losing to a
    /// timer) resumes the frame instead of re-sending its prefix
    async fn flush(&mut self) -> Result<()> {
        while !self.tx.is_empty() {
            let n = self.socket.write(&self.tx).await?;
            if n == 0 {
                bail!("postgres connection closed while sending");
            }
            self.tx.advance(n);
        }
        Ok(())
    }

    async fn do_auth(&mut self, cfg: &PgConfig) -> Result<()> {
        loop {
            match self.recv_message().await? {
                Message::AuthenticationOk => return Ok(()),
                Message::AuthenticationCleartextPassword => {
                    let pw = cfg
                        .password
                        .as_deref()
                        .ok_or_else(|| anyhow!("server requires password but PGPASSWORD unset"))?;
                    frontend::password_message(pw.as_bytes(), &mut self.tx)?;
                    self.flush().await?;
                }
                Message::AuthenticationSasl(body) => {
                    self.do_sasl(cfg, body).await?;
                    return Ok(());
                }
                Message::AuthenticationMd5Password(_) => {
                    bail!("MD5 password auth not supported (use SCRAM-SHA-256 or trust)");
                }
                Message::ErrorResponse(e) => bail!("auth: {}", error_message(&e)),
                m => bail!("unexpected auth message: {:?}", message_kind(&m)),
            }
        }
    }

    async fn do_sasl(
        &mut self,
        cfg: &PgConfig,
        body: postgres_protocol::message::backend::AuthenticationSaslBody,
    ) -> Result<()> {
        use fallible_iterator::FallibleIterator as _;
        let mut found = false;
        let mut mechs = body.mechanisms();
        while let Some(m) = mechs.next()? {
            if m == SCRAM_SHA_256 {
                found = true;
                break;
            }
        }
        if !found {
            bail!("server did not advertise SCRAM-SHA-256 SASL mechanism");
        }
        let pw = cfg
            .password
            .as_deref()
            .ok_or_else(|| anyhow!("server requires SCRAM auth but PGPASSWORD unset"))?;
        let mut scram = ScramSha256::new(pw.as_bytes(), ChannelBinding::unsupported());
        frontend::sasl_initial_response(SCRAM_SHA_256, scram.message(), &mut self.tx)?;
        self.flush().await?;

        loop {
            match self.recv_message().await? {
                Message::AuthenticationSaslContinue(c) => {
                    scram.update(c.data())?;
                    frontend::sasl_response(scram.message(), &mut self.tx)?;
                    self.flush().await?;
                }
                Message::AuthenticationSaslFinal(f) => {
                    scram.finish(f.data())?;
                }
                Message::AuthenticationOk => return Ok(()),
                Message::ErrorResponse(e) => bail!("scram: {}", error_message(&e)),
                m => bail!("unexpected SCRAM message: {:?}", message_kind(&m)),
            }
        }
    }

    async fn await_ready_for_query(&mut self) -> Result<()> {
        loop {
            match self.recv_message().await? {
                Message::ReadyForQuery(_) => return Ok(()),
                Message::BackendKeyData(_) => continue,
                Message::ErrorResponse(e) => bail!("startup: {}", error_message(&e)),
                m => bail!("unexpected startup message: {:?}", message_kind(&m)),
            }
        }
    }
}

pub fn error_message(body: &postgres_protocol::message::backend::ErrorResponseBody) -> String {
    use fallible_iterator::FallibleIterator as _;
    let mut fields = body.fields();
    let mut sev = String::new();
    let mut code = String::new();
    let mut msg = String::new();
    while let Ok(Some(f)) = fields.next() {
        let v = String::from_utf8_lossy(f.value_bytes()).into_owned();
        match f.type_() as char {
            'S' | 'V' => sev = v,
            'C' => code = v,
            'M' => msg = v,
            _ => {}
        }
    }
    format!("{sev} {code}: {msg}")
}

/// SQLSTATE ('C' field) of an error response, empty when absent
pub fn error_code(body: &postgres_protocol::message::backend::ErrorResponseBody) -> String {
    use fallible_iterator::FallibleIterator as _;
    let mut fields = body.fields();
    while let Ok(Some(f)) = fields.next() {
        if f.type_() == b'C' {
            return String::from_utf8_lossy(f.value_bytes()).into_owned();
        }
    }
    String::new()
}

/// Decode a `DataRow`'s columns to owned byte vectors, preserving NULLs
fn data_row_bytes(
    row: &postgres_protocol::message::backend::DataRowBody,
) -> Result<Vec<Option<Vec<u8>>>> {
    use fallible_iterator::FallibleIterator as _;
    let buf = row.buffer_bytes();
    let mut ranges = row.ranges();
    let mut out = Vec::new();
    while let Some(range) = ranges.next()? {
        out.push(range.map(|r| buf[r].to_vec()));
    }
    Ok(out)
}

/// Decode a `DataRow`'s columns to UTF-8 strings, preserving NULLs
fn data_row_text(
    row: &postgres_protocol::message::backend::DataRowBody,
) -> Result<Vec<Option<String>>> {
    data_row_bytes(row)?
        .into_iter()
        .map(|c| {
            c.map(|b| String::from_utf8(b).context("non-utf8 column"))
                .transpose()
        })
        .collect()
}

pub fn message_kind(m: &Message) -> &'static str {
    match m {
        Message::AuthenticationOk => "AuthenticationOk",
        Message::AuthenticationCleartextPassword => "AuthenticationCleartextPassword",
        Message::AuthenticationMd5Password(_) => "AuthenticationMd5Password",
        Message::AuthenticationSasl(_) => "AuthenticationSasl",
        Message::AuthenticationSaslContinue(_) => "AuthenticationSaslContinue",
        Message::AuthenticationSaslFinal(_) => "AuthenticationSaslFinal",
        Message::BackendKeyData(_) => "BackendKeyData",
        Message::CommandComplete(_) => "CommandComplete",
        Message::CopyData(_) => "CopyData",
        Message::CopyDone => "CopyDone",
        Message::CopyInResponse(_) => "CopyInResponse",
        Message::CopyOutResponse(_) => "CopyOutResponse",
        Message::DataRow(_) => "DataRow",
        Message::ErrorResponse(_) => "ErrorResponse",
        Message::NoticeResponse(_) => "NoticeResponse",
        Message::ParameterStatus(_) => "ParameterStatus",
        Message::ReadyForQuery(_) => "ReadyForQuery",
        Message::RowDescription(_) => "RowDescription",
        _ => "Other",
    }
}

fn parse_server_version(s: &str) -> Option<i32> {
    // accept "16.3", "17beta1"
    let mut parts = s.split(|c: char| !c.is_ascii_digit());
    let major: i32 = parts.next()?.parse().ok()?;
    let minor: i32 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    major.checked_mul(10000)?.checked_add(minor)
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytes::BufMut;

    #[test]
    fn system_identity_from_row() {
        let row = |cols: &[Option<&str>]| -> Vec<Option<String>> {
            cols.iter().map(|c| c.map(String::from)).collect()
        };
        assert_eq!(
            SystemIdentity::from_row(&row(&[
                Some("7340000000000000000"),
                Some("3"),
                Some("1/2A000060"),
                None,
            ]))
            .unwrap(),
            SystemIdentity {
                system_id: 7340000000000000000,
                timeline: 3,
                xlogpos: 0x1_2A00_0060,
            }
        );
        for bad in [
            row(&[Some("7340000000000000000"), Some("3")]),
            row(&[None, Some("3"), Some("0/0")]),
            row(&[Some("x"), Some("3"), Some("0/0")]),
            row(&[Some("1"), Some("3"), Some("0-0")]),
        ] {
            assert!(SystemIdentity::from_row(&bad).is_err(), "{bad:?}");
        }
    }

    /// Frame `tag` + length + `payload` and run it through the backend parser
    fn framed(tag: u8, payload: &[u8]) -> Message {
        let mut buf = BytesMut::new();
        buf.put_u8(tag);
        buf.put_i32((payload.len() + 4) as i32);
        buf.extend_from_slice(payload);
        Message::parse(&mut buf).unwrap().unwrap()
    }

    /// Build an ErrorResponse/NoticeResponse field block: each (type, value)
    /// then the trailing NUL terminator
    fn error_fields(fields: &[(u8, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (t, v) in fields {
            out.push(*t);
            out.extend_from_slice(v.as_bytes());
            out.push(0);
        }
        out.push(0);
        out
    }

    fn error_body(fields: &[(u8, &str)]) -> postgres_protocol::message::backend::ErrorResponseBody {
        match framed(b'E', &error_fields(fields)) {
            Message::ErrorResponse(b) => b,
            other => panic!("expected ErrorResponse, got {}", message_kind(&other)),
        }
    }

    #[test]
    fn parses_server_version() {
        assert_eq!(parse_server_version("16.3"), Some(160003));
        assert_eq!(parse_server_version("18"), Some(180000));
        assert_eq!(parse_server_version("17beta1"), Some(170000));
    }

    #[test]
    fn message_kind_labels_each_tag() {
        assert_eq!(
            message_kind(&framed(b'R', &[0, 0, 0, 0])),
            "AuthenticationOk"
        );
        assert_eq!(
            message_kind(&framed(b'K', &[0, 0, 0, 1, 0, 0, 0, 2])),
            "BackendKeyData"
        );
        assert_eq!(
            message_kind(&framed(b'C', b"SELECT 1\0")),
            "CommandComplete"
        );
        assert_eq!(message_kind(&framed(b'c', &[])), "CopyDone");
        assert_eq!(message_kind(&framed(b'Z', b"I")), "ReadyForQuery");
        assert_eq!(
            message_kind(&framed(b'N', &error_fields(&[(b'M', "n")]))),
            "NoticeResponse"
        );
        assert_eq!(message_kind(&framed(b'D', &[0, 0])), "DataRow");
        assert_eq!(message_kind(&framed(b'T', &[0, 0])), "RowDescription");
        assert_eq!(
            message_kind(&framed(b'S', b"server_version\x0016.3\0")),
            "ParameterStatus"
        );
        assert_eq!(
            message_kind(&Message::ErrorResponse(error_body(&[(b'C', "X")]))),
            "ErrorResponse"
        );
    }

    #[test]
    fn error_message_and_code_extract_fields() {
        let body = error_body(&[
            (b'S', "ERROR"),
            (b'C', "42710"),
            (b'M', "duplicate object"),
            (b'D', "ignored detail"),
        ]);
        assert_eq!(error_message(&body), "ERROR 42710: duplicate object");
        assert_eq!(error_code(&body), "42710");

        // 'V' (localized severity) also populates the severity slot
        let v_only = error_body(&[(b'V', "FATAL"), (b'M', "boom")]);
        assert_eq!(error_message(&v_only), "FATAL : boom");

        // missing fields -> empty pieces, no panic; absent code is ""
        let bare = error_body(&[(b'M', "lonely")]);
        assert_eq!(error_message(&bare), " : lonely");
        assert_eq!(error_code(&bare), "");
    }

    #[tokio::test]
    async fn unix_socket_host_dispatches_to_unix_transport() {
        // PGHOST starting with `/` routes through UnixStream::connect against
        // <host>/.s.PGSQL.<port>. With a bogus directory, connect must fail
        // with the unix-prefixed context (proves dispatch, no TCP attempt)
        let cfg = PgConfig {
            host: "/nonexistent/walrus-unix-test".into(),
            port: 5432,
            user: "u".into(),
            password: None,
            database: "u".into(),
            application_name: "walrus-test".into(),
            sslmode: SslMode::Prefer,
            tls: TlsParams::default(),
            tls_server_name: None,
        };
        let err = ReplicationConn::connect(&cfg).await.err().unwrap();
        let s = format!("{err:#}");
        assert!(
            s.contains("unix:"),
            "expected unix-socket context, got: {s}"
        );
    }

    // ── Auth handshakes against a scripted backend peer ───────────────────────
    //
    // `from_test_socket` skips startup (already sent by `connect_with`), so
    // `do_auth` is driven directly: the peer emits the Authentication* messages
    // a real PG backend would, and we assert the client's reply + outcome.

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// `'R'` Authentication message: u32 subtype `code` + `extra` payload
    fn auth_msg(code: i32, extra: &[u8]) -> Vec<u8> {
        let mut v = vec![b'R'];
        v.extend_from_slice(&((8 + extra.len()) as u32).to_be_bytes());
        v.extend_from_slice(&code.to_be_bytes());
        v.extend_from_slice(extra);
        v
    }
    fn auth_ok() -> Vec<u8> {
        auth_msg(0, &[])
    }
    fn auth_sasl(mechs: &[&str]) -> Vec<u8> {
        let mut extra = Vec::new();
        for m in mechs {
            extra.extend_from_slice(m.as_bytes());
            extra.push(0);
        }
        extra.push(0); // terminating empty mechanism
        auth_msg(10, &extra)
    }

    /// Read one typed backend-bound message (tag + length-prefixed body)
    async fn read_typed(sock: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        sock.read_exact(&mut body).await.unwrap();
        (hdr[0], body)
    }

    fn test_cfg(password: Option<&str>) -> PgConfig {
        PgConfig {
            host: "127.0.0.1".into(),
            port: 0,
            user: "u".into(),
            password: password.map(str::to_string),
            database: "u".into(),
            application_name: "walrus-auth-test".into(),
            sslmode: SslMode::Disable,
            tls: TlsParams::default(),
            tls_server_name: None,
        }
    }

    async fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (client, server)
    }

    #[tokio::test]
    async fn cleartext_password_auth_succeeds() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            server.write_all(&auth_msg(3, &[])).await.unwrap(); // AuthenticationCleartextPassword
            let (tag, body) = read_typed(&mut server).await;
            assert_eq!(tag, b'p');
            assert_eq!(&body[..body.len() - 1], b"hunter2");
            assert_eq!(*body.last().unwrap(), 0, "password is NUL-terminated");
            server.write_all(&auth_ok()).await.unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        conn.do_auth(&test_cfg(Some("hunter2")))
            .await
            .expect("auth");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn cleartext_password_missing_bails() {
        let (client, mut server) = connected_pair().await;
        // Trigger message buffers in the socket; the client reads it before the
        // dropped `server` half delivers EOF, so no drain read is needed.
        let peer = tokio::spawn(async move {
            server.write_all(&auth_msg(3, &[])).await.unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        let err = conn.do_auth(&test_cfg(None)).await.unwrap_err();
        assert!(format!("{err:#}").contains("password"), "{err:#}");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn md5_password_rejected() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            server.write_all(&auth_msg(5, &[1, 2, 3, 4])).await.unwrap(); // AuthenticationMD5Password
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        let err = conn.do_auth(&test_cfg(Some("pw"))).await.unwrap_err();
        assert!(format!("{err:#}").contains("MD5"), "{err:#}");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn sasl_without_scram_mechanism_bails() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            server
                .write_all(&auth_sasl(&["SCRAM-SHA-256-PLUS"]))
                .await
                .unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        let err = conn.do_auth(&test_cfg(Some("pw"))).await.unwrap_err();
        assert!(format!("{err:#}").contains("SCRAM-SHA-256"), "{err:#}");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn scram_without_password_bails() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            server
                .write_all(&auth_sasl(&["SCRAM-SHA-256"]))
                .await
                .unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        let err = conn.do_auth(&test_cfg(None)).await.unwrap_err();
        assert!(format!("{err:#}").contains("PGPASSWORD"), "{err:#}");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn scram_sha256_full_handshake_succeeds() {
        let (client, server) = connected_pair().await;
        let peer = tokio::spawn(scram_backend(server, "s3cr3t".to_string()));
        let mut conn = ReplicationConn::from_test_socket(client);
        conn.do_auth(&test_cfg(Some("s3cr3t")))
            .await
            .expect("SCRAM auth");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn scram_sha256_wrong_password_fails() {
        let (client, server) = connected_pair().await;
        // Backend salts/signs against "right"; client offers "wrong" — the
        // client's own ServerSignature check (scram.finish) must reject.
        let peer = tokio::spawn(scram_backend(server, "right".to_string()));
        let mut conn = ReplicationConn::from_test_socket(client);
        conn.do_auth(&test_cfg(Some("wrong")))
            .await
            .expect_err("wrong password must fail the server-signature check");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn expect_copy_both_open_accepts_copy_out_response() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            // CopyOutResponse 'H': format(0) + ncols(0)
            server
                .write_all(&[b'H', 0, 0, 0, 7, 0, 0, 0])
                .await
                .unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        conn.expect_copy_both_open()
            .await
            .expect("CopyOutResponse accepted");
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn expect_copy_both_open_surfaces_error_response() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            let body = error_fields(&[(b'S', "ERROR"), (b'C', "55000"), (b'M', "no slot")]);
            let mut msg = vec![b'E'];
            msg.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
            msg.extend_from_slice(&body);
            server.write_all(&msg).await.unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        let err = conn.expect_copy_both_open().await.unwrap_err();
        assert!(format!("{err:#}").contains("no slot"), "{err:#}");
        peer.await.unwrap();
    }

    /// Backend reply to a one-column simple query: optional `DataRow`, then
    /// `CommandComplete` and `ReadyForQuery`
    fn query_reply(val: Option<&str>) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(v) = val {
            out.push(b'D');
            out.extend_from_slice(&((4 + 2 + 4 + v.len()) as u32).to_be_bytes());
            out.extend_from_slice(&1u16.to_be_bytes());
            out.extend_from_slice(&(v.len() as u32).to_be_bytes());
            out.extend_from_slice(v.as_bytes());
        }
        out.extend_from_slice(&[b'C', 0, 0, 0, 13]);
        out.extend_from_slice(b"SELECT 1\0");
        out.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        out
    }

    async fn expect_query(sock: &mut TcpStream, sql: &str) {
        let (tag, body) = read_typed(sock).await;
        assert_eq!(tag, b'Q');
        assert_eq!(&body[..body.len() - 1], sql.as_bytes());
    }

    fn rows_of(v: &str) -> Vec<Vec<Option<String>>> {
        vec![vec![Some(v.into())]]
    }

    /// A query whose reply went unread (future dropped by a timeout) must not
    /// have that reply returned for the next query
    #[tokio::test]
    async fn abandoned_query_reply_is_skipped() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            expect_query(&mut server, "SELECT 1").await;
            server.write_all(&query_reply(Some("1"))).await.unwrap();
            expect_query(&mut server, "SELECT 2").await;
            server.write_all(&query_reply(Some("2"))).await.unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        conn.send_query("SELECT 1").await.unwrap();
        assert_eq!(conn.query_rows("SELECT 2").await.unwrap(), rows_of("2"));
        peer.await.unwrap();
    }

    /// Query whose flush was dropped midway must be sent before awaiting its
    /// `ReadyForQuery`
    #[tokio::test]
    async fn unflushed_query_is_sent_before_drain() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            expect_query(&mut server, "SELECT 1").await;
            server.write_all(&query_reply(Some("1"))).await.unwrap();
            expect_query(&mut server, "SELECT 2").await;
            server.write_all(&query_reply(Some("2"))).await.unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        frontend::query("SELECT 1", &mut conn.tx).unwrap();
        conn.unread_queries = 1;
        assert_eq!(conn.query_rows("SELECT 2").await.unwrap(), rows_of("2"));
        peer.await.unwrap();
    }

    /// `ErrorResponse` is followed by `ReadyForQuery`, which must not end the
    /// next query before its rows arrive
    #[tokio::test]
    async fn failed_query_leaves_conn_usable() {
        let (client, mut server) = connected_pair().await;
        let peer = tokio::spawn(async move {
            expect_query(&mut server, "SELECT 1/0").await;
            let body =
                error_fields(&[(b'S', "ERROR"), (b'C', "22012"), (b'M', "division by zero")]);
            let mut msg = vec![b'E'];
            msg.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
            msg.extend_from_slice(&body);
            msg.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
            server.write_all(&msg).await.unwrap();
            expect_query(&mut server, "SELECT 2").await;
            server.write_all(&query_reply(Some("2"))).await.unwrap();
        });
        let mut conn = ReplicationConn::from_test_socket(client);
        let err = conn.query_rows("SELECT 1/0").await.unwrap_err();
        assert!(format!("{err:#}").contains("division by zero"), "{err:#}");
        assert!(conn.send_query("SELECT '\0'").await.is_err());
        assert_eq!(conn.query_rows("SELECT 2").await.unwrap(), rows_of("2"));
        peer.await.unwrap();
    }

    // ── Minimal SCRAM-SHA-256 server (RFC 5802) for the auth peer ─────────────

    const SCRAM_ITERS: u32 = 4096;
    const SCRAM_SALT: &[u8] = b"0123456789abcdef";

    /// Takes `chunk` bytes per write and parks once between writes, so a
    /// multi-chunk frame always has a cancellation point mid-flight
    struct ChokedSink {
        wire: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
        chunk: usize,
        park: bool,
    }

    impl tokio::io::AsyncWrite for ChokedSink {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            let me = self.get_mut();
            if me.park {
                me.park = false;
                cx.waker().wake_by_ref();
                return std::task::Poll::Pending;
            }
            let n = buf.len().min(me.chunk);
            me.wire.lock().unwrap().extend_from_slice(&buf[..n]);
            me.park = true;
            std::task::Poll::Ready(Ok(n))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    impl tokio::io::AsyncRead for ChokedSink {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    /// A status update raced against a timer and dropped after one chunk
    /// must continue from that chunk, not restart the frame
    #[tokio::test]
    async fn cancelled_flush_resumes_mid_frame() {
        use std::future::Future as _;

        let wire = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut conn = ReplicationConn {
            socket: Box::new(ChokedSink {
                wire: wire.clone(),
                chunk: 4,
                park: false,
            }),
            rx: BytesMut::new(),
            tx: BytesMut::new(),
            server_params: Vec::new(),
            tls: false,
            unread_queries: 0,
        };
        let payload: &[u8] = b"status-update";
        let mut expect = BytesMut::new();
        frontend::CopyData::new(payload).unwrap().write(&mut expect);

        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut send = Box::pin(conn.send_copy_data(payload));
        assert!(send.as_mut().poll(&mut cx).is_pending());
        drop(send);
        assert_eq!(
            wire.lock().unwrap().len(),
            4,
            "one chunk went out before the drop"
        );

        conn.flush().await.unwrap();
        assert_eq!(wire.lock().unwrap().as_slice(), &expect[..]);
    }

    fn b64_encode(b: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(b)
    }

    fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
        let k = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, key);
        aws_lc_rs::hmac::sign(&k, data).as_ref().to_vec()
    }

    fn salted_password(password: &str) -> [u8; 32] {
        let mut out = [0u8; 32];
        aws_lc_rs::pbkdf2::derive(
            aws_lc_rs::pbkdf2::PBKDF2_HMAC_SHA256,
            std::num::NonZeroU32::new(SCRAM_ITERS).unwrap(),
            SCRAM_SALT,
            password.as_bytes(),
            &mut out,
        );
        out
    }

    /// client-first-message-bare = everything after the gs2 header (2nd comma)
    fn client_first_bare(client_first: &str) -> &str {
        let second = client_first
            .match_indices(',')
            .nth(1)
            .expect("gs2 header has two commas")
            .0;
        &client_first[second + 1..]
    }

    /// Drive the server side of a SCRAM-SHA-256 exchange against `password`,
    /// emitting SASLContinue (server-first), SASLFinal (server-signature), and
    /// AuthenticationOk. The client verifies the server signature itself, so a
    /// mismatched client password surfaces as a client-side error.
    async fn scram_backend(mut sock: TcpStream, password: String) {
        sock.write_all(&auth_sasl(&["SCRAM-SHA-256"]))
            .await
            .unwrap();

        // SASLInitialResponse: mechanism NUL + i32 len + client-first-message
        let (tag, body) = read_typed(&mut sock).await;
        assert_eq!(tag, b'p');
        let nul = body.iter().position(|&b| b == 0).unwrap();
        assert_eq!(&body[..nul], b"SCRAM-SHA-256");
        let client_first = String::from_utf8(body[nul + 5..].to_vec()).unwrap();
        let cf_bare = client_first_bare(&client_first).to_string();
        let cnonce = cf_bare
            .split(',')
            .find_map(|t| t.strip_prefix("r="))
            .unwrap()
            .to_string();

        let combined = format!("{cnonce}serverNONCE");
        let server_first = format!("r={combined},s={},i={SCRAM_ITERS}", b64_encode(SCRAM_SALT));
        sock.write_all(&auth_msg(11, server_first.as_bytes()))
            .await
            .unwrap();

        // SASLResponse: client-final-message (c=...,r=...,p=<proof>)
        let (tag, body) = read_typed(&mut sock).await;
        assert_eq!(tag, b'p');
        let client_final = String::from_utf8(body).unwrap();
        let proof_at = client_final.rfind(",p=").unwrap();
        let client_final_no_proof = &client_final[..proof_at];

        let auth_message = format!("{cf_bare},{server_first},{client_final_no_proof}");
        let salted = salted_password(&password);
        let server_key = hmac_sha256(&salted, b"Server Key");
        let server_sig = hmac_sha256(&server_key, auth_message.as_bytes());
        let server_final = format!("v={}", b64_encode(&server_sig));
        sock.write_all(&auth_msg(12, server_final.as_bytes()))
            .await
            .unwrap();
        sock.write_all(&auth_ok()).await.unwrap();
    }

    // ── TLS server-name override, end to end through a rustls backend ────────
    //
    // Dial 127.0.0.1 against a cert whose only SAN is DNS:primary.example
    // (no IP SAN), as Ubicloud primaries present when dialed by address

    // Throwaway P-256 CA and leaf (SAN DNS:primary.example), valid to 2126
    const TLS_CA_CRT: &str = "-----BEGIN CERTIFICATE-----\n\
MIIBmDCCAT+gAwIBAgIUb8m9IvD51SQKmzt/oCeRYdZiPTMwCgYIKoZIzj0EAwIw\n\
GTEXMBUGA1UEAwwOd2FscnVzLXRlc3QtY2EwIBcNMjYxMjE0MDQzNjUwWhgPMjEy\n\
NjExMjAwNDM2NTBaMBkxFzAVBgNVBAMMDndhbHJ1cy10ZXN0LWNhMFkwEwYHKoZI\n\
zj0CAQYIKoZIzj0DAQcDQgAE0V/1AOGYuAGrgOEdS93yHvP41dZuaVAbXB1TBgyF\n\
6EWQbTKqNnJZzIoyaIt+bH95PrbEP8TDunRBtZR1OyL4KaNjMGEwHQYDVR0OBBYE\n\
FKdDhELKF/TOLUKx/VF2IYE0xDLRMB8GA1UdIwQYMBaAFKdDhELKF/TOLUKx/VF2\n\
IYE0xDLRMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMAoGCCqGSM49\n\
BAMCA0cAMEQCIHsFrwnYJj3PtNW+PlkO5W1GXl795lYXP0FNh1tCXW0rAiBJkyC6\n\
7JjwcG3+3mgO+InmEZLza+QfUoAAn1U4Ol/4jw==\n\
-----END CERTIFICATE-----\n";
    const TLS_LEAF_CRT: &str = "-----BEGIN CERTIFICATE-----\n\
MIIByjCCAXCgAwIBAgIUauPhXDe5yu18oNjR25ITEaarJvwwCgYIKoZIzj0EAwIw\n\
GTEXMBUGA1UEAwwOd2FscnVzLXRlc3QtY2EwIBcNMjYxMjE0MDQzNjUwWhgPMjEy\n\
NjExMjAwNDM2NTBaMBoxGDAWBgNVBAMMD3ByaW1hcnkuZXhhbXBsZTBZMBMGByqG\n\
SM49AgEGCCqGSM49AwEHA0IABC6w3diSMqAYra/S/EZHYv47fJxEchzfrje4PEGF\n\
lrBEDnKQOyRZuGtgZz0Ba8xC7eI207diDVEfNUIl8ik5fSmjgZIwgY8wGgYDVR0R\n\
BBMwEYIPcHJpbWFyeS5leGFtcGxlMAwGA1UdEwEB/wQCMAAwDgYDVR0PAQH/BAQD\n\
AgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMB0GA1UdDgQWBBTaVpR6RW2Gv4B8Ab60\n\
tumvsd6M1jAfBgNVHSMEGDAWgBSnQ4RCyhf0zi1Csf1RdiGBNMQy0TAKBggqhkjO\n\
PQQDAgNIADBFAiB8vH3g/Rl2w6DaSemY0I9hDIOe9akNfNeLaVC7CWY+nwIhALZB\n\
u6c+s/jrWTGCT9aqkxmhp4monPflMgTy47lgluWL\n\
-----END CERTIFICATE-----\n";
    const TLS_LEAF_KEY: &str = "-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgzI/5JFoE2+NxdLr5\n\
aVYrh1z7RHHJfdJ1VkUXYWVDsS2hRANCAAQusN3YkjKgGK2v0vxGR2L+O3ycRHIc\n\
3643uDxBhZawRA5ykDskWbhrYGc9AWvMQu3iNtO3Yg1RHzVCJfIpOX0p\n\
-----END PRIVATE KEY-----\n";

    fn tls_ca_file() -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut f, TLS_CA_CRT.as_bytes()).unwrap();
        f
    }

    /// SSLRequest -> 'S' -> rustls accept -> startup -> AuthenticationOk,
    /// server_version, ReadyForQuery. Returns whether the handshake completed
    async fn tls_backend(listener: TcpListener) -> bool {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};

        let certs = vec![CertificateDer::from_pem_slice(TLS_LEAF_CRT.as_bytes()).unwrap()];
        let key = PrivateKeyDer::from_pem_slice(TLS_LEAF_KEY.as_bytes()).unwrap();
        let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));

        let (mut sock, _) = listener.accept().await.unwrap();
        let mut req = [0u8; 8];
        sock.read_exact(&mut req).await.unwrap();
        sock.write_all(b"S").await.unwrap();
        let Ok(mut tls) = acceptor.accept(sock).await else {
            return false;
        };
        let mut len = [0u8; 4];
        tls.read_exact(&mut len).await.unwrap();
        let mut startup = vec![0u8; u32::from_be_bytes(len) as usize - 4];
        tls.read_exact(&mut startup).await.unwrap();
        let mut out = auth_ok();
        let param = b"server_version\x0016.3\x00";
        out.push(b'S');
        out.extend_from_slice(&((4 + param.len()) as u32).to_be_bytes());
        out.extend_from_slice(param);
        out.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        tls.write_all(&out).await.unwrap();
        tls.flush().await.unwrap();
        true
    }

    /// Connect to a local TLS backend at 127.0.0.1 with `sslmode`, the test
    /// CA as root, and `name` as the server-name override
    async fn connect_tls(sslmode: SslMode, name: Option<&str>) -> (Result<ReplicationConn>, bool) {
        let ca = tls_ca_file();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let backend = tokio::spawn(tls_backend(listener));
        let cfg = PgConfig {
            port,
            sslmode,
            tls: TlsParams {
                rootcert: Some(ca.path().to_str().unwrap().to_string()),
                ..Default::default()
            },
            tls_server_name: name.map(str::to_string),
            ..test_cfg(None)
        };
        let res = ReplicationConn::connect_with(&cfg, true).await;
        (res, backend.await.unwrap())
    }

    #[test]
    fn tls_name_defaults_to_host() {
        let mut cfg = test_cfg(None);
        assert_eq!(cfg.tls_name(), "127.0.0.1");
        cfg.tls_server_name = Some("primary.example".into());
        assert_eq!(cfg.tls_name(), "primary.example");
    }

    #[tokio::test]
    async fn verify_full_with_server_name_override_connects() {
        let (res, handshook) = connect_tls(SslMode::VerifyFull, Some("primary.example")).await;
        let conn = res.expect("verify-full against the override name");
        assert!(conn.tls);
        assert!(handshook);
    }

    #[tokio::test]
    async fn verify_full_without_override_rejects_ip_host() {
        // 127.0.0.1 is not among the cert's SANs
        let (res, handshook) = connect_tls(SslMode::VerifyFull, None).await;
        let err = format!("{:#}", res.err().unwrap());
        assert!(err.contains("rustls handshake"), "{err}");
        assert!(err.contains(r#"not valid for name "127.0.0.1""#), "{err}");
        assert!(!handshook);
    }

    #[tokio::test]
    async fn verify_full_with_wrong_server_name_fails() {
        let (res, handshook) = connect_tls(SslMode::VerifyFull, Some("other.example")).await;
        let err = format!("{:#}", res.err().unwrap());
        assert!(
            err.contains(r#"not valid for name "other.example""#),
            "{err}"
        );
        assert!(!handshook);
    }

    #[tokio::test]
    async fn verify_ca_ignores_server_name() {
        for name in [None, Some("primary.example"), Some("other.example")] {
            let (res, handshook) = connect_tls(SslMode::VerifyCa, name).await;
            let conn = res.unwrap_or_else(|e| panic!("verify-ca with {name:?}: {e:#}"));
            assert!(conn.tls);
            assert!(handshook);
        }
    }
}
