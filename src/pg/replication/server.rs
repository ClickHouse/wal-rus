//! Walsender server side of the physical replication protocol.
//!
//! Pairs with [`super::conn`] (client side) so walrus can play either
//! role.
//!
//! | inbound query | reply |
//! |---|---|
//! | `StartupMessage` with `replication=true` | `AuthenticationOk` + ParameterStatus + `BackendKeyData` + `ReadyForQuery` |
//! | `IDENTIFY_SYSTEM` | `(systemid, timeline, xlogpos, dbname)` row |
//! | `TIMELINE_HISTORY <tli>` | `(filename, content)` row from [`Identity::histories`], `undefined_file` when absent |
//! | `START_REPLICATION [SLOT _] PHYSICAL <lsn> [TIMELINE <n>]` | `CopyBothResponse` then `'w'` frames, or the next-timeline row when that branch already ended |
//! | other simple queries | `CommandComplete` + `ReadyForQuery` |
//!
//! Timelines: a server that has forked lists its finished branches in
//! [`Identity::switches`]. A request for one of them streams to its switchpoint
//! and then ends with [`WalSenderConn::end_timeline`], which is how a
//! walreceiver learns where to go next — the alternative, closing the socket,
//! leaves it re-requesting the branch that ended. History bytes matter for the
//! same reason: a walreceiver writes what `TIMELINE_HISTORY` returns into its
//! own `pg_wal`, and empty content there reads as a parentless timeline whose
//! ancestor segments it will never look for.
//!
//! Auth: trust only, runs over a shared unix socket against PG.
//! The `Authentication*` messages a real PG walreceiver
//! understands are coded inline rather than via postgres-protocol's
//! `frontend` module since the latter is client-side.
//!
//! Frame encoding for the CopyBoth body (`'w'` XLogData, `'k'`
//! keepalive) lives in [`super::stream`]; this module orchestrates the
//! startup-to-CopyBoth transition.

use std::collections::HashMap;

use bytes::{Buf, Bytes, BytesMut};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::pg::backup::format_pg_lsn;

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("unsupported query: {0}")]
    Unsupported(String),
}

/// A branch this server has finished: PG's `sendTimeLineValidUpto` and
/// `sendTimeLineNextTLI` for one historic timeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimelineSwitch {
    pub timeline: u32,
    /// LSN the branch ended at, one past its last byte
    pub ends_at: u64,
    pub next_timeline: u32,
}

/// `IDENTIFY_SYSTEM` reply payload + `xlogpos`, plus what the server can say
/// about branches other than its current one. Cached at startup from source's
/// reply, refreshed on timeline switch
#[derive(Debug, Clone, Default)]
pub struct Identity {
    pub system_id: String,
    pub timeline: u32,
    pub xlogpos: u64,
    pub dbname: Option<String>,
    /// Finished branches. A `START_REPLICATION` naming one of these is historic:
    /// it streams only up to that switchpoint. Empty for a server that never
    /// forked
    pub switches: Vec<TimelineSwitch>,
    /// `TIMELINE_HISTORY <tli>` content per timeline, verbatim PG history-file
    /// bytes. Timeline 1 has none and no walreceiver asks for it
    pub histories: Vec<(u32, Vec<u8>)>,
}

impl Identity {
    fn switch_for(&self, timeline: u32) -> Option<TimelineSwitch> {
        self.switches
            .iter()
            .copied()
            .find(|s| s.timeline == timeline)
    }

    fn history_for(&self, timeline: u32) -> Option<&[u8]> {
        self.histories
            .iter()
            .find(|(tli, _)| *tli == timeline)
            .map(|(_, bytes)| bytes.as_slice())
    }
}

/// Output of the handshake: which LSN the walreceiver wants to begin
/// at, and on which timeline.
#[derive(Debug, Clone)]
pub struct StartReplication {
    pub start_lsn: u64,
    pub timeline: u32,
    pub slot: Option<String>,
    /// Set when the requested timeline is one of [`Identity::switches`]: the
    /// stream must stop at `ends_at` and finish with
    /// [`WalSenderConn::end_timeline`], the same cutoff PG applies through
    /// `sendTimeLineValidUpto`
    pub ends_at: Option<TimelineSwitch>,
}

/// Drive the startup conversation up to and including
/// `START_REPLICATION`. Returns the receiver's chosen start LSN +
/// timeline; the caller then transitions to CopyBoth streaming.
pub async fn handshake_and_await_start<S>(
    sock: &mut S,
    identity: &Identity,
) -> Result<StartReplication, ServerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let _params = read_startup(sock).await?;
    // Batch the startup-response messages into one BytesMut and flush
    // once. Each encode_* helper appends without allocating a private
    // Vec / issuing its own syscall
    let mut tx = BytesMut::with_capacity(512);
    encode_auth_ok(&mut tx);
    encode_parameter_status(&mut tx, "server_version", "16.3");
    encode_parameter_status(&mut tx, "server_encoding", "UTF8");
    encode_parameter_status(&mut tx, "client_encoding", "UTF8");
    encode_parameter_status(&mut tx, "DateStyle", "ISO, MDY");
    encode_parameter_status(&mut tx, "integer_datetimes", "on");
    encode_parameter_status(&mut tx, "TimeZone", "UTC");
    encode_parameter_status(&mut tx, "standard_conforming_strings", "on");
    encode_parameter_status(&mut tx, "in_hot_standby", "off");
    encode_backend_key_data(&mut tx, 1, 1);
    encode_ready_for_query(&mut tx, b'I');
    flush_tx(sock, &mut tx).await?;

    let mut rx = BytesMut::with_capacity(8192);
    serve_until_start(sock, &mut rx, &mut tx, identity).await
}

/// Serve simple queries until one opens a stream. Shared by the startup
/// handshake and by [`WalSenderConn::await_start`], which re-enters it on a
/// connection whose previous stream ended at a switchpoint.
async fn serve_until_start<S>(
    sock: &mut S,
    rx: &mut BytesMut,
    tx: &mut BytesMut,
    identity: &Identity,
) -> Result<StartReplication, ServerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let msg = read_typed_message(sock, rx).await?;
        match msg.kind {
            b'Q' => {
                let query = parse_simple_query(&msg.body)?;
                if let Some(start) = dispatch_query(sock, tx, &query, identity).await? {
                    return Ok(start);
                }
            }
            b'X' => return Err(ServerError::Protocol("client closed during startup".into())),
            other => {
                return Err(ServerError::Protocol(format!(
                    "unexpected startup message tag {:?}",
                    other as char
                )));
            }
        }
    }
}

async fn flush_tx<S: AsyncWrite + Unpin>(
    sock: &mut S,
    tx: &mut BytesMut,
) -> Result<(), ServerError> {
    sock.write_all(tx).await?;
    tx.clear();
    Ok(())
}

/// One framed message read from the wire (tag + body).
#[derive(Debug)]
struct TypedMessage {
    kind: u8,
    body: Bytes,
}

async fn read_typed_message<S>(sock: &mut S, rx: &mut BytesMut) -> Result<TypedMessage, ServerError>
where
    S: AsyncRead + Unpin,
{
    while rx.len() < 5 {
        let n = sock.read_buf(rx).await?;
        if n == 0 {
            return Err(ServerError::Protocol("eof reading message header".into()));
        }
    }
    let kind = rx[0];
    let len = u32::from_be_bytes(rx[1..5].try_into().unwrap()) as usize;
    if len < 4 {
        return Err(ServerError::Protocol(format!("message length {len} < 4")));
    }
    let total = 1 + len;
    while rx.len() < total {
        let n = sock.read_buf(rx).await?;
        if n == 0 {
            return Err(ServerError::Protocol("eof inside message body".into()));
        }
    }
    let mut frame = rx.split_to(total).freeze();
    frame.advance(5); // tag + length consumed; freeze gave us a Bytes
    Ok(TypedMessage { kind, body: frame })
}

/// Read the initial `StartupMessage` (untyped — length + protocol
/// version + null-terminated key/value pairs).
async fn read_startup<S>(sock: &mut S) -> Result<HashMap<String, String>, ServerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut header = [0u8; 8];
    sock.read_exact(&mut header).await?;
    let len = u32::from_be_bytes(header[0..4].try_into().unwrap()) as usize;
    let protocol = u32::from_be_bytes(header[4..8].try_into().unwrap());
    if len < 8 {
        return Err(ServerError::Protocol(format!(
            "startup length {len} too short"
        )));
    }
    // Negotiate SSL: client sends 0x04D2_16 2F. Reply with 'N' (no SSL)
    // and re-read the actual StartupMessage.
    const SSL_REQUEST_CODE: u32 = 80877103;
    const GSSENC_REQUEST_CODE: u32 = 80877104;
    if protocol == SSL_REQUEST_CODE || protocol == GSSENC_REQUEST_CODE {
        sock.write_all(b"N").await?;
        sock.flush().await?;
        return Box::pin(read_startup(sock)).await;
    }
    // Walreceiver speaks protocol 3.0 (= 196608). PG18 uses 0x00030000.
    if protocol >> 16 != 3 {
        return Err(ServerError::Protocol(format!(
            "unsupported protocol version {:#X}",
            protocol
        )));
    }
    let body_len = len - 8;
    let mut body = vec![0u8; body_len];
    sock.read_exact(&mut body).await?;
    let mut params = HashMap::new();
    let mut i = 0;
    while i < body.len() {
        let key_end = body[i..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| ServerError::Protocol("startup key not null-terminated".into()))?
            + i;
        if key_end == i {
            break;
        }
        let key = String::from_utf8(body[i..key_end].to_vec())
            .map_err(|_| ServerError::Protocol("startup key not utf8".into()))?;
        i = key_end + 1;
        let val_end = body[i..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| ServerError::Protocol("startup value not null-terminated".into()))?
            + i;
        let val = String::from_utf8(body[i..val_end].to_vec())
            .map_err(|_| ServerError::Protocol("startup value not utf8".into()))?;
        i = val_end + 1;
        params.insert(key, val);
    }
    // A client asking for a minor beyond 3.0, or for any `_pq_.` protocol
    // extension, must be told what is actually served. PG 19 clients reject a
    // server that answers neither (PG
    // `src/interfaces/libpq/fe-protocol3.c` `pqGetNegotiateProtocolVersion3`)
    let mut unsupported: Vec<&str> = params
        .keys()
        .filter(|k| k.starts_with("_pq_."))
        .map(String::as_str)
        .collect();
    if protocol != PROTOCOL_3_0 || !unsupported.is_empty() {
        unsupported.sort_unstable();
        let mut tx = BytesMut::with_capacity(64);
        encode_negotiate_protocol_version(&mut tx, PROTOCOL_3_0, &unsupported);
        flush_tx(sock, &mut tx).await?;
    }
    Ok(params)
}

fn parse_simple_query(body: &[u8]) -> Result<String, ServerError> {
    if body.last() != Some(&0) {
        return Err(ServerError::Protocol(
            "simple query not null-terminated".into(),
        ));
    }
    let bytes = &body[..body.len() - 1];
    String::from_utf8(bytes.to_vec())
        .map_err(|_| ServerError::Protocol("simple query not utf8".into()))
}

/// Handle a single simple-query message. Returns `Some(start)` if the
/// query was `START_REPLICATION` (the handshake completes); `None`
/// for `IDENTIFY_SYSTEM`, `TIMELINE_HISTORY`, and any inert query
/// (the caller loops for the next query).
///
/// All response bytes are appended to the shared `tx` buffer and
/// flushed once per query — replaces N small per-message syscalls
/// (and per-helper Vec allocs) with one
async fn dispatch_query<S>(
    sock: &mut S,
    tx: &mut BytesMut,
    query: &str,
    identity: &Identity,
) -> Result<Option<StartReplication>, ServerError>
where
    S: AsyncWrite + Unpin,
{
    let trimmed = query.trim();
    let upper = trimmed.to_uppercase();
    if upper.starts_with("IDENTIFY_SYSTEM") {
        encode_identify_system(tx, identity);
        encode_ready_for_query(tx, b'I');
        flush_tx(sock, tx).await?;
        Ok(None)
    } else if upper.starts_with("TIMELINE_HISTORY") {
        let requested = parse_timeline_history(trimmed)?;
        match identity.history_for(requested) {
            Some(content) => encode_timeline_history(tx, requested, content),
            // PG opens the file and errors when it is not there. Answering
            // empty instead would have the client write a parentless history
            // file and stop looking for ancestor segments
            None => encode_error_response(
                tx,
                "58P01",
                &format!("could not open file \"pg_wal/{requested:08X}.history\""),
            ),
        }
        encode_ready_for_query(tx, b'I');
        flush_tx(sock, tx).await?;
        Ok(None)
    } else if upper.starts_with("START_REPLICATION") {
        let mut start = parse_start_replication(trimmed)?;
        start.ends_at = identity.switch_for(start.timeline);
        // Nothing left on a branch requested at or past its own switchpoint, so
        // PG skips COPY and answers with the next timeline instead
        // (`src/backend/replication/walsender.c`, `StartReplication`)
        if let Some(switch) = start.ends_at.filter(|s| start.start_lsn >= s.ends_at) {
            encode_timeline_end(tx, switch);
            encode_ready_for_query(tx, b'I');
            flush_tx(sock, tx).await?;
            return Ok(None);
        }
        // Switch to CopyBoth.
        encode_copy_both_response(tx);
        flush_tx(sock, tx).await?;
        Ok(Some(start))
    } else if upper.starts_with("SHOW ") || upper.starts_with("BEGIN") || upper.starts_with("END") {
        // PG walreceiver issues SHOW data_directory_mode (or similar)
        // probes on startup with newer versions; ack with empty result.
        encode_empty_query(tx);
        encode_ready_for_query(tx, b'I');
        flush_tx(sock, tx).await?;
        Ok(None)
    } else {
        encode_error_response(tx, "0A000", &format!("unsupported query: {trimmed}"));
        encode_ready_for_query(tx, b'I');
        flush_tx(sock, tx).await?;
        Err(ServerError::Unsupported(trimmed.to_string()))
    }
}

fn parse_timeline_history(query: &str) -> Result<u32, ServerError> {
    query
        .split_whitespace()
        .nth(1)
        .map(|t| t.trim_end_matches(';'))
        .ok_or_else(|| ServerError::Protocol("TIMELINE_HISTORY requires a timeline".into()))?
        .parse()
        .map_err(|e| ServerError::Protocol(format!("parse timeline: {e}")))
}

fn parse_start_replication(query: &str) -> Result<StartReplication, ServerError> {
    // Forms:
    //   START_REPLICATION [SLOT slotname] [PHYSICAL] lsn [TIMELINE tli]
    let tokens: Vec<String> = query
        .split_whitespace()
        .map(|s| s.trim_end_matches(';').to_string())
        .collect();
    let mut i = 1; // skip START_REPLICATION
    let mut slot: Option<String> = None;
    if i < tokens.len() && tokens[i].eq_ignore_ascii_case("SLOT") {
        if i + 1 >= tokens.len() {
            return Err(ServerError::Protocol("SLOT requires a name".into()));
        }
        slot = Some(tokens[i + 1].trim_matches('"').to_string());
        i += 2;
    }
    if i < tokens.len() && tokens[i].eq_ignore_ascii_case("PHYSICAL") {
        i += 1;
    } else if i < tokens.len() && tokens[i].eq_ignore_ascii_case("LOGICAL") {
        return Err(ServerError::Unsupported("LOGICAL".into()));
    }
    if i >= tokens.len() {
        return Err(ServerError::Protocol(
            "START_REPLICATION missing LSN".into(),
        ));
    }
    let start_lsn = crate::pg::backup::parse_pg_lsn(&tokens[i])
        .map_err(|e| ServerError::Protocol(format!("parse LSN {:?}: {e:#}", tokens[i])))?;
    i += 1;
    let mut timeline: u32 = 1;
    if i < tokens.len() && tokens[i].eq_ignore_ascii_case("TIMELINE") {
        if i + 1 >= tokens.len() {
            return Err(ServerError::Protocol("TIMELINE requires a value".into()));
        }
        timeline = tokens[i + 1]
            .parse()
            .map_err(|e| ServerError::Protocol(format!("parse timeline: {e}")))?;
    }
    Ok(StartReplication {
        start_lsn,
        timeline,
        slot,
        ends_at: None,
    })
}

// --- wire-encoder helpers ---------------------------------------------------
//
// Encoders append directly into a shared BytesMut so the handshake /
// query dispatch flushes once per phase, instead of one syscall + one
// fresh Vec per message

/// `PG_PROTOCOL(3, 0)` on the wire (PG `src/include/libpq/pqcomm.h`)
const PROTOCOL_3_0: u32 = 196608;

/// `NegotiateProtocolVersion`: highest version served, then the protocol
/// extensions the client asked for that this server does not implement
fn encode_negotiate_protocol_version(tx: &mut BytesMut, version: u32, unsupported: &[&str]) {
    let names_len: usize = unsupported.iter().map(|n| n.len() + 1).sum();
    let payload_len = 4 + 4 + 4 + names_len;
    tx.extend_from_slice(b"v");
    tx.extend_from_slice(&(payload_len as u32).to_be_bytes());
    tx.extend_from_slice(&version.to_be_bytes());
    tx.extend_from_slice(&(unsupported.len() as u32).to_be_bytes());
    for name in unsupported {
        tx.extend_from_slice(name.as_bytes());
        tx.extend_from_slice(b"\0");
    }
}

fn encode_auth_ok(tx: &mut BytesMut) {
    tx.extend_from_slice(b"R");
    tx.extend_from_slice(&8u32.to_be_bytes());
    tx.extend_from_slice(&0u32.to_be_bytes());
}

fn encode_parameter_status(tx: &mut BytesMut, name: &str, value: &str) {
    let payload_len = 4 + name.len() + 1 + value.len() + 1;
    tx.extend_from_slice(b"S");
    tx.extend_from_slice(&(payload_len as u32).to_be_bytes());
    tx.extend_from_slice(name.as_bytes());
    tx.extend_from_slice(b"\0");
    tx.extend_from_slice(value.as_bytes());
    tx.extend_from_slice(b"\0");
}

fn encode_backend_key_data(tx: &mut BytesMut, pid: u32, key: u32) {
    tx.extend_from_slice(b"K");
    tx.extend_from_slice(&12u32.to_be_bytes());
    tx.extend_from_slice(&pid.to_be_bytes());
    tx.extend_from_slice(&key.to_be_bytes());
}

fn encode_ready_for_query(tx: &mut BytesMut, txn_status: u8) {
    tx.extend_from_slice(b"Z");
    tx.extend_from_slice(&5u32.to_be_bytes());
    tx.extend_from_slice(&[txn_status]);
}

fn encode_identify_system(tx: &mut BytesMut, identity: &Identity) {
    let timeline = identity.timeline.to_string();
    let xlogpos = format_pg_lsn(identity.xlogpos).to_string();
    encode_simple_result(
        tx,
        &[
            ("systemid", 25u32), // text
            ("timeline", 23u32), // int4
            ("xlogpos", 25u32),
            ("dbname", 25u32),
        ],
        &[
            Some(identity.system_id.as_bytes()),
            Some(timeline.as_bytes()),
            Some(xlogpos.as_bytes()),
            identity.dbname.as_deref().map(str::as_bytes),
        ],
    );
    encode_command_complete(tx, "IDENTIFY_SYSTEM");
}

/// Append a `T`/`D` result set: one row per call, text format throughout, which
/// is what `DestRemoteSimple` sends and what every replication client parses.
fn encode_simple_result(tx: &mut BytesMut, fields: &[(&str, u32)], columns: &[Option<&[u8]>]) {
    let row_desc_tag_pos = tx.len();
    tx.extend_from_slice(b"T");
    let row_desc_len_pos = tx.len();
    tx.extend_from_slice(&0u32.to_be_bytes()); // placeholder length
    tx.extend_from_slice(&(fields.len() as u16).to_be_bytes());
    for (name, oid) in fields {
        tx.extend_from_slice(name.as_bytes());
        tx.extend_from_slice(b"\0");
        tx.extend_from_slice(&0u32.to_be_bytes()); // table oid
        tx.extend_from_slice(&0u16.to_be_bytes()); // attnum
        tx.extend_from_slice(&oid.to_be_bytes());
        tx.extend_from_slice(&(-1i16).to_be_bytes()); // type length
        tx.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
        tx.extend_from_slice(&0u16.to_be_bytes()); // format = text
    }
    let payload_len = (tx.len() - row_desc_tag_pos - 1) as u32;
    tx[row_desc_len_pos..row_desc_len_pos + 4].copy_from_slice(&payload_len.to_be_bytes());

    let row_tag_pos = tx.len();
    tx.extend_from_slice(b"D");
    let row_len_pos = tx.len();
    tx.extend_from_slice(&0u32.to_be_bytes());
    tx.extend_from_slice(&(columns.len() as u16).to_be_bytes());
    for col in columns {
        match col {
            Some(bytes) => {
                tx.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                tx.extend_from_slice(bytes);
            }
            None => tx.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    let payload_len = (tx.len() - row_tag_pos - 1) as u32;
    tx[row_len_pos..row_len_pos + 4].copy_from_slice(&payload_len.to_be_bytes());
}

fn encode_timeline_history(tx: &mut BytesMut, timeline: u32, content: &[u8]) {
    // The client checks the filename against its own `TLHistoryFileName`
    let filename = format!("{timeline:08X}.history");
    encode_simple_result(
        tx,
        &[("filename", 25u32), ("content", 25u32)],
        &[Some(filename.as_bytes()), Some(content)],
    );
    encode_command_complete(tx, "TIMELINE_HISTORY");
}

/// The next-timeline result a historic stream ends with: `next_tli` int8 and
/// `next_tli_startpos` text, then *two* `CommandComplete`s.
///
/// The pair is not a mistake — PG sends one from `StartReplication` and one from
/// `exec_replication_command` ("dupe, but necessary per
/// libpqrcv_endstreaming"). libpq folds the first into the row set and only the
/// second becomes the `PGRES_COMMAND_OK` the walreceiver requires after it, so a
/// single tag leaves the client erroring on the result it never saw.
fn encode_timeline_end(tx: &mut BytesMut, switch: TimelineSwitch) {
    let next_tli = switch.next_timeline.to_string();
    let startpos = format_pg_lsn(switch.ends_at).to_string();
    encode_simple_result(
        tx,
        &[("next_tli", 20u32), ("next_tli_startpos", 25u32)],
        &[Some(next_tli.as_bytes()), Some(startpos.as_bytes())],
    );
    encode_command_complete(tx, "START_STREAMING");
    encode_command_complete(tx, "START_REPLICATION");
}

fn encode_command_complete(tx: &mut BytesMut, tag: &str) {
    let payload_len = 4 + tag.len() + 1;
    tx.extend_from_slice(b"C");
    tx.extend_from_slice(&(payload_len as u32).to_be_bytes());
    tx.extend_from_slice(tag.as_bytes());
    tx.extend_from_slice(b"\0");
}

fn encode_empty_query(tx: &mut BytesMut) {
    tx.extend_from_slice(b"I");
    tx.extend_from_slice(&4u32.to_be_bytes());
}

fn encode_copy_both_response(tx: &mut BytesMut) {
    // 'W' | u32 length | u8 format (0 = text) | u16 ncols (0)
    let payload_len = 4 + 1 + 2;
    tx.extend_from_slice(b"W");
    tx.extend_from_slice(&(payload_len as u32).to_be_bytes());
    tx.extend_from_slice(&[0]);
    tx.extend_from_slice(&0u16.to_be_bytes());
}

/// Append an `ErrorResponse`. Inside CopyBoth this aborts the stream, as PG's
/// walsender does for a start it cannot serve, eg `58P01` for a removed segment
pub fn encode_error_response(tx: &mut BytesMut, code: &str, message: &str) {
    let payload_len = 1 + b"ERROR\0".len() + 1 + code.len() + 1 + 1 + message.len() + 1 + 1;
    let len = 4 + payload_len;
    tx.extend_from_slice(b"E");
    tx.extend_from_slice(&(len as u32).to_be_bytes());
    tx.extend_from_slice(b"S");
    tx.extend_from_slice(b"ERROR\0");
    tx.extend_from_slice(b"C");
    tx.extend_from_slice(code.as_bytes());
    tx.extend_from_slice(b"\0");
    tx.extend_from_slice(b"M");
    tx.extend_from_slice(message.as_bytes());
    tx.extend_from_slice(b"\0");
    tx.extend_from_slice(b"\0");
}

/// Decoded `'r'` standby status frame.
#[derive(Debug, Clone, Copy)]
pub struct StandbyStatusFrame {
    pub write_lsn: u64,
    pub flush_lsn: u64,
    pub apply_lsn: u64,
    pub client_time: i64,
    pub reply_requested: bool,
}

/// Parse a `'r'` standby status update payload (the CopyData body
/// excluding the leading `'d'` framing byte that the conn layer
/// strips).
pub fn decode_standby_status(payload: &[u8]) -> Option<StandbyStatusFrame> {
    if payload.first().copied() != Some(b'r') {
        return None;
    }
    if payload.len() < 1 + 8 * 4 + 1 {
        return None;
    }
    let p = &payload[1..];
    let write_lsn = u64::from_be_bytes(p[0..8].try_into().unwrap());
    let flush_lsn = u64::from_be_bytes(p[8..16].try_into().unwrap());
    let apply_lsn = u64::from_be_bytes(p[16..24].try_into().unwrap());
    let client_time = i64::from_be_bytes(p[24..32].try_into().unwrap());
    let reply_requested = p[32] != 0;
    Some(StandbyStatusFrame {
        write_lsn,
        flush_lsn,
        apply_lsn,
        client_time,
        reply_requested,
    })
}

/// Per-connection writer + CopyData decoder used while replication is
/// active. Built once `handshake_and_await_start` returns; the caller
/// pumps `'w'`/`'k'` bytes via `write_raw` and reads inbound `'r'`
/// via `try_recv_frame`.
pub struct WalSenderConn<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    sock: S,
    rx: BytesMut,
    /// Reused send buffer so `write_raw` doesn't allocate per frame.
    /// Multiple frames can be staged via [`Self::enqueue_raw`] /
    /// [`Self::enqueue_framed`] and shipped together with
    /// [`Self::flush`]
    tx: BytesMut,
}

impl<S> WalSenderConn<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub fn new(sock: S) -> Self {
        Self {
            sock,
            rx: BytesMut::with_capacity(8192),
            tx: BytesMut::with_capacity(8192),
        }
    }

    /// Append a server-direction CopyData payload (`'w'` XLogData or
    /// `'k'` keepalive) into the send buffer under the `'d'` CopyData
    /// envelope. Does not flush — call [`Self::flush`] explicitly when
    /// staging multiple frames
    pub fn enqueue_raw(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let payload_len = (4 + bytes.len()) as u32;
        self.tx.extend_from_slice(b"d");
        self.tx.extend_from_slice(&payload_len.to_be_bytes());
        self.tx.extend_from_slice(bytes);
    }

    /// Append already-CopyData-framed bytes (caller pre-built the `'d'`
    /// envelope). Used when callers frame ahead of the conn to batch
    /// multiple frames without staging copies
    pub fn enqueue_framed(&mut self, bytes: &[u8]) {
        self.tx.extend_from_slice(bytes);
    }

    /// Drain the staged tx buffer onto the wire and clear it
    pub async fn flush(&mut self) -> Result<(), ServerError> {
        if self.tx.is_empty() {
            return Ok(());
        }
        self.sock.write_all(&self.tx).await?;
        self.tx.clear();
        Ok(())
    }

    /// Frame `bytes` (a server-direction CopyData payload —
    /// `'w'` XLogData or `'k'` keepalive) under PG's `d` CopyData
    /// envelope and ship. Convenience: equivalent to
    /// `enqueue_raw(bytes); flush()`
    pub async fn write_raw(&mut self, bytes: &[u8]) -> Result<(), ServerError> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.enqueue_raw(bytes);
        self.flush().await
    }

    /// Ship already-CopyData-framed bytes verbatim (no further
    /// wrapping). Used when the caller pre-frames frames at
    /// enqueue time so multiple frames can be concatenated in a
    /// single send buffer.
    pub async fn write_framed(&mut self, bytes: &[u8]) -> Result<(), ServerError> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.sock.write_all(bytes).await?;
        Ok(())
    }

    /// Drain inbound bytes, returning the next complete CopyData
    /// payload's body (without the `'d'` envelope) once available.
    /// Returns `Ok(None)` on clean close. Body is a `Bytes` slice into
    /// the read buffer (refcounted, no copy)
    pub async fn try_recv_frame(&mut self) -> Result<Option<Bytes>, ServerError> {
        loop {
            if let Some(body) = parse_one_copy_data(&mut self.rx)? {
                return Ok(Some(body));
            }
            let n = self.sock.read_buf(&mut self.rx).await?;
            if n == 0 {
                return Ok(None);
            }
        }
    }

    /// End a historic stream the way PG does: server `CopyDone`, wait for the
    /// client's, then the next-timeline result set.
    ///
    /// This is what tells a walreceiver where the branch went. Closing the
    /// socket instead leaves it re-requesting the timeline that ended, since
    /// nothing in the stream said otherwise. Inbound standby-status frames
    /// arriving before the client's `CopyDone` are dropped: it is on its way out.
    ///
    /// The connection returns to simple-query mode, so
    /// [`await_start`](Self::await_start) can serve the next stream on it.
    pub async fn end_timeline(&mut self, switch: TimelineSwitch) -> Result<(), ServerError> {
        self.tx.extend_from_slice(b"c");
        self.tx.extend_from_slice(&4u32.to_be_bytes());
        self.flush().await?;
        loop {
            match parse_copy_both(&mut self.rx)? {
                Some(CopyBothMsg::Done) => break,
                Some(CopyBothMsg::Data(_)) => continue,
                Some(CopyBothMsg::Fail) => {
                    return Err(ServerError::Protocol("client sent CopyFail".into()));
                }
                Some(CopyBothMsg::Terminate) => {
                    return Err(ServerError::Protocol(
                        "client sent Terminate before CopyDone".into(),
                    ));
                }
                None => {
                    let n = self.sock.read_buf(&mut self.rx).await?;
                    if n == 0 {
                        return Err(ServerError::Protocol(
                            "client closed before CopyDone".into(),
                        ));
                    }
                }
            }
        }
        encode_timeline_end(&mut self.tx, switch);
        encode_ready_for_query(&mut self.tx, b'I');
        self.flush().await
    }

    /// Serve queries on this connection until the client opens another stream.
    /// Follows [`end_timeline`](Self::end_timeline), where a walreceiver's next
    /// moves are `TIMELINE_HISTORY` for the branch it just learned about and a
    /// fresh `START_REPLICATION` on it.
    pub async fn await_start(
        &mut self,
        identity: &Identity,
    ) -> Result<StartReplication, ServerError> {
        let Self { sock, rx, tx } = self;
        serve_until_start(sock, rx, tx, identity).await
    }

    pub fn into_inner(self) -> S {
        self.sock
    }
}

/// Client-direction message inside CopyBoth.
enum CopyBothMsg {
    Data(Bytes),
    Done,
    Fail,
    Terminate,
}

fn parse_one_copy_data(rx: &mut BytesMut) -> Result<Option<Bytes>, ServerError> {
    match parse_copy_both(rx)? {
        Some(CopyBothMsg::Data(body)) => Ok(Some(body)),
        Some(CopyBothMsg::Done) => Err(ServerError::Protocol("client sent CopyDone".into())),
        Some(CopyBothMsg::Fail) => Err(ServerError::Protocol("client sent CopyFail".into())),
        Some(CopyBothMsg::Terminate) => Err(ServerError::Protocol("client sent Terminate".into())),
        None => Ok(None),
    }
}

fn parse_copy_both(rx: &mut BytesMut) -> Result<Option<CopyBothMsg>, ServerError> {
    if rx.len() < 5 {
        return Ok(None);
    }
    let kind = rx[0];
    let len = u32::from_be_bytes(rx[1..5].try_into().unwrap()) as usize;
    if len < 4 {
        return Err(ServerError::Protocol(format!(
            "copy-data length {len} too short"
        )));
    }
    let total = 1 + len;
    if rx.len() < total {
        return Ok(None);
    }
    match kind {
        b'd' => {
            let mut frame = rx.split_to(total).freeze();
            frame.advance(5);
            Ok(Some(CopyBothMsg::Data(frame)))
        }
        b'c' => {
            let _ = rx.split_to(total);
            Ok(Some(CopyBothMsg::Done))
        }
        b'f' => {
            let _ = rx.split_to(total);
            Ok(Some(CopyBothMsg::Fail))
        }
        b'X' => {
            let _ = rx.split_to(total);
            Ok(Some(CopyBothMsg::Terminate))
        }
        other => {
            let _ = rx.split_to(total);
            Err(ServerError::Protocol(format!(
                "unexpected CopyBoth message tag {:?}",
                other as char
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    fn build_startup_message(params: &[(&str, &str)]) -> Vec<u8> {
        let mut body = Vec::new();
        for (k, v) in params {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let len = 8 + body.len();
        let mut buf = Vec::with_capacity(len);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
        buf.extend_from_slice(&(196608u32).to_be_bytes()); // protocol 3.0
        buf.extend_from_slice(&body);
        buf
    }

    fn build_simple_query(q: &str) -> Vec<u8> {
        let payload_len = 4 + q.len() + 1;
        let mut buf = Vec::with_capacity(1 + payload_len);
        buf.push(b'Q');
        buf.extend_from_slice(&(payload_len as u32).to_be_bytes());
        buf.extend_from_slice(q.as_bytes());
        buf.push(0);
        buf
    }

    #[tokio::test(flavor = "current_thread")]
    async fn handshake_identifies_system_and_starts_replication() {
        let (client, server) = tokio::io::duplex(8192);
        let client_task = tokio::spawn(async move {
            let mut client = client;
            client
                .write_all(&build_startup_message(&[
                    ("user", "u"),
                    ("database", "u"),
                    ("replication", "true"),
                ]))
                .await
                .unwrap();
            // Drain the startup response until ReadyForQuery 'Z'.
            let mut tag = [0u8; 1];
            loop {
                client.read_exact(&mut tag).await.unwrap();
                let mut len_buf = [0u8; 4];
                client.read_exact(&mut len_buf).await.unwrap();
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                client.read_exact(&mut body).await.unwrap();
                if tag[0] == b'Z' {
                    break;
                }
            }
            client
                .write_all(&build_simple_query("IDENTIFY_SYSTEM"))
                .await
                .unwrap();
            // Drain IDENTIFY_SYSTEM response (T, D, C, Z).
            loop {
                client.read_exact(&mut tag).await.unwrap();
                let mut len_buf = [0u8; 4];
                client.read_exact(&mut len_buf).await.unwrap();
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                client.read_exact(&mut body).await.unwrap();
                if tag[0] == b'Z' {
                    break;
                }
            }
            client
                .write_all(&build_simple_query("START_REPLICATION PHYSICAL 0/16B3750"))
                .await
                .unwrap();
            // Drain CopyBothResponse 'W'.
            client.read_exact(&mut tag).await.unwrap();
            assert_eq!(tag[0], b'W');
            let mut len_buf = [0u8; 4];
            client.read_exact(&mut len_buf).await.unwrap();
            let len = u32::from_be_bytes(len_buf) as usize;
            let mut body = vec![0u8; len - 4];
            client.read_exact(&mut body).await.unwrap();
        });
        let identity = Identity {
            system_id: "7340000000000000000".into(),
            timeline: 1,
            xlogpos: 0x016B_3750,
            dbname: None,
            ..Default::default()
        };
        let mut server = server;
        let started = handshake_and_await_start(&mut server, &identity)
            .await
            .expect("handshake");
        assert_eq!(started.start_lsn, 0x016B_3750);
        assert_eq!(started.timeline, 1);
        client_task.await.unwrap();
    }

    #[test]
    fn parse_start_replication_forms() {
        let s = parse_start_replication("START_REPLICATION PHYSICAL 0/16B3750").unwrap();
        assert_eq!(s.start_lsn, 0x016B_3750);
        assert_eq!(s.timeline, 1);
        let s =
            parse_start_replication("START_REPLICATION SLOT phys PHYSICAL 1/0 TIMELINE 2").unwrap();
        assert_eq!(s.start_lsn, 1u64 << 32);
        assert_eq!(s.timeline, 2);
        assert_eq!(s.slot.as_deref(), Some("phys"));
    }

    #[test]
    fn decode_standby_status_roundtrip() {
        // Mirror what walrus builds on the client side.
        let payload = crate::pg::replication::stream::build_status_update(0x10, 0x08, 0x04);
        let parsed = decode_standby_status(&payload).expect("decode");
        assert_eq!(parsed.write_lsn, 0x10);
        assert_eq!(parsed.flush_lsn, 0x08);
        assert_eq!(parsed.apply_lsn, 0x04);
    }

    #[test]
    fn decode_standby_status_rejects_bad_input() {
        // Wrong leading tag, even at the right length
        assert!(decode_standby_status(&[b'x'; 1 + 8 * 4 + 1]).is_none());
        // Right tag but truncated
        assert!(decode_standby_status(b"r").is_none());
        assert!(decode_standby_status(&[]).is_none());
    }

    /// Untyped startup frame with an arbitrary protocol code + body
    fn build_startup_raw(protocol: u32, body: &[u8]) -> Vec<u8> {
        let len = 8 + body.len();
        let mut buf = Vec::with_capacity(len);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
        buf.extend_from_slice(&protocol.to_be_bytes());
        buf.extend_from_slice(body);
        buf
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_negotiates_ssl_then_gssenc_then_startup() {
        // SSLRequest -> 'N', GSSENCRequest -> 'N', then the real StartupMessage
        let (client, server) = tokio::io::duplex(4096);
        let client_task = tokio::spawn(async move {
            let mut client = client;
            let mut n = [0u8; 1];
            client
                .write_all(&build_startup_raw(80877103, &[]))
                .await
                .unwrap();
            client.read_exact(&mut n).await.unwrap();
            assert_eq!(n[0], b'N');
            client
                .write_all(&build_startup_raw(80877104, &[]))
                .await
                .unwrap();
            client.read_exact(&mut n).await.unwrap();
            assert_eq!(n[0], b'N');
            client
                .write_all(&build_startup_message(&[
                    ("user", "u"),
                    ("replication", "true"),
                ]))
                .await
                .unwrap();
        });
        let mut server = server;
        let params = read_startup(&mut server).await.expect("read_startup");
        assert_eq!(params.get("user").map(String::as_str), Some("u"));
        assert_eq!(params.get("replication").map(String::as_str), Some("true"));
        client_task.await.unwrap();
    }

    /// PG 19 beta clients probe with minor 9999 plus
    /// `_pq_.test_protocol_negotiation` and drop a server that answers
    /// neither
    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_negotiates_down_from_a_greased_version() {
        let (client, server) = tokio::io::duplex(512);
        let client_task = tokio::spawn(async move {
            let mut client = client;
            client
                .write_all(&build_startup_raw(
                    PROTOCOL_3_0 + 9999,
                    b"user\0u\0_pq_.test_protocol_negotiation\0\0\0",
                ))
                .await
                .unwrap();
            let mut head = [0u8; 13];
            client.read_exact(&mut head).await.unwrap();
            assert_eq!(head[0], b'v');
            assert_eq!(
                u32::from_be_bytes(head[5..9].try_into().unwrap()),
                PROTOCOL_3_0
            );
            assert_eq!(u32::from_be_bytes(head[9..13].try_into().unwrap()), 1);
            let payload_len = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
            let mut name = vec![0u8; payload_len - 12];
            client.read_exact(&mut name).await.unwrap();
            assert_eq!(&name, b"_pq_.test_protocol_negotiation\0");
        });
        let mut server = server;
        let params = read_startup(&mut server).await.expect("read_startup");
        assert_eq!(params.get("user").map(String::as_str), Some("u"));
        client_task.await.unwrap();
    }

    /// A 3.0 client asking for nothing extra must see no negotiation message:
    /// libpq rejects one that reports no changes
    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_stays_silent_for_plain_protocol_3_0() {
        let (client, server) = tokio::io::duplex(512);
        let client_task = tokio::spawn(async move {
            let mut client = client;
            client
                .write_all(&build_startup_message(&[("user", "u")]))
                .await
                .unwrap();
            client
        });
        let mut server = server;
        read_startup(&mut server).await.expect("read_startup");
        let mut client = client_task.await.unwrap();
        let mut byte = [0u8; 1];
        // Server owes the client nothing yet, so the read has nothing to take
        let pending = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            client.read_exact(&mut byte),
        )
        .await;
        assert!(pending.is_err(), "unexpected byte {byte:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_rejects_old_protocol() {
        let (client, server) = tokio::io::duplex(256);
        let writer = tokio::spawn(async move {
            let mut client = client;
            // protocol 2.0 — unsupported
            client
                .write_all(&build_startup_raw(0x0002_0000, b"user\0u\0\0"))
                .await
                .unwrap();
        });
        let mut server = server;
        let err = read_startup(&mut server).await.unwrap_err();
        assert!(
            format!("{err}").contains("unsupported protocol version"),
            "{err}"
        );
        writer.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_rejects_short_length() {
        let (client, server) = tokio::io::duplex(64);
        let writer = tokio::spawn(async move {
            let mut client = client;
            let mut buf = Vec::new();
            buf.extend_from_slice(&4u32.to_be_bytes()); // length < 8
            buf.extend_from_slice(&196608u32.to_be_bytes());
            client.write_all(&buf).await.unwrap();
        });
        let mut server = server;
        let err = read_startup(&mut server).await.unwrap_err();
        assert!(format!("{err}").contains("too short"), "{err}");
        writer.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_rejects_unterminated_key_and_value() {
        for (body, needle) in [
            (&b"keynoterminator"[..], "key not null-terminated"),
            (&b"user\0valnoterminator"[..], "value not null-terminated"),
        ] {
            let (client, server) = tokio::io::duplex(256);
            let raw = build_startup_raw(196608, body);
            let writer = tokio::spawn(async move {
                let mut client = client;
                client.write_all(&raw).await.unwrap();
            });
            let mut server = server;
            let err = read_startup(&mut server).await.unwrap_err();
            assert!(format!("{err}").contains(needle), "{err}");
            writer.await.unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_startup_rejects_non_utf8_key_and_value() {
        for (body, needle) in [
            (&b"\xff\0v\0\0"[..], "key not utf8"),
            (&b"user\0\xff\0\0"[..], "value not utf8"),
        ] {
            let mut raw = std::io::Cursor::new(build_startup_raw(196608, body));
            let err = read_startup(&mut tokio::io::join(&mut raw, tokio::io::sink()))
                .await
                .unwrap_err();
            assert!(format!("{err}").contains(needle), "{err}");
        }
    }

    /// Feed `wire` to `read_typed_message` in `chunk`-byte reads, then EOF
    async fn read_typed_from(wire: &[u8], chunk: usize) -> Result<TypedMessage, ServerError> {
        let (mut client, mut server) = tokio::io::duplex(chunk);
        let wire = wire.to_vec();
        let writer = tokio::spawn(async move { client.write_all(&wire).await.unwrap() });
        let res = read_typed_message(&mut server, &mut BytesMut::new()).await;
        writer.await.unwrap();
        res
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_typed_message_framing_errors() {
        let err = read_typed_from(b"Q\0", 8).await.unwrap_err();
        assert!(
            format!("{err}").contains("eof reading message header"),
            "{err}"
        );
        let err = read_typed_from(b"Q\0\0\0\x03", 8).await.unwrap_err();
        assert!(format!("{err}").contains("length 3 < 4"), "{err}");
        // body arrives over several reads before the peer hangs up
        let err = read_typed_from(b"Q\0\0\0\x10abcdefgh", 6)
            .await
            .unwrap_err();
        assert!(
            format!("{err}").contains("eof inside message body"),
            "{err}"
        );
        let msg = read_typed_from(b"Q\0\0\0\x08abcd", 6).await.unwrap();
        assert_eq!((msg.kind, &msg.body[..]), (b'Q', &b"abcd"[..]));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn serve_until_start_rejects_non_query_messages() {
        let identity = Identity::default();
        for (wire, needle) in [
            (&b"X\0\0\0\x04"[..], "client closed during startup"),
            (&b"P\0\0\0\x04"[..], "unexpected startup message tag 'P'"),
        ] {
            let mut sock = tokio::io::join(wire, tokio::io::sink());
            let err = serve_until_start(
                &mut sock,
                &mut BytesMut::new(),
                &mut BytesMut::new(),
                &identity,
            )
            .await
            .unwrap_err();
            assert!(format!("{err}").contains(needle), "{err}");
        }
    }

    #[test]
    fn parse_simple_query_arms() {
        assert_eq!(
            parse_simple_query(b"IDENTIFY_SYSTEM\0").unwrap(),
            "IDENTIFY_SYSTEM"
        );
        assert!(parse_simple_query(b"no-nul").is_err());
        assert!(parse_simple_query(&[0xff, 0xfe, 0x00]).is_err());
    }

    #[test]
    fn parse_timeline_history_arms() {
        assert_eq!(parse_timeline_history("TIMELINE_HISTORY 3;").unwrap(), 3);
        let err = parse_timeline_history("TIMELINE_HISTORY").unwrap_err();
        assert!(format!("{err}").contains("requires a timeline"), "{err}");
        let err = parse_timeline_history("TIMELINE_HISTORY x").unwrap_err();
        assert!(format!("{err}").contains("parse timeline"), "{err}");
    }

    #[test]
    fn parse_start_replication_without_physical_keyword() {
        let s = parse_start_replication("START_REPLICATION 0/10 TIMELINE 3").unwrap();
        assert_eq!((s.start_lsn, s.timeline), (0x10, 3));
    }

    #[test]
    fn parse_start_replication_error_arms() {
        assert!(parse_start_replication("START_REPLICATION SLOT").is_err());
        assert!(matches!(
            parse_start_replication("START_REPLICATION LOGICAL 0/0"),
            Err(ServerError::Unsupported(_))
        ));
        assert!(parse_start_replication("START_REPLICATION PHYSICAL").is_err());
        assert!(parse_start_replication("START_REPLICATION PHYSICAL notanlsn").is_err());
        assert!(parse_start_replication("START_REPLICATION PHYSICAL 0/0 TIMELINE").is_err());
        assert!(parse_start_replication("START_REPLICATION PHYSICAL 0/0 TIMELINE xx").is_err());
    }

    #[test]
    fn parse_one_copy_data_arms() {
        // incomplete header -> None
        let mut rx = BytesMut::from(&[b'd', 0, 0][..]);
        assert!(parse_one_copy_data(&mut rx).unwrap().is_none());
        // declared length < 4 -> error
        let mut rx = BytesMut::from(&[b'd', 0, 0, 0, 3][..]);
        assert!(parse_one_copy_data(&mut rx).is_err());
        // header present but body short -> None (await more)
        let mut rx = BytesMut::from(&[b'd', 0, 0, 0, 8, 1, 2][..]);
        assert!(parse_one_copy_data(&mut rx).unwrap().is_none());
        // complete 'd' frame -> body without the envelope
        let mut rx = BytesMut::from(&[b'd', 0, 0, 0, 8, 1, 2, 3, 4][..]);
        let body = parse_one_copy_data(&mut rx).unwrap().unwrap();
        assert_eq!(&body[..], &[1, 2, 3, 4]);
        // control tags surface as protocol errors
        for tag in *b"cfXq" {
            let mut rx = BytesMut::from(&[tag, 0, 0, 0, 4][..]);
            assert!(parse_one_copy_data(&mut rx).is_err(), "tag {}", tag as char);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn walsender_conn_write_paths() {
        let (client, server) = tokio::io::duplex(4096);
        let mut conn = WalSenderConn::new(server);
        // empty inputs are no-ops
        conn.write_raw(&[]).await.unwrap();
        conn.write_framed(&[]).await.unwrap();
        conn.enqueue_raw(&[]);
        conn.flush().await.unwrap();
        // stage a raw payload (gets the 'd' envelope) then a pre-framed frame
        conn.enqueue_raw(&[1, 2, 3]);
        let mut framed = Vec::new();
        framed.extend_from_slice(b"d");
        framed.extend_from_slice(&6u32.to_be_bytes());
        framed.extend_from_slice(&[9, 9]);
        conn.enqueue_framed(&framed);
        conn.flush().await.unwrap();

        let mut client = client;
        let mut buf = [0u8; 15];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf[0], b'd');
        assert_eq!(u32::from_be_bytes(buf[1..5].try_into().unwrap()), 7);
        assert_eq!(&buf[5..8], &[1, 2, 3]);
        assert_eq!(buf[8], b'd');
        assert_eq!(u32::from_be_bytes(buf[9..13].try_into().unwrap()), 6);
        assert_eq!(&buf[13..15], &[9, 9]);

        let mut err = BytesMut::new();
        encode_error_response(&mut err, "58P01", "gone");
        conn.write_framed(&err).await.unwrap();
        let mut buf = [0u8; 26];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf[0], b'E');
        assert_eq!(u32::from_be_bytes(buf[1..5].try_into().unwrap()), 25);
        assert_eq!(&buf[5..], b"SERROR\0C58P01\0Mgone\0\0");

        let _sock = conn.into_inner();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn walsender_conn_recv_clean_close() {
        let (client, server) = tokio::io::duplex(64);
        drop(client);
        let mut conn = WalSenderConn::new(server);
        assert!(conn.try_recv_frame().await.unwrap().is_none());
    }

    async fn run_dispatch(
        query: &str,
        identity: &Identity,
    ) -> (Result<Option<StartReplication>, ServerError>, Vec<u8>) {
        let (client, mut server) = tokio::io::duplex(8192);
        let mut tx = BytesMut::new();
        let res = dispatch_query(&mut server, &mut tx, query, identity).await;
        drop(server); // close the write half so read_to_end terminates
        let mut client = client;
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        (res, buf)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dispatch_query_arms() {
        let identity = Identity {
            system_id: "7340000000000000000".into(),
            timeline: 1,
            xlogpos: 0x10,
            dbname: Some("db".into()),
            ..Default::default()
        };

        let (res, buf) = run_dispatch("IDENTIFY_SYSTEM", &identity).await;
        assert!(matches!(res, Ok(None)));
        assert_eq!(buf[0], b'T'); // RowDescription first

        // Nothing known about timeline 1, so the file is absent, as on PG
        let (res, buf) = run_dispatch("TIMELINE_HISTORY 1", &identity).await;
        assert!(matches!(res, Ok(None)), "an absent file ends the command");
        assert_eq!(buf[0], b'E');
        assert!(
            buf.windows(5).any(|w| w == b"58P01"),
            "absent history must answer undefined_file: {buf:?}",
        );

        let forked = Identity {
            timeline: 2,
            histories: vec![(2, b"1\t0/3000000\tno recovery target specified\n".to_vec())],
            ..identity.clone()
        };
        let (res, buf) = run_dispatch("TIMELINE_HISTORY 2", &forked).await;
        assert!(matches!(res, Ok(None)));
        assert_eq!(buf[0], b'T');
        assert!(
            buf.windows(b"00000002.history".len())
                .any(|w| w == b"00000002.history"),
            "timeline history filename missing"
        );
        assert!(
            buf.windows(b"0/3000000".len()).any(|w| w == b"0/3000000"),
            "history content must be served verbatim"
        );

        let (res, buf) = run_dispatch("START_REPLICATION PHYSICAL 0/0", &identity).await;
        let start = res.unwrap().expect("START_REPLICATION yields start");
        assert_eq!(start.start_lsn, 0);
        assert_eq!(buf[0], b'W'); // CopyBothResponse

        for q in ["SHOW data_directory_mode", "BEGIN", "END"] {
            let (res, buf) = run_dispatch(q, &identity).await;
            assert!(matches!(res, Ok(None)), "{q}");
            assert_eq!(buf[0], b'I', "{q} should emit EmptyQueryResponse");
        }

        let (res, buf) = run_dispatch("VACUUM", &identity).await;
        assert!(matches!(res, Err(ServerError::Unsupported(_))));
        assert_eq!(buf[0], b'E'); // ErrorResponse
    }

    fn forked_identity() -> Identity {
        Identity {
            system_id: "7340000000000000000".into(),
            timeline: 2,
            switches: vec![TimelineSwitch {
                timeline: 1,
                ends_at: 0x300_0000,
                next_timeline: 2,
            }],
            ..Default::default()
        }
    }

    /// A historic request below the switchpoint still streams, and reports where
    /// it has to stop.
    #[tokio::test(flavor = "current_thread")]
    async fn historic_request_streams_up_to_its_switchpoint() {
        let identity = forked_identity();
        let (res, buf) =
            run_dispatch("START_REPLICATION PHYSICAL 0/2000000 TIMELINE 1", &identity).await;
        let start = res.unwrap().expect("CopyBoth opens");
        assert_eq!(buf[0], b'W');
        assert_eq!(
            start.ends_at,
            Some(TimelineSwitch {
                timeline: 1,
                ends_at: 0x300_0000,
                next_timeline: 2
            }),
        );
    }

    /// At or past the switchpoint there is nothing to stream, so PG never opens
    /// COPY: the next-timeline row goes out immediately and the client asks
    /// again on the branch it names.
    #[tokio::test(flavor = "current_thread")]
    async fn request_at_the_switchpoint_answers_without_copy() {
        let identity = forked_identity();
        let (res, buf) =
            run_dispatch("START_REPLICATION PHYSICAL 0/3000000 TIMELINE 1", &identity).await;
        assert!(matches!(res, Ok(None)), "the handshake keeps serving");
        assert_eq!(buf[0], b'T', "result set, not CopyBothResponse");
        assert!(buf.windows(9).any(|w| w == b"0/3000000"));
        assert_eq!(
            buf.windows(15).filter(|w| *w == b"START_STREAMING").count(),
            1,
        );
        assert_eq!(
            buf.windows(17)
                .filter(|w| *w == b"START_REPLICATION")
                .count(),
            1,
            "libpq only surfaces the second CommandComplete to the walreceiver",
        );
    }

    /// A request for the current branch is not historic, whatever else the
    /// server has forked through.
    #[tokio::test(flavor = "current_thread")]
    async fn current_timeline_never_ends() {
        let identity = forked_identity();
        let (res, buf) =
            run_dispatch("START_REPLICATION PHYSICAL 0/4000000 TIMELINE 2", &identity).await;
        let start = res.unwrap().expect("CopyBoth opens");
        assert_eq!(buf[0], b'W');
        assert_eq!(start.ends_at, None);
    }

    /// Anything but `CopyDone` from the client ends the handover with an error
    #[tokio::test(flavor = "current_thread")]
    async fn end_timeline_rejects_client_abort() {
        let switch = forked_identity().switches[0];
        for (reply, needle) in [
            (&b"f\0\0\0\x04"[..], "client sent CopyFail"),
            (&b"X\0\0\0\x04"[..], "client sent Terminate before CopyDone"),
            (&b""[..], "client closed before CopyDone"),
        ] {
            let mut conn = WalSenderConn::new(tokio::io::join(reply, tokio::io::sink()));
            let err = conn.end_timeline(switch).await.unwrap_err();
            assert!(format!("{err}").contains(needle), "{err}");
        }
    }

    /// `end_timeline` answers the client's `CopyDone`, drops the standby status
    /// that raced it, and leaves the connection able to serve the next stream.
    #[tokio::test(flavor = "current_thread")]
    async fn end_timeline_hands_over_on_the_same_connection() {
        use crate::pg::replication::stream::build_status_update;
        use tokio::io::duplex;

        let switch = TimelineSwitch {
            timeline: 1,
            ends_at: 0x300_0000,
            next_timeline: 2,
        };
        let (server, mut client) = duplex(64 * 1024);
        let client_task = tokio::spawn(async move {
            // Server CopyDone first
            let mut tag = [0u8; 5];
            client.read_exact(&mut tag).await.unwrap();
            assert_eq!(tag[0], b'c');
            // A status update in flight, then our own CopyDone
            let status = build_status_update(1, 1, 1);
            let mut framed = vec![b'd'];
            framed.extend_from_slice(&((4 + status.len()) as u32).to_be_bytes());
            framed.extend_from_slice(&status);
            client.write_all(&framed).await.unwrap();
            client.write_all(b"c").await.unwrap();
            client.write_all(&4u32.to_be_bytes()).await.unwrap();
            // Then the next-timeline result, and a fresh stream request
            let mut rest = vec![0u8; 256];
            let n = client.read(&mut rest).await.unwrap();
            assert_eq!(rest[0], b'T');
            assert!(rest[..n].windows(1).any(|w| w == b"Z"));
            client
                .write_all(&build_simple_query(
                    "START_REPLICATION PHYSICAL 0/3000000 TIMELINE 2",
                ))
                .await
                .unwrap();
            let mut open = [0u8; 5];
            client.read_exact(&mut open).await.unwrap();
            assert_eq!(open[0], b'W', "next stream opens CopyBoth");
        });

        let identity = forked_identity();
        let mut conn = WalSenderConn::new(server);
        conn.end_timeline(switch).await.expect("end timeline");
        let next = conn.await_start(&identity).await.expect("next stream");
        assert_eq!(next.timeline, 2);
        assert_eq!(next.start_lsn, 0x300_0000);
        assert_eq!(next.ends_at, None);
        client_task.await.unwrap();
    }
}
