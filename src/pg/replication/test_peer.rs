//! Scripted PG backend for replication client tests: message encoders plus a
//! peer that reads frontend messages off any socket

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) fn msg(buf: &mut BytesMut, tag: u8, body: &[u8]) {
    buf.put_u8(tag);
    buf.put_i32(4 + body.len() as i32);
    buf.put_slice(body);
}

fn cstr(buf: &mut BytesMut, s: &str) {
    buf.put_slice(s.as_bytes());
    buf.put_u8(0);
}

pub(crate) fn auth_ok(buf: &mut BytesMut) {
    msg(buf, b'R', &0i32.to_be_bytes());
}

pub(crate) fn param(buf: &mut BytesMut, name: &str, value: &str) {
    let mut body = BytesMut::new();
    cstr(&mut body, name);
    cstr(&mut body, value);
    msg(buf, b'S', &body);
}

pub(crate) fn row_description(buf: &mut BytesMut, fields: &[&str]) {
    let mut body = BytesMut::new();
    body.put_i16(fields.len() as i16);
    for f in fields {
        cstr(&mut body, f);
        body.put_i32(0);
        body.put_i16(0);
        body.put_i32(25);
        body.put_i16(-1);
        body.put_i32(-1);
        body.put_i16(0);
    }
    msg(buf, b'T', &body);
}

/// Encode a `DataRow` with `None` as SQL NULL.
pub(crate) fn data_row(buf: &mut BytesMut, cols: &[Option<&[u8]>]) {
    let mut body = BytesMut::new();
    body.put_i16(cols.len() as i16);
    for c in cols {
        match c {
            Some(c) => {
                body.put_i32(c.len() as i32);
                body.put_slice(c);
            }
            None => body.put_i32(-1),
        }
    }
    msg(buf, b'D', &body);
}

pub(crate) fn command_complete(buf: &mut BytesMut, tag: &str) {
    let mut body = BytesMut::new();
    cstr(&mut body, tag);
    msg(buf, b'C', &body);
}

pub(crate) fn ready(buf: &mut BytesMut) {
    msg(buf, b'Z', b"I");
}

/// `ErrorResponse` from (field type, value) pairs
pub(crate) fn error(buf: &mut BytesMut, fields: &[(u8, &str)]) {
    let mut body = BytesMut::new();
    for (t, v) in fields {
        body.put_u8(*t);
        cstr(&mut body, v);
    }
    body.put_u8(0);
    msg(buf, b'E', &body);
}

pub(crate) fn copy_out_response(buf: &mut BytesMut) {
    msg(buf, b'H', &[0, 0, 0]);
}

pub(crate) fn copy_both_response(buf: &mut BytesMut) {
    msg(buf, b'W', &[0, 0, 0]);
}

pub(crate) fn copy_done(buf: &mut BytesMut) {
    msg(buf, b'c', &[]);
}

pub(crate) fn copy_data(buf: &mut BytesMut, payload: &[u8]) {
    msg(buf, b'd', payload);
}

/// Buffer backend messages until `flush` sends them to the client.
pub(crate) struct Peer<S> {
    sock: S,
    rx: BytesMut,
    pub(crate) tx: BytesMut,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Peer<S> {
    pub(crate) fn new(sock: S) -> Self {
        Self {
            sock,
            rx: BytesMut::new(),
            tx: BytesMut::new(),
        }
    }

    pub(crate) async fn flush(&mut self) {
        self.sock.write_all(&self.tx).await.unwrap();
        self.tx.clear();
    }

    async fn fill(&mut self, n: usize) {
        while self.rx.len() < n {
            assert!(
                self.sock.read_buf(&mut self.rx).await.unwrap() > 0,
                "client hung up"
            );
        }
    }

    /// Accept a `StartupMessage` without a password. Send `params` as
    /// `ParameterStatus` messages, then send `ReadyForQuery`.
    pub(crate) async fn startup(&mut self, params: &[(&str, &str)]) {
        self.fill(4).await;
        let len = u32::from_be_bytes(self.rx[..4].try_into().unwrap()) as usize;
        self.fill(len).await;
        self.rx.advance(len);
        auth_ok(&mut self.tx);
        for (k, v) in params {
            param(&mut self.tx, k, v);
        }
        ready(&mut self.tx);
        self.flush().await;
    }

    /// Next typed frontend message as (tag, body)
    pub(crate) async fn read(&mut self) -> (u8, Bytes) {
        self.fill(5).await;
        let len = u32::from_be_bytes(self.rx[1..5].try_into().unwrap()) as usize;
        self.fill(1 + len).await;
        let mut m = self.rx.split_to(1 + len).freeze();
        let tag = m[0];
        m.advance(5);
        (tag, m)
    }

    /// Next simple query's text
    pub(crate) async fn query(&mut self) -> String {
        let (tag, body) = self.read().await;
        assert_eq!(tag, b'Q', "expected simple query");
        String::from_utf8(body[..body.len() - 1].to_vec()).unwrap()
    }

    /// Answer the current query with `rows` of text columns, CommandComplete
    /// and ReadyForQuery
    pub(crate) async fn reply_rows(&mut self, fields: &[&str], rows: &[&[Option<&str>]]) {
        row_description(&mut self.tx, fields);
        for row in rows {
            let cols: Vec<_> = row.iter().map(|c| c.map(str::as_bytes)).collect();
            data_row(&mut self.tx, &cols);
        }
        command_complete(&mut self.tx, "SELECT");
        ready(&mut self.tx);
        self.flush().await;
    }

    /// Answer the current query with an error and ReadyForQuery
    pub(crate) async fn reply_error(&mut self, code: &str, message: &str) {
        error(
            &mut self.tx,
            &[(b'S', "ERROR"), (b'C', code), (b'M', message)],
        );
        ready(&mut self.tx);
        self.flush().await;
    }
}

/// Evaluate log arguments without writing logs. Register two dispatches
/// because with one, tracing-core uses the first thread's interest.
pub(crate) fn trace_all() {
    static ALL: std::sync::OnceLock<[tracing::Dispatch; 2]> = std::sync::OnceLock::new();
    ALL.get_or_init(|| [(); 2].map(|()| tracing::Dispatch::new(tracing_subscriber::registry())));
}
