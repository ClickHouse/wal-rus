//! Scripted postgres backend for backup-push tests: trust auth, then each
//! simple query answered by a callback

use bytes::{BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::pg::backup::format_pg_lsn;
use crate::pg::replication::PgConfig;
use crate::pg::replication::tls::{SslMode, TlsParams};

pub(crate) enum Reply {
    /// text rows, then CommandComplete + ReadyForQuery
    Rows(Vec<Vec<Option<String>>>),
    /// backend bytes sent verbatim, caller frames trailing ReadyForQuery
    Raw(BytesMut),
}

pub(crate) fn row(cols: &[&str]) -> Reply {
    Reply::Rows(vec![cols.iter().map(|c| Some(c.to_string())).collect()])
}

/// Serve every connection on a loopback port until test runtime drops
pub(crate) async fn serve<F>(server_version: &'static str, respond: F) -> PgConfig
where
    F: Fn(&str) -> Reply + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let respond = std::sync::Arc::new(respond);
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(session(sock, server_version, respond.clone()));
        }
    });
    PgConfig {
        host: "127.0.0.1".into(),
        port,
        user: "walrus".into(),
        password: None,
        database: "postgres".into(),
        application_name: "walrus".into(),
        sslmode: SslMode::Disable,
        tls: TlsParams::default(),
        tls_server_name: None,
    }
}

async fn session<F: Fn(&str) -> Reply>(
    mut sock: TcpStream,
    server_version: &str,
    respond: std::sync::Arc<F>,
) -> std::io::Result<()> {
    let len = sock.read_i32().await?;
    let mut startup = vec![0u8; len as usize - 4];
    sock.read_exact(&mut startup).await?;
    let mut tx = BytesMut::new();
    msg(&mut tx, b'R', &0i32.to_be_bytes());
    msg(&mut tx, b'S', &cstrs(&["server_version", server_version]));
    ready(&mut tx);
    loop {
        sock.write_all(&tx).await?;
        tx.clear();
        let tag = sock.read_u8().await?;
        let len = sock.read_i32().await?;
        let mut body = vec![0u8; len as usize - 4];
        sock.read_exact(&mut body).await?;
        assert_eq!(tag, b'Q', "only simple queries are scripted");
        let query = String::from_utf8_lossy(&body[..body.len() - 1]).into_owned();
        match respond(&query) {
            Reply::Rows(rows) => {
                result_set(&mut tx, &rows, "SELECT");
                ready(&mut tx);
            }
            Reply::Raw(b) => tx = b,
        }
    }
}

fn msg(tx: &mut BytesMut, tag: u8, body: &[u8]) {
    tx.put_u8(tag);
    tx.put_i32(4 + body.len() as i32);
    tx.put_slice(body);
}

fn cstrs(parts: &[&str]) -> Vec<u8> {
    parts.iter().flat_map(|p| p.bytes().chain([0])).collect()
}

fn ready(tx: &mut BytesMut) {
    msg(tx, b'Z', b"I");
}

/// RowDescription sized to first row, DataRows, CommandComplete
fn result_set(tx: &mut BytesMut, rows: &[Vec<Option<String>>], tag: &str) {
    let ncols = rows.first().map_or(0, Vec::len);
    let mut d = BytesMut::new();
    d.put_i16(ncols as i16);
    for i in 0..ncols {
        d.put_slice(&cstrs(&[&format!("c{i}")]));
        d.put_i32(0);
        d.put_i16(0);
        d.put_i32(25);
        d.put_i16(-1);
        d.put_i32(-1);
        d.put_i16(0);
    }
    msg(tx, b'T', &d);
    for r in rows {
        let mut d = BytesMut::new();
        d.put_i16(r.len() as i16);
        for c in r {
            match c {
                Some(v) => {
                    d.put_i32(v.len() as i32);
                    d.put_slice(v.as_bytes());
                }
                None => d.put_i32(-1),
            }
        }
        msg(tx, b'D', &d);
    }
    msg(tx, b'C', &cstrs(&[tag]));
}

/// BASE_BACKUP reply: start row, tablespace rows `(oid, location)`, one
/// archive per `(name, tar bytes)`, end row
pub(crate) fn base_backup(
    timeline: u32,
    start_lsn: u64,
    end_lsn: u64,
    tablespaces: &[(u32, &str)],
    archives: &[(&str, &[u8])],
) -> Reply {
    let mut tx = BytesMut::new();
    let lsn_row = |tx: &mut BytesMut, lsn: u64| {
        let r = vec![
            Some(format_pg_lsn(lsn).to_string()),
            Some(timeline.to_string()),
        ];
        result_set(tx, &[r], "BASE_BACKUP");
    };
    lsn_row(&mut tx, start_lsn);
    let spc: Vec<_> = tablespaces
        .iter()
        .map(|(oid, loc)| vec![Some(oid.to_string()), Some(loc.to_string()), None])
        .collect();
    result_set(&mut tx, &spc, "BASE_BACKUP");
    msg(&mut tx, b'H', &[0, 0, 0]);
    for (name, tar) in archives {
        let mut header = vec![b'n'];
        header.extend(cstrs(&[name, ""]));
        msg(&mut tx, b'd', &header);
        let mut d = vec![b'd'];
        d.extend_from_slice(tar);
        msg(&mut tx, b'd', &d);
    }
    msg(&mut tx, b'c', &[]);
    lsn_row(&mut tx, end_lsn);
    msg(&mut tx, b'C', &cstrs(&["BASE_BACKUP"]));
    ready(&mut tx);
    Reply::Raw(tx)
}

/// GNU tar of `(path, bytes)` regular files
pub(crate) fn tar_of(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut b = tar::Builder::new(Vec::new());
    for (name, data) in entries {
        let mut h = tar::Header::new_gnu();
        h.set_path(name).unwrap();
        h.set_size(data.len() as u64);
        h.set_mode(0o600);
        h.set_mtime(1_700_000_000);
        h.set_cksum();
        b.append(&h, *data).unwrap();
    }
    b.into_inner().unwrap()
}
