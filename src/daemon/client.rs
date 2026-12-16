//! Connect to a walrus/wal-g daemon and send a single op
//!
//! Timeouts mirror wal-g's `walg-daemon-client`: a dial deadline
//! (`-connection-timeout`) around the socket connect and an operation
//! deadline (`-timeout`) around the request/response exchange. Either is
//! disabled by passing a zero duration

use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use tokio::io::AsyncReadExt;
use tokio::net::UnixStream;

use super::protocol::{MessageType, write_message};
use crate::pg::wal::fetch::ArchiveNotFound;

#[derive(clap::Subcommand, Debug)]
pub enum DaemonOp {
    Check,
    WalPush { wal_filepath: PathBuf },
    WalFetch { name: String, dst: PathBuf },
}

pub async fn run(
    socket: &Path,
    op: DaemonOp,
    op_timeout: Duration,
    conn_timeout: Duration,
) -> Result<()> {
    let mut stream = with_timeout(conn_timeout, "daemon socket dial", async {
        Ok(UnixStream::connect(socket).await?)
    })
    .await?;

    let fetch_name = match &op {
        DaemonOp::WalFetch { name, .. } => Some(name.clone()),
        _ => None,
    };
    let exchange = async {
        match op {
            DaemonOp::Check => {
                write_message(&mut stream, MessageType::Check, &[]).await?;
            }
            DaemonOp::WalPush { wal_filepath } => {
                let p = wal_filepath
                    .to_str()
                    .ok_or_else(|| anyhow!("wal path is not utf8"))?;
                write_message(&mut stream, MessageType::WalPush, &[p]).await?;
            }
            DaemonOp::WalFetch { name, dst } => {
                let d = dst
                    .to_str()
                    .ok_or_else(|| anyhow!("dst path is not utf8"))?;
                write_message(&mut stream, MessageType::WalFetch, &[name.as_str(), d]).await?;
            }
        }
        let resp = stream.read_u8().await?;
        MessageType::from_byte(resp).ok_or_else(|| anyhow!("unknown daemon reply byte {resp}"))
    };

    let resp = with_timeout(op_timeout, "daemon operation", exchange).await?;
    match (resp, fetch_name) {
        (MessageType::Ok, _) => Ok(()),
        (MessageType::ArchiveNonExistence, Some(name)) => Err(ArchiveNotFound(name).into()),
        (other, _) => bail!("daemon returned {other:?}"),
    }
}

/// Await `fut`, bounded by `dur` unless it is zero (disabled)
async fn with_timeout<T>(
    dur: Duration,
    what: &str,
    fut: impl Future<Output = Result<T>>,
) -> Result<T> {
    if dur.is_zero() {
        return fut.await;
    }
    match tokio::time::timeout(dur, fut).await {
        Ok(r) => r,
        Err(_) => bail!("{what} timed out after {dur:?}"),
    }
}
