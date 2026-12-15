//! `WALG_DIRECT_IO` file reads for filesystem backup-push. O_DIRECT bypasses page
//! cache, so a full backup doesn't evict PG's cached working set, and skips kernel
//! page zeroing & copy into userspace. O_DIRECT gets no kernel readahead, so keep
//! one read ahead in flight per file

use std::fs::File;
use std::future::Future;
use std::io;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};
use tokio::task::JoinHandle;

use crate::pg::backup::tarball::poll_read_via_fill_buf;

/// Buffer, offset & length alignment O_DIRECT needs; covers 512 B & 4 KiB logical
/// blocks. wal-g `directio.BlockSize`
pub const ALIGN: usize = 4096;

/// Vec over-allocated by ALIGN so an aligned window fits; heap data doesn't move
/// when Vec moves between tasks
struct AlignedBuf {
    raw: Vec<u8>,
    start: usize,
    len: usize,
}

impl AlignedBuf {
    fn new(cap: usize) -> Self {
        let raw = vec![0u8; cap + ALIGN];
        let start = raw.as_ptr().align_offset(ALIGN);
        assert!(start < ALIGN, "align_offset failed");
        Self { raw, start, len: 0 }
    }

    fn window(&mut self, cap: usize) -> &mut [u8] {
        &mut self.raw[self.start..self.start + cap]
    }

    fn data(&self) -> &[u8] {
        &self.raw[self.start..self.start + self.len]
    }
}

pub struct DirectReader {
    file: Arc<File>,
    block: usize,
    next_offset: u64,
    cur: Option<AlignedBuf>,
    pos: usize,
    spare: Option<AlignedBuf>,
    inflight: Option<JoinHandle<io::Result<AlignedBuf>>>,
    eof: bool,
}

impl DirectReader {
    /// `block` must be a multiple of [`ALIGN`]. Filesystems lacking O_DIRECT
    /// (tmpfs before Linux 6.6, some FUSE) fail open with EINVAL
    pub async fn open(path: PathBuf, block: usize) -> io::Result<Self> {
        assert!(block > 0 && block.is_multiple_of(ALIGN));
        let file = tokio::task::spawn_blocking(move || {
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECT)
                .open(path)
        })
        .await
        .map_err(io::Error::other)??;
        Ok(Self {
            file: Arc::new(file),
            block,
            next_offset: 0,
            cur: None,
            pos: 0,
            spare: None,
            inflight: None,
            eof: false,
        })
    }

    fn spawn_read(&mut self) {
        let block = self.block;
        let mut buf = self.spare.take().unwrap_or_else(|| AlignedBuf::new(block));
        let file = self.file.clone();
        let offset = self.next_offset;
        self.next_offset += block as u64;
        self.inflight = Some(tokio::task::spawn_blocking(move || {
            // Retrying a short O_DIRECT read could start at an unaligned offset.
            // SA_RESTART restarts an interrupted regular-file pread.
            buf.len = file.read_at(buf.window(block), offset)?;
            Ok(buf)
        }));
    }
}

impl AsyncBufRead for DirectReader {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let me = self.get_mut();
        loop {
            if let Some(cur) = &me.cur {
                if me.pos < cur.len {
                    break;
                }
                me.spare = me.cur.take();
                me.pos = 0;
            }
            if me.inflight.is_none() {
                if me.eof {
                    return Poll::Ready(Ok(&[]));
                }
                me.spawn_read();
            }
            let handle = me.inflight.as_mut().expect("read in flight");
            let res = ready!(Pin::new(handle).poll(cx));
            me.inflight = None;
            let buf = res.map_err(io::Error::other)??;
            me.eof = buf.len < me.block;
            me.cur = Some(buf);
            if !me.eof {
                me.spawn_read();
            }
        }
        let cur = me.cur.as_ref().expect("checked above");
        Poll::Ready(Ok(&cur.data()[me.pos..]))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        self.get_mut().pos += amt;
    }
}

impl AsyncRead for DirectReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        poll_read_via_fill_buf(self, cx, out)
    }
}

/// tmpfs before Linux 6.6 & some FUSE refuse O_DIRECT with EINVAL
#[cfg(test)]
pub fn temp_dir_supports_o_direct() -> bool {
    let probe = tempfile::NamedTempFile::new().unwrap();
    let opened = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(probe.path());
    let einval = opened.as_ref().err().and_then(io::Error::raw_os_error) == Some(libc::EINVAL);
    assert!(opened.is_ok() || einval, "probe O_DIRECT: {opened:?}");
    opened.is_ok()
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    #[tokio::test]
    async fn reads_unaligned_lengths() {
        let dir = tempfile::tempdir().unwrap();
        let lens = [
            0,
            1,
            ALIGN - 1,
            ALIGN,
            2 * ALIGN,
            2 * ALIGN + 17,
            5 * ALIGN + 1,
        ];
        // skipped where temp dir refuses O_DIRECT
        for len in temp_dir_supports_o_direct()
            .then_some(lens)
            .into_iter()
            .flatten()
        {
            let path = dir.path().join(format!("f{len}"));
            let data: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
            std::fs::write(&path, &data).unwrap();
            let mut r = DirectReader::open(path, 2 * ALIGN).await.unwrap();
            let mut got = Vec::new();
            r.read_to_end(&mut got).await.unwrap();
            assert_eq!(got, data, "len {len}");
        }
    }
}
