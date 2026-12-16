//! Data page checksum verification for filesystem backup-push, port of wal-g
//! `paged_file_verifier.go` (`--verify`, `WALG_VERIFY_PAGE_CHECKSUMS`)
//!
//! Checksum is PG `checksum_impl.h`: 32 parallel FNV-1a-like lanes over the page
//! as u32 words with pd_checksum zeroed, xor-folded, mixed with the block number

use std::hash::{DefaultHasher, Hasher};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use anyhow::{Context as _, Result};
use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};

use super::CorruptBlocksInfo;
use super::delta::{BLOCKS_IN_REL_FILE, PG_PAGE_SIZE, get_rel_file_id_from, is_paged_path};
use super::tar_streamer::{page_is_new, page_is_valid};
use super::tarball::poll_read_via_fill_buf;

const PAGE: usize = PG_PAGE_SIZE as usize;
const N_SUMS: usize = 32;
const FNV_PRIME: u32 = 16777619;
const BASE_OFFSETS: [u32; N_SUMS] = [
    0x5B1F36E9, 0xB8525960, 0x02AB50AA, 0x1DE66D2A, 0x79FF467A, 0x9BB9F8A3, 0x217E7CD2, 0x83E13D2C,
    0xF8D4474F, 0xE39EB970, 0x42C6AE16, 0x993216FA, 0x7B093B5D, 0x98DAFF3C, 0xF718902A, 0x0B1C9CDB,
    0xE58F764B, 0x187636BC, 0x5D7B3BB1, 0xE73DE7DE, 0x92BEC979, 0xCCA6C0B2, 0x304A0979, 0x85AA43D4,
    0x783125BB, 0x6CA8EAA2, 0xE407EAC6, 0x4B5CFC3E, 0x9FBF8C76, 0x15CA20BE, 0xF2CA9FD3, 0x959BD756,
];
/// wal-g `MaxCorruptBlocksInFileDesc`
const MAX_LISTED_CORRUPT_BLOCKS: usize = 10;

impl CorruptBlocksInfo {
    /// None when no block is corrupt. Lists first 10 blocks unless `store_all`
    fn new(blocks: Vec<u32>, store_all: bool) -> Option<Self> {
        if blocks.is_empty() {
            return None;
        }
        let count = blocks.len();
        let mut some = blocks;
        if !store_all {
            some.truncate(MAX_LISTED_CORRUPT_BLOCKS);
        }
        Some(Self { count, some })
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VerifyOpts {
    /// `WALG_VERIFY_PAGE_CHECKSUMS_RETRY`: re-read mismatched pages to rule out torn reads
    pub retry: bool,
    /// `--store-all-corrupt` / `WALG_STORE_ALL_CORRUPT_BLOCKS`
    pub store_all: bool,
}

/// PG `pg_checksum_page`. Page must be BLCKSZ bytes
pub(crate) fn checksum_page(page: &[u8], blkno: u32) -> u16 {
    let mut sums = BASE_OFFSETS;
    for (i, row) in page.as_chunks::<{ 4 * N_SUMS }>().0.iter().enumerate() {
        let mut words = [0u32; N_SUMS];
        for (w, b) in words.iter_mut().zip(row.as_chunks::<4>().0) {
            *w = u32::from_le_bytes(*b);
        }
        // pd_checksum is low half of word 2, counted as zero
        if i == 0 {
            words[2] &= 0xFFFF_0000;
        }
        for (sum, w) in sums.iter_mut().zip(words) {
            *sum = mix(*sum, w);
        }
    }
    let folded = sums.iter().fold(0, |acc, &sum| acc ^ mix(mix(sum, 0), 0));
    ((folded ^ blkno) % 65535 + 1) as u16
}

fn mix(sum: u32, v: u32) -> u32 {
    let t = sum ^ v;
    t.wrapping_mul(FNV_PRIME) ^ (t >> 17)
}

fn stored_checksum(page: &[u8]) -> u16 {
    u16::from_le_bytes([page[8], page[9]])
}

/// Content hash ignoring pd_checksum, to tell a rewritten page from a stable one
fn content_hash(page: &[u8]) -> u64 {
    let mut h = DefaultHasher::new();
    h.write(&page[..8]);
    h.write(&page[10..]);
    h.finish()
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Suspect {
    /// block number within this segment file
    pub block: u32,
    pub expected: u16,
    pub actual: u16,
    hash: u64,
}

/// Checks every whole page fed to it, in file order from block 0
#[derive(Debug, Default)]
pub(crate) struct PageChecker {
    opts: VerifyOpts,
    first_block: u32,
    next_block: u32,
    carry: Vec<u8>,
    pub suspects: Vec<Suspect>,
    pub invalid_headers: u32,
}

impl PageChecker {
    /// None unless `tar_path` is a relation segment wal-g would validate
    pub(crate) fn for_file(tar_path: &str, size: u64, opts: VerifyOpts) -> Option<Self> {
        if size == 0 || !is_paged_path(tar_path) {
            return None;
        }
        if !size.is_multiple_of(PG_PAGE_SIZE) {
            tracing::warn!(
                target: "backup_push",
                "{tar_path}: size {size} is not a multiple of {PG_PAGE_SIZE}, copying without checksum validation",
            );
            return None;
        }
        let seg = get_rel_file_id_from(tar_path).ok()?;
        Some(Self {
            opts,
            first_block: seg * BLOCKS_IN_REL_FILE,
            ..Self::default()
        })
    }

    pub(crate) fn feed(&mut self, mut data: &[u8]) {
        if !self.carry.is_empty() {
            let take = (PAGE - self.carry.len()).min(data.len());
            self.carry.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.carry.len() < PAGE {
                return;
            }
            let page = std::mem::take(&mut self.carry);
            self.check(&page);
            self.carry = page;
            self.carry.clear();
        }
        let (pages, rest) = data.as_chunks::<PAGE>();
        for page in pages {
            self.check(page);
        }
        self.carry.extend_from_slice(rest);
    }

    /// wal-g `isPageCorrupted`: skip new pages, invalid headers & unset checksums
    fn check(&mut self, page: &[u8]) {
        let block = self.next_block;
        self.next_block += 1;
        if page_is_new(page) {
            return;
        }
        if !page_is_valid(page) {
            self.invalid_headers += 1;
            return;
        }
        let expected = stored_checksum(page);
        if expected == 0 {
            return;
        }
        let actual = checksum_page(page, self.first_block + block);
        if actual != expected {
            self.suspects.push(Suspect {
                block,
                expected,
                actual,
                hash: content_hash(page),
            });
        }
    }

    /// Log findings and build metadata. With `opts.retry`, drop suspects whose
    /// page changed or vanished on re-read: a torn read of a page PG was writing,
    /// which WAL replay restores from a full page image
    pub(crate) async fn finish(
        self,
        abs: &Path,
        tar_path: &str,
    ) -> Result<Option<CorruptBlocksInfo>> {
        if self.invalid_headers > 0 {
            tracing::warn!(
                target: "backup_push",
                "{tar_path}: {} page(s) with invalid header, checksums not verified",
                self.invalid_headers,
            );
        }
        let mut suspects = self.suspects;
        if self.opts.retry && !suspects.is_empty() {
            let path = abs.to_path_buf();
            suspects = tokio::task::spawn_blocking(move || still_corrupt(&path, suspects))
                .await
                .context("join page re-read")?;
        }
        for s in &suspects {
            tracing::warn!(
                target: "backup_push",
                "corruption found in {tar_path}/[{}], expected {:x}, found {:x}",
                s.block,
                s.expected,
                s.actual,
            );
        }
        let blocks = suspects.iter().map(|s| s.block).collect();
        Ok(CorruptBlocksInfo::new(blocks, self.opts.store_all))
    }
}

/// wal-g `shouldSkipCorruption`. Keep verdict when re-read cannot decide
fn still_corrupt(path: &Path, mut suspects: Vec<Suspect>) -> Vec<Suspect> {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        // relation dropped, recovery drops it again
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => {
            tracing::warn!(target: "backup_push", "cannot reopen {}: {e}", path.display());
            return suspects;
        }
    };
    let mut buf = vec![0u8; PAGE];
    suspects.retain(|s| {
        let keep = match read_full_at(&file, &mut buf, s.block as u64 * PG_PAGE_SIZE) {
            Err(e) => {
                tracing::warn!(
                    target: "backup_push",
                    "cannot re-read {}/[{}]: {e}",
                    path.display(),
                    s.block,
                );
                true
            }
            // truncated, recovery truncates again
            Ok(0) => false,
            // neither rewritten nor truncated
            Ok(n) if n < PAGE => true,
            Ok(_) => content_hash(&buf) == s.hash,
        };
        if !keep {
            tracing::info!(
                target: "backup_push",
                "checksum mismatch in {}/[{}] ignored, page changed or removed on re-read",
                path.display(),
                s.block,
            );
        }
        keep
    });
    suspects
}

fn read_full_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match file.read_at(&mut buf[n..], offset + n as u64) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// Feeds each byte `inner` yields to `checker` once, passing bytes through unchanged
pub(crate) struct VerifyingReader<R> {
    inner: R,
    pub checker: Option<PageChecker>,
    /// bytes at front of inner's current buffer already fed
    fed: usize,
}

impl<R> VerifyingReader<R> {
    pub(crate) fn new(inner: R, checker: Option<PageChecker>) -> Self {
        Self {
            inner,
            checker,
            fed: 0,
        }
    }
}

impl<R: AsyncBufRead + Unpin> AsyncBufRead for VerifyingReader<R> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<&[u8]>> {
        let Self {
            inner,
            checker,
            fed,
        } = self.get_mut();
        let buf = ready!(Pin::new(inner).poll_fill_buf(cx))?;
        if let Some(c) = checker
            && buf.len() > *fed
        {
            c.feed(&buf[*fed..]);
            *fed = buf.len();
        }
        Poll::Ready(Ok(buf))
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let me = self.get_mut();
        me.fed = me.fed.saturating_sub(amt);
        Pin::new(&mut me.inner).consume(amt);
    }
}

impl<R: AsyncBufRead + Unpin> AsyncRead for VerifyingReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        poll_read_via_fill_buf(self, cx, out)
    }
}

/// Valid header page carrying its correct checksum for `blkno`
#[cfg(test)]
pub(crate) fn valid_page(blkno: u32, fill: u8) -> Vec<u8> {
    let mut p = vec![fill; PAGE];
    p[..8].copy_from_slice(&[0, 0, 0, 0, 0x28, 0, 0, 1]);
    p[10..20].copy_from_slice(&[0, 0, 24, 0, 0, 0x20, 0, 0x20, 4, 0x20]);
    let sum = checksum_page(&p, blkno);
    p[8..10].copy_from_slice(&sum.to_le_bytes());
    p
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    const OPTS: VerifyOpts = VerifyOpts {
        retry: true,
        store_all: false,
    };

    /// Byte pattern hashed by PG 18 `checksum_impl.h` for reference vectors
    fn pattern_page() -> Vec<u8> {
        (0..PAGE).map(|i| (i * 31 + 7) as u8).collect()
    }

    fn corrupt(p: &mut [u8]) {
        p[4000] ^= 0xFF;
    }

    #[test]
    fn checksum_matches_postgres() {
        let p = pattern_page();
        assert_eq!(checksum_page(&p, 0), 51176);
        assert_eq!(checksum_page(&p, BLOCKS_IN_REL_FILE + 5), 51183);
    }

    #[test]
    fn checksum_ignores_stored_value() {
        let mut p = pattern_page();
        let sum = checksum_page(&p, 3);
        p[8..10].copy_from_slice(&[0, 0]);
        assert_eq!(checksum_page(&p, 3), sum);
    }

    #[test]
    fn for_file_selects_relation_segments() {
        assert!(PageChecker::for_file("base/1/1234", 0, OPTS).is_none());
        assert!(PageChecker::for_file("base/1/PG_VERSION", 8192, OPTS).is_none());
        assert!(PageChecker::for_file("base/1/1234_fsm", 8192, OPTS).is_none());
        assert!(PageChecker::for_file("base/1/1234", 100, OPTS).is_none());
        let c = PageChecker::for_file("pg_tblspc/16400/PG_18/1/1234.2", 8192, OPTS).unwrap();
        assert_eq!(c.first_block, 2 * BLOCKS_IN_REL_FILE);
    }

    #[test]
    fn feed_checks_pages_split_across_reads() {
        let mut bad = valid_page(1, 0x11);
        corrupt(&mut bad);
        let mut file = valid_page(0, 0x22);
        file.extend(&bad);
        file.extend(vec![0u8; PAGE]);
        let mut unset = valid_page(3, 0x33);
        unset[8..10].copy_from_slice(&[0, 0]);
        file.extend(&unset);
        let mut torn_header = valid_page(4, 0x44);
        torn_header[12] = 0;
        file.extend(&torn_header);

        let mut c = PageChecker::for_file("base/1/1234", file.len() as u64, OPTS).unwrap();
        for piece in file.chunks(3000) {
            c.feed(piece);
        }
        assert_eq!(c.next_block, 5);
        assert_eq!(c.invalid_headers, 1);
        assert_eq!(c.suspects.len(), 1);
        assert_eq!(c.suspects[0].block, 1);
        assert_eq!(c.suspects[0].expected, stored_checksum(&bad));
    }

    #[test]
    fn segment_offset_feeds_block_number() {
        let page = valid_page(BLOCKS_IN_REL_FILE, 0x55);
        let mut seg1 = PageChecker::for_file("base/1/1234.1", 8192, OPTS).unwrap();
        seg1.feed(&page);
        assert!(seg1.suspects.is_empty());
        let mut seg0 = PageChecker::for_file("base/1/1234", 8192, OPTS).unwrap();
        seg0.feed(&page);
        assert_eq!(seg0.suspects.len(), 1);
    }

    #[test]
    fn corrupt_info_caps_listed_blocks() {
        assert_eq!(CorruptBlocksInfo::new(Vec::new(), false), None);
        let all: Vec<u32> = (0..15).collect();
        let capped = CorruptBlocksInfo::new(all.clone(), false).unwrap();
        assert_eq!((capped.count, capped.some.len()), (15, 10));
        let full = CorruptBlocksInfo::new(all.clone(), true).unwrap();
        assert_eq!(full.some, all);
        let j = serde_json::to_string(&capped).unwrap();
        assert!(
            j.starts_with(r#"{"CorruptBlocksCount":15,"SomeCorruptBlocks":[0,"#),
            "{j}"
        );
    }

    async fn verify(path: &Path, file: &[u8], opts: VerifyOpts) -> Option<CorruptBlocksInfo> {
        let checker = PageChecker::for_file("base/1/1234", file.len() as u64, opts);
        let mut r = VerifyingReader::new(tokio::io::BufReader::with_capacity(5000, file), checker);
        let mut out = Vec::new();
        r.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, file);
        r.checker
            .unwrap()
            .finish(path, "base/1/1234")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn retry_keeps_stable_corruption_only() {
        crate::pg::backup::test_fixtures::trace_all();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1234");
        let mut file = Vec::new();
        for b in 0..4 {
            let mut p = valid_page(b, b as u8 + 1);
            corrupt(&mut p);
            file.extend(p);
        }
        let mut torn_header = valid_page(4, 5);
        torn_header[12] = 0;
        file.extend(torn_header);
        // on disk: block 0 unchanged, 1 rewritten, 2 cut mid-page, 3 gone
        let mut disk = file[..PAGE * 2 + 100].to_vec();
        disk[PAGE + 50] ^= 1;
        std::fs::write(&path, &disk).unwrap();

        let got = verify(&path, &file, OPTS).await.unwrap();
        assert_eq!(got.some, [0, 2]);
        let no_retry = VerifyOpts {
            retry: false,
            ..OPTS
        };
        assert_eq!(verify(&path, &file, no_retry).await.unwrap().count, 4);

        std::fs::remove_file(&path).unwrap();
        assert_eq!(verify(&path, &file, OPTS).await, None);
        // unreadable path keeps verdict
        std::fs::create_dir(&path).unwrap();
        assert_eq!(verify(&path, &file, OPTS).await.unwrap().count, 4);
        let under_file = dir.path().join("plain");
        std::fs::write(&under_file, b"").unwrap();
        let under_file = under_file.join("1234");
        assert_eq!(verify(&under_file, &file, OPTS).await.unwrap().count, 4);
    }

    #[tokio::test]
    async fn reader_without_checker_passes_through() {
        let mut r = VerifyingReader::new(&b"abc"[..], None);
        let mut out = Vec::new();
        r.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"abc");
    }
}
