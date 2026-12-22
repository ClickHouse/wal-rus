//! XLOG record parser. Port of wal-g internal/walparser
//!
//! Parses pg WAL files to extract (RelFileNode, BlockNumber) of every
//! page-modifying record. Used by delta backups (Phase C) to know which
//! blocks of which relfiles changed between two LSNs
//!
//! On-disk binary format documented in postgres
//! src/include/access/xlogrecord.h & xlog_internal.h. Requires PostgreSQL 15+
//!
//! Layout
//! - `types` — primitive Oids, RelFileNode, BlockLocation, record / page /
//!   block headers + their flag predicates
//! - `parse` — synchronous binary readers for those headers + records
//! - `state` — `WalParser` which threads continuation records across page
//!   boundaries (a single XLogRecord can span 2+ pages)
//!
//! Page size assumed 8 KiB (`BLOCK_SIZE`). Non-default WAL/block sizes are
//! unsupported & match wal-g's behavior
//!
//! Use slice-based parsers and `walk_segment_locations` in `no_std` builds
//! with `alloc`. Enable `std` (on by default) for `WalParser::save`,
//! `WalParser::load`, `extract_locations_from_wal_file`, and delta location
//! list writers.

#![cfg_attr(not(any(feature = "std", test)), no_std)]

extern crate alloc;

mod parse;
mod state;
mod types;

pub use parse::{
    ExtractError, ParseError, extract_block_locations, parse_record_from_bytes,
    read_xlog_record_header,
};
pub use state::{
    ParsePageError, SegmentBoundary, WalParser, walk_segment_block_headers, walk_segment_locations,
};
#[cfg(feature = "std")]
pub use state::{extract_locations_from_wal_file, write_location_tuples, write_locations_to};
pub use types::{
    BKP_BLOCK_HAS_IMAGE, BKP_IMAGE_COMPRESS_LZ4, BKP_IMAGE_COMPRESS_MASK, BKP_IMAGE_COMPRESS_PGLZ,
    BKP_IMAGE_COMPRESS_ZSTD, BKP_IMAGE_HAS_HOLE, BLOCK_SIZE, BlockLocation, FpiCompressionMethod,
    Oid, RelFileNode, RmId, TimeLineId, WAL_PAGE_SIZE, X_LOG_RECORD_ALIGNMENT,
    X_LOG_RECORD_HEADER_SIZE, X_LOG_SWITCH, XLP_FIRST_IS_CONT_RECORD, XLP_LONG_HEADER,
    XLP_PAGE_MAGIC_PG15, XLR_BLOCK_ID_DATA_LONG, XLR_BLOCK_ID_DATA_SHORT, XLR_INFO_MASK, XLogPage,
    XLogPageHeader, XLogRecord, XLogRecordBlock, XLogRecordBlockHeader, XLogRecordBlockImageHeader,
    XLogRecordHeader, XLogRecordPtr,
};
