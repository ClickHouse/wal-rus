//! Base backup objects: storage layout, name parsing, sentinel & metadata DTOs
//!
//! Wire format mirrors wal-g so walrus and wal-g can share buckets

use std::collections::HashMap;
use std::num::NonZeroU64;

use anyhow::{Context, Result, anyhow};
use futures::StreamExt;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::pg::parse_hex;
use crate::storage::DynStorage;
use crate::time::Timestamp;

pub mod copy;
pub mod delete;
#[cfg(feature = "backup")]
pub mod delta;
#[cfg(all(feature = "backup", target_os = "linux"))]
pub mod direct_read;
#[cfg(feature = "backup")]
pub mod fetch;
#[cfg(feature = "backup")]
pub mod fs_push;
pub mod increment;
pub mod list;
#[cfg(feature = "backup")]
pub mod page_verify;
#[cfg(feature = "backup")]
pub mod push;
#[cfg(feature = "backup")]
mod push_common;
pub mod show;
#[cfg(feature = "backup")]
pub mod tar_streamer;
#[cfg(feature = "backup")]
pub mod tarball;
#[cfg(all(test, feature = "backup"))]
mod test_pg;
pub mod wal_delta;

pub const SENTINEL_SUFFIX: &str = "_backup_stop_sentinel.json";
pub const METADATA_FILENAME: &str = "metadata.json";
pub const FILES_METADATA_FILENAME: &str = "files_metadata.json";
pub const TAR_PARTITIONS: &str = "tar_partitions";
pub const PG_CONTROL_TARNAME: &str = "pg_control.tar";
pub const BACKUP_NAME_PREFIX: &str = "base_";
pub const LATEST: &str = "LATEST";
pub const METADATA_DATETIME_FORMAT: &str = "%Y-%m-%dT%H:%M:%S.%fZ";

/// Storage path of the sentinel JSON for `name`
pub fn sentinel_key(name: &str) -> String {
    format!(
        "{}/{}{}",
        crate::pg::BASEBACKUP_FOLDER,
        name,
        SENTINEL_SUFFIX
    )
}

pub fn metadata_key(name: &str) -> String {
    format!(
        "{}/{}/{}",
        crate::pg::BASEBACKUP_FOLDER,
        name,
        METADATA_FILENAME
    )
}

pub fn files_metadata_key(name: &str) -> String {
    format!(
        "{}/{}/{}",
        crate::pg::BASEBACKUP_FOLDER,
        name,
        FILES_METADATA_FILENAME
    )
}

pub fn tar_partitions_prefix(name: &str) -> String {
    format!(
        "{}/{}/{}",
        crate::pg::BASEBACKUP_FOLDER,
        name,
        TAR_PARTITIONS
    )
}

pub fn tar_part_key(name: &str, file_no: u32, ext: &str) -> String {
    let base = format!("part_{:03}.tar", file_no);
    if ext.is_empty() {
        format!(
            "{}/{}/{}/{}",
            crate::pg::BASEBACKUP_FOLDER,
            name,
            TAR_PARTITIONS,
            base
        )
    } else {
        format!(
            "{}/{}/{}/{}.{}",
            crate::pg::BASEBACKUP_FOLDER,
            name,
            TAR_PARTITIONS,
            base,
            ext
        )
    }
}

/// `base_TTTTTTTTLLLLLLLLSSSSSSSS` from start LSN, using xlog_internal.h math
pub fn format_backup_name(timeline: u32, start_lsn: u64, seg_size: u64) -> String {
    assert!(seg_size > 0 && seg_size.is_power_of_two());
    let seg = crate::pg::wal::segment::SegmentName::from_lsn(timeline, start_lsn, seg_size);
    format!("{BACKUP_NAME_PREFIX}{}", seg.format())
}

/// Inverse of [`format_backup_name`]: parse the timeline ID from the first
/// 8 hex chars after the `base_` prefix. Returns `None` when the name lacks
/// the prefix, is too short, or contains non-hex digits.
pub fn parse_timeline_from_backup_name(name: &str) -> Option<u32> {
    let rest = name.strip_prefix(BACKUP_NAME_PREFIX)?;
    Some(parse_hex(rest.as_bytes().get(..8)?, 8)? as u32)
}

/// Parse `0/1A2B3C4D` (postgres pg_lsn text form) into u64.
/// Strict per pg_lsn_in_internal: 1..=8 hex digits per component, no sign
pub fn parse_pg_lsn(s: &str) -> Result<u64> {
    let s = s.trim();
    let (hi, lo) = s
        .split_once('/')
        .and_then(|(hi, lo)| parse_hex(hi.as_bytes(), 8).zip(parse_hex(lo.as_bytes(), 8)))
        .ok_or_else(|| anyhow!("bad LSN format: {s}"))?;
    Ok((hi << 32) | lo)
}

/// Canonical postgres LSN rendering `hi/lo` in uppercase hex. Returns a
/// `Display` adapter so callers format in place without allocating; use
/// `.to_string()` when an owned `String` is required
pub fn format_pg_lsn(lsn: u64) -> impl std::fmt::Display {
    struct PgLsn(u64);
    impl std::fmt::Display for PgLsn {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{:X}/{:X}", self.0 >> 32, self.0 as u32)
        }
    }
    PgLsn(lsn)
}

/// Match `base_<24hex>` and optional `_D_<24hex>` delta and `_<8hex>` LSN
pub fn looks_like_backup_name(s: &str) -> bool {
    s.strip_prefix(BACKUP_NAME_PREFIX)
        .and_then(|rest| rest.as_bytes().get(..24))
        .is_some_and(|w| w.iter().all(u8::is_ascii_hexdigit))
}

/// Strip wal-g sentinel suffix to recover backup name
pub fn name_from_sentinel_key(key: &str) -> Option<&str> {
    let bare = key.rsplit('/').next().unwrap_or(key);
    bare.strip_suffix(SENTINEL_SUFFIX)
}

/// Extract the leftmost backup name from an object key under the basebackups
/// prefix. Mirrors wal-g's `utility.StripLeftmostBackupName`:
/// split on `/`, take the first segment, drop the `_backup*` sentinel suffix
///
/// `basebackups_005/base_X_backup_stop_sentinel.json` -> `Some("base_X")`
/// `basebackups_005/base_X/tar_partitions/part_001.tar.zst` -> `Some("base_X")`
/// `basebackups_005/base_X_D_Y/files_metadata.json` -> `Some("base_X_D_Y")`
pub fn strip_leftmost_backup_name(key: &str) -> Option<&str> {
    let prefix = format!("{}/", crate::pg::BASEBACKUP_FOLDER);
    let rel = key.strip_prefix(&prefix).unwrap_or(key);
    let rel = rel.trim_start_matches('/');
    let first = rel.split('/').next()?;
    // Drop sentinel & metadata suffixes that share `_backup` (sentinel,
    // backup_log, etc). Delta backup names contain `_D_` which doesn't match
    let stripped = first.split("_backup").next().unwrap_or(first);
    if stripped.is_empty() {
        None
    } else {
        Some(stripped)
    }
}

/// Fetch `key` from `storage` and deserialize as JSON into `T`. `buf_hint` is
/// the initial allocation for the in-memory buffer (callers know the rough
/// blob size). Error chain: `get {key}` → underlying read error → `parse {key}`
pub(crate) async fn load_json<T: serde::de::DeserializeOwned>(
    storage: &crate::storage::DynStorage,
    key: &str,
    buf_hint: usize,
) -> Result<T> {
    use tokio::io::AsyncReadExt;
    let mut r = storage
        .get(key)
        .await
        .with_context(|| format!("get {key}"))?;
    let mut buf = Vec::with_capacity(buf_hint);
    r.read_to_end(&mut buf).await?;
    serde_json::from_slice(&buf).with_context(|| format!("parse {key}"))
}

/// Resolve `LATEST` to the newest backup by sentinel mtime; other names pass
/// through unchanged
pub async fn resolve_name(storage: &DynStorage, name: &str) -> Result<String> {
    if name != LATEST {
        return Ok(name.to_string());
    }
    let prefix = format!("{}/", crate::pg::BASEBACKUP_FOLDER);
    let mut stream = storage.list(&prefix).await?;
    let mut latest: Option<(crate::time::Timestamp, String)> = None;
    while let Some(item) = stream.next().await {
        let obj = item?;
        let Some(n) = name_from_sentinel_key(&obj.key) else {
            continue;
        };
        let mtime = obj
            .last_modified
            .unwrap_or_else(crate::time::Timestamp::now);
        match &latest {
            Some((t, _)) if *t >= mtime => {}
            _ => latest = Some((mtime, n.to_string())),
        }
    }
    latest
        .map(|(_, n)| n)
        .ok_or_else(|| anyhow!("no backups found"))
}

pub async fn fetch_sentinel(storage: &DynStorage, name: &str) -> Result<BackupSentinelDtoV2> {
    load_json(storage, &sentinel_key(name), 4096).await
}

/// Tablespace map mirrored from wal-g `TablespaceSpec`. JSON shape:
/// ```json
/// {
///   "base_prefix": "/var/lib/pg/16/main",
///   "tablespaces": ["16384", "16385"],
///   "16384": {"loc": "/srv/tblspc/a", "link": "pg_tblspc/16384"},
///   "16385": {"loc": "/srv/tblspc/b", "link": "pg_tblspc/16385"}
/// }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TablespaceSpec {
    pub base_prefix: String,
    pub tablespace_names: Vec<String>,
    pub locations: HashMap<String, TablespaceLocation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablespaceLocation {
    #[serde(rename = "loc")]
    pub location: String,
    #[serde(rename = "link")]
    pub symlink: String,
}

impl TablespaceSpec {
    pub fn new(base_prefix: impl Into<String>) -> Self {
        Self {
            base_prefix: base_prefix.into(),
            tablespace_names: Vec::new(),
            locations: HashMap::new(),
        }
    }

    pub fn add(&mut self, oid: u32, location: impl Into<String>) {
        let name = oid.to_string();
        let loc = TablespaceLocation {
            location: location.into(),
            symlink: format!("pg_tblspc/{name}"),
        };
        if !self.tablespace_names.iter().any(|n| n == &name) {
            self.tablespace_names.push(name.clone());
        }
        self.locations.insert(name, loc);
    }

    pub fn is_empty(&self) -> bool {
        self.tablespace_names.is_empty()
    }
}

impl Serialize for TablespaceSpec {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut m = s.serialize_map(Some(2 + self.locations.len()))?;
        m.serialize_entry("base_prefix", &self.base_prefix)?;
        m.serialize_entry("tablespaces", &self.tablespace_names)?;
        for (k, v) in &self.locations {
            m.serialize_entry(k, v)?;
        }
        m.end()
    }
}

impl<'de> Deserialize<'de> for TablespaceSpec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let mut raw: serde_json::Map<String, serde_json::Value> = Deserialize::deserialize(d)?;
        let base_prefix = raw
            .remove("base_prefix")
            .and_then(|v| v.as_str().map(|s| s.to_string()))
            .ok_or_else(|| serde::de::Error::missing_field("base_prefix"))?;
        let names: Vec<String> = match raw.remove("tablespaces") {
            Some(v) => serde_json::from_value(v).map_err(serde::de::Error::custom)?,
            None => Vec::new(),
        };
        let mut locations = HashMap::new();
        for name in &names {
            if let Some(v) = raw.remove(name) {
                let loc: TablespaceLocation =
                    serde_json::from_value(v).map_err(serde::de::Error::custom)?;
                locations.insert(name.clone(), loc);
            }
        }
        Ok(TablespaceSpec {
            base_prefix,
            tablespace_names: names,
            locations,
        })
    }
}

/// Sidecar emitted under `<backup>/files_metadata.json`. Mirrors wal-g's
/// `FilesMetadataDto` field-for-field
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FilesMetadataDto {
    #[serde(rename = "Files", default, skip_serializing_if = "HashMap::is_empty")]
    pub files: HashMap<String, FileDescription>,
    #[serde(
        rename = "TarFileSets",
        default,
        skip_serializing_if = "HashMap::is_empty"
    )]
    pub tar_file_sets: HashMap<String, Vec<String>>,
    #[serde(
        rename = "DatabasesByNames",
        default,
        skip_serializing_if = "HashMap::is_empty"
    )]
    pub databases_by_names: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FileDescription {
    #[serde(rename = "IsIncremented", default)]
    pub is_incremented: bool,
    #[serde(rename = "IsSkipped", default)]
    pub is_skipped: bool,
    #[serde(rename = "MTime")]
    pub mtime: Timestamp,
    #[serde(rename = "UpdatesCount", default)]
    pub updates_count: u64,
    #[serde(
        rename = "CorruptBlocks",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub corrupt_blocks: Option<CorruptBlocksInfo>,
}

/// wal-g `CorruptBlocksInfo` in files_metadata.json
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CorruptBlocksInfo {
    #[serde(rename = "CorruptBlocksCount")]
    pub count: usize,
    #[serde(rename = "SomeCorruptBlocks", default)]
    pub some: Vec<u32>,
}

/// Sentinel: subset of wal-g BackupSentinelDto. Skips delta-backup fields we do not produce
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BackupSentinelDto {
    #[serde(rename = "LSN", default, with = "lsn_opt")]
    pub backup_start_lsn: Option<NonZeroU64>,
    #[serde(
        rename = "DeltaLSN",
        default,
        with = "lsn_opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub increment_from_lsn: Option<NonZeroU64>,
    #[serde(rename = "DeltaFrom", default, skip_serializing_if = "Option::is_none")]
    pub increment_from: Option<String>,
    #[serde(
        rename = "DeltaFullName",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub increment_full_name: Option<String>,
    #[serde(
        rename = "DeltaCount",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub increment_count: Option<i32>,
    /// Wire format of this backup's increment files. Omitted (= `Wi1`) for
    /// full backups & wal-g-compatible `wi1` deltas; present only for native.
    /// Absent on read defaults to `Wi1` (wal-g & pre-field walrus sentinels)
    #[serde(
        rename = "IncrementFormat",
        default,
        skip_serializing_if = "is_default"
    )]
    pub increment_format: increment::Format,

    #[serde(rename = "PgVersion", default)]
    pub pg_version: i32,
    #[serde(rename = "FinishLSN", default, with = "lsn_opt")]
    pub backup_finish_lsn: Option<NonZeroU64>,
    #[serde(
        rename = "SystemIdentifier",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub system_identifier: Option<u64>,

    #[serde(rename = "UncompressedSize")]
    pub uncompressed_size: i64,
    #[serde(rename = "CompressedSize")]
    pub compressed_size: i64,
    #[serde(
        rename = "DataCatalogSize",
        default,
        skip_serializing_if = "is_zero_i64"
    )]
    pub data_catalog_size: i64,

    #[serde(rename = "UserData", default, skip_serializing_if = "Option::is_none")]
    pub user_data: Option<serde_json::Value>,

    #[serde(
        rename = "FilesMetadataDisabled",
        default,
        skip_serializing_if = "is_false"
    )]
    pub files_metadata_disabled: bool,

    #[serde(rename = "Spec", default, skip_serializing_if = "Option::is_none")]
    pub tablespace_spec: Option<TablespaceSpec>,

    #[serde(rename = "ChkpNum", default)]
    pub backup_start_chkp_num: Option<u32>,
    #[serde(
        rename = "DeltaChkpNum",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub increment_from_chkp_num: Option<u32>,
}

/// Extended metadata file emitted alongside sentinel
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtendedMetadataDto {
    pub start_time: Timestamp,
    pub finish_time: Timestamp,
    pub date_fmt: String,
    pub hostname: String,
    pub data_dir: String,
    pub pg_version: i32,
    pub start_lsn: u64,
    pub finish_lsn: u64,
    pub is_permanent: bool,
    #[serde(default)]
    pub system_identifier: Option<u64>,
    pub uncompressed_size: i64,
    pub compressed_size: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_data: Option<serde_json::Value>,
}

/// V2 sentinel union — wal-g writes this form into the sentinel file. Restoring
/// tools accept both V1 and V2 by ignoring extra fields
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupSentinelDtoV2 {
    #[serde(flatten)]
    pub sentinel: BackupSentinelDto,
    #[serde(rename = "Version")]
    pub version: i32,
    #[serde(rename = "StartTime")]
    pub start_time: Timestamp,
    #[serde(rename = "FinishTime")]
    pub finish_time: Timestamp,
    #[serde(rename = "DateFmt")]
    pub date_fmt: String,
    #[serde(rename = "Hostname")]
    pub hostname: String,
    #[serde(rename = "DataDir")]
    pub data_dir: String,
    #[serde(rename = "IsPermanent")]
    pub is_permanent: bool,
}

impl Default for BackupSentinelDtoV2 {
    /// Epoch timestamps + empty host/dir; `version` 2 and the standard date
    /// format. Tests override only the fields under test via struct-update
    fn default() -> Self {
        Self {
            sentinel: BackupSentinelDto::default(),
            version: 2,
            start_time: Timestamp::EPOCH,
            finish_time: Timestamp::EPOCH,
            date_fmt: METADATA_DATETIME_FORMAT.into(),
            hostname: String::new(),
            data_dir: String::new(),
            is_permanent: false,
        }
    }
}

/// Shared fixture builders for the `file://`-backed backup/wal command tests
/// (list, show, wal-verify). Seeds a temp FsStorage with sentinels, files-
/// metadata sidecars and WAL segments in the wal-g object layout
#[cfg(test)]
pub(crate) mod test_fixtures {
    use super::*;
    use crate::storage::{
        AsyncReader, CopySource, DynStorage, ObjectStream, Result as StorageResult, StorageError,
        fs::FsStorage,
    };
    use std::sync::Arc;

    pub(crate) fn fs_store(dir: &std::path::Path) -> DynStorage {
        Arc::new(FsStorage::new(dir).unwrap())
    }

    fn reader(bytes: Vec<u8>) -> AsyncReader {
        Box::pin(std::io::Cursor::new(bytes))
    }

    pub(crate) async fn put_bytes(s: &DynStorage, key: &str, bytes: Vec<u8>) {
        let len = bytes.len() as u64;
        s.put(key, reader(bytes), Some(len)).await.unwrap();
    }

    pub(crate) async fn put_sentinel(s: &DynStorage, name: &str, sentinel: &BackupSentinelDtoV2) {
        put_bytes(
            s,
            &sentinel_key(name),
            serde_json::to_vec(sentinel).unwrap(),
        )
        .await;
    }

    pub(crate) async fn put_files_metadata(s: &DynStorage, name: &str, fm: &FilesMetadataDto) {
        put_bytes(
            s,
            &files_metadata_key(name),
            serde_json::to_vec(fm).unwrap(),
        )
        .await;
    }

    pub(crate) async fn put_wal_segment(s: &DynStorage, seg: &str) {
        put_bytes(s, &format!("{}/{seg}", crate::pg::WAL_FOLDER), Vec::new()).await;
    }

    /// 16 MiB-aligned start LSN for segment `seg_no` on log 0
    pub(crate) fn lsn_for_seg(seg_no: u64) -> u64 {
        seg_no * 16 * 1024 * 1024
    }

    /// 8 KiB WAL page holding one heap record that references a single block
    /// (`base/16384/16385` block `block`), rest zero-padded. No FPI, no
    /// cross-page tail, so a per-segment parser sees exactly one in-segment
    /// record and leaves no trailing head
    #[cfg(feature = "backup")]
    pub(crate) fn one_record_segment(block: u32) -> Vec<u8> {
        use crate::pg::walparser::{
            RmId, WAL_PAGE_SIZE, X_LOG_RECORD_HEADER_SIZE, XLP_LONG_HEADER, XLP_PAGE_MAGIC_PG15,
        };
        let mut body = Vec::new();
        body.push(0u8); // block id 0
        body.push(0u8); // fork_flags: no data, no image
        body.extend_from_slice(&0u16.to_le_bytes()); // data_length
        body.extend_from_slice(&1663u32.to_le_bytes()); // spc
        body.extend_from_slice(&16384u32.to_le_bytes()); // db
        body.extend_from_slice(&16385u32.to_le_bytes()); // rel
        body.extend_from_slice(&block.to_le_bytes());

        let total = X_LOG_RECORD_HEADER_SIZE + body.len();
        let mut rec = Vec::new();
        rec.extend_from_slice(&(total as u32).to_le_bytes()); // total_record_length
        rec.extend_from_slice(&0u32.to_le_bytes()); // xact
        rec.extend_from_slice(&0u64.to_le_bytes()); // prev
        rec.push(0u8); // info
        rec.push(RmId::Heap as u8); // rmid
        rec.push(0u8); // pad
        rec.push(0u8); // pad
        rec.extend_from_slice(&0u32.to_le_bytes()); // crc
        rec.extend_from_slice(&body);

        let mut page = Vec::with_capacity(WAL_PAGE_SIZE as usize);
        page.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page.extend_from_slice(&XLP_LONG_HEADER.to_le_bytes());
        page.extend_from_slice(&1u32.to_le_bytes()); // timeline
        page.extend_from_slice(&0u64.to_le_bytes()); // page_address
        page.extend_from_slice(&0u32.to_le_bytes()); // remaining_data_len
        page.extend_from_slice(&12345u64.to_le_bytes()); // sysid
        page.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes()); // seg_size
        page.extend_from_slice(&8192u32.to_le_bytes()); // xlog_block_size
        page.extend_from_slice(&[0u8; 4]); // align 36 → 40
        page.extend_from_slice(&rec);
        page.resize(WAL_PAGE_SIZE as usize, 0);
        page
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Op {
        Put,
        Get,
        Exists,
        List,
        /// `list` opens, then yields an error after inner items
        ListItem,
        Delete,
        /// `copy_source` reports no server-side copy support
        CopySource,
        CopyWithin,
    }

    type FailFn = Box<dyn Fn(Op, &str) -> bool + Send + Sync>;

    /// Wrap `inner` and inject errors where `fail(op, key)` returns true.
    pub(crate) struct FaultStore {
        pub inner: DynStorage,
        pub fail: FailFn,
    }

    pub(crate) fn fault_store(
        inner: DynStorage,
        fail: impl Fn(Op, &str) -> bool + Send + Sync + 'static,
    ) -> DynStorage {
        Arc::new(FaultStore {
            inner,
            fail: Box::new(fail),
        })
    }

    fn fault(op: Op, key: &str) -> StorageError {
        StorageError::Transport(format!("injected {op:?} {key}"))
    }

    #[async_trait::async_trait]
    impl crate::storage::Storage for FaultStore {
        fn describe(&self) -> String {
            format!("fault({})", self.inner.describe())
        }
        async fn put(&self, key: &str, body: AsyncReader, hint: Option<u64>) -> StorageResult<()> {
            if (self.fail)(Op::Put, key) {
                return Err(fault(Op::Put, key));
            }
            self.inner.put(key, body, hint).await
        }
        async fn get(&self, key: &str) -> StorageResult<AsyncReader> {
            if (self.fail)(Op::Get, key) {
                return Err(fault(Op::Get, key));
            }
            self.inner.get(key).await
        }
        async fn exists(&self, key: &str) -> StorageResult<bool> {
            if (self.fail)(Op::Exists, key) {
                return Err(fault(Op::Exists, key));
            }
            self.inner.exists(key).await
        }
        async fn list(&self, prefix: &str) -> StorageResult<ObjectStream> {
            if (self.fail)(Op::List, prefix) {
                return Err(fault(Op::List, prefix));
            }
            let inner = self.inner.list(prefix).await?;
            if !(self.fail)(Op::ListItem, prefix) {
                return Ok(inner);
            }
            let tail = futures::stream::once(std::future::ready(Err(fault(Op::ListItem, prefix))));
            Ok(Box::pin(futures::StreamExt::chain(inner, tail)))
        }
        async fn delete(&self, key: &str) -> StorageResult<()> {
            if (self.fail)(Op::Delete, key) {
                return Err(fault(Op::Delete, key));
            }
            self.inner.delete(key).await
        }
        fn copy_source(&self, key: &str) -> Option<CopySource> {
            if (self.fail)(Op::CopySource, key) {
                return None;
            }
            self.inner.copy_source(key)
        }
        async fn copy_within(&self, src: &CopySource, dst_key: &str) -> StorageResult<()> {
            if (self.fail)(Op::CopyWithin, dst_key) {
                return Err(fault(Op::CopyWithin, dst_key));
            }
            self.inner.copy_within(src, dst_key).await
        }
    }

    /// Evaluate log arguments without writing logs. Register two dispatches
    /// because with one, tracing-core uses the first thread's interest.
    pub(crate) fn trace_all() {
        static ALL: std::sync::OnceLock<[tracing::Dispatch; 2]> = std::sync::OnceLock::new();
        ALL.get_or_init(|| {
            [(); 2].map(|()| tracing::Dispatch::new(tracing_subscriber::registry()))
        });
    }
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

/// Serde for LSN fields shared with wal-g: serialize as a plain JSON number,
/// deserialize mapping 0 (InvalidXLogRecPtr) / null / absent -> None so reading
/// foreign metadata never errors on a missing LSN
mod lsn_opt {
    use super::NonZeroU64;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(v: &Option<NonZeroU64>, s: S) -> Result<S::Ok, S::Error> {
        v.map(NonZeroU64::get).serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<NonZeroU64>, D::Error> {
        Ok(Option::<u64>::deserialize(d)?.and_then(NonZeroU64::new))
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    v == &T::default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_backup_name() {
        // 16MB segments, LSN 0/3000000 → segment 3, log_id 0, seg_low 3
        let n = format_backup_name(1, 0x0300_0000, 16 * 1024 * 1024);
        assert_eq!(n, "base_000000010000000000000003");
    }

    #[test]
    fn formats_backup_name_high_logid() {
        // LSN 2/3000000 → log_id 2, seg_low 3
        let lsn = (2u64 << 32) | 0x0300_0000;
        let n = format_backup_name(1, lsn, 16 * 1024 * 1024);
        assert_eq!(n, "base_000000010000000200000003");
    }

    #[test]
    fn parses_lsn() {
        assert_eq!(parse_pg_lsn("0/3000000").unwrap(), 0x0300_0000);
        assert_eq!(
            parse_pg_lsn("2/3000000").unwrap(),
            (2u64 << 32) | 0x0300_0000
        );
        // high word > 10: hex parse must not collapse to decimal
        assert_eq!(parse_pg_lsn("2A/16").unwrap(), (0x2A_u64 << 32) | 0x16);
        assert_eq!(parse_pg_lsn("FF/FF").unwrap(), (0xFF_u64 << 32) | 0xFF);
    }

    #[test]
    fn rejects_malformed_lsn() {
        for s in [
            "",
            "1",
            "/",
            "1/",
            "/1",
            "0x1/0",
            "+1/0",
            "1/+0",
            "-1/0",
            "000000001/0", // 9 digits, pg caps components at 8
            "0/000000001",
            "1FFFFFFFF/0", // hi overflow must not shift into oblivion
            "0/1FFFFFFFF", // lo overflow must not bleed into hi
            "1 /0",
            "0/ 1",
            "g/0",
            "1/2/3",
        ] {
            assert!(parse_pg_lsn(s).is_err(), "{s:?} should be rejected");
        }
    }

    #[test]
    fn backup_name_parsers_reject_sign_and_multibyte() {
        assert_eq!(parse_timeline_from_backup_name("base_+0000001rest"), None);
        // char straddling the 8- and 24-byte windows: must not panic
        assert_eq!(parse_timeline_from_backup_name("base_0000000é0"), None);
        assert!(!looks_like_backup_name(&format!(
            "base_{}é",
            "0".repeat(23)
        )));
    }

    #[test]
    fn formats_lsn_uppercase() {
        assert_eq!(format_pg_lsn(0x0300_0000).to_string(), "0/3000000");
        assert_eq!(format_pg_lsn((2u64 << 32) | 0xab).to_string(), "2/AB");
        // high word > 10 separates hex from decimal: "2A" vs decimal "42"
        assert_eq!(format_pg_lsn((0x2A_u64 << 32) | 0x16).to_string(), "2A/16");
        assert_eq!(format_pg_lsn((0xFF_u64 << 32) | 0xFF).to_string(), "FF/FF");
        assert_eq!(format_pg_lsn(u64::MAX).to_string(), "FFFFFFFF/FFFFFFFF");
    }

    #[test]
    fn lsn_format_parse_round_trip() {
        for lsn in [
            0,
            0x0300_0000,
            (2u64 << 32) | 0xab,
            (0x2A_u64 << 32) | 0x16,
            (0xA_u64 << 32) | 0xDEAD_BEEF,
            u64::MAX,
        ] {
            assert_eq!(parse_pg_lsn(&format_pg_lsn(lsn).to_string()).unwrap(), lsn);
        }
    }

    #[test]
    fn classifies_backup_names() {
        assert!(looks_like_backup_name("base_000000010000000000000003"));
        assert!(looks_like_backup_name(
            "base_000000010000000000000003_D_000000010000000000000001"
        ));
        assert!(!looks_like_backup_name("foo"));
        assert!(!looks_like_backup_name("base_xyz"));
    }

    #[test]
    fn extracts_name_from_sentinel_key() {
        let k = "basebackups_005/base_000000010000000000000003_backup_stop_sentinel.json";
        assert_eq!(
            name_from_sentinel_key(k),
            Some("base_000000010000000000000003")
        );
    }

    #[test]
    fn sentinel_v1_serde_roundtrip() {
        let s = BackupSentinelDto {
            backup_start_lsn: NonZeroU64::new(0x0300_0000),
            pg_version: 160003,
            backup_finish_lsn: NonZeroU64::new(0x0300_1000),
            system_identifier: Some(7000000000000000000),
            uncompressed_size: 1024,
            compressed_size: 512,
            files_metadata_disabled: true,
            ..Default::default()
        };
        let j = serde_json::to_string(&s).unwrap();
        // wal-g compatibility: keys must be PascalCase JSON
        assert!(j.contains("\"LSN\":50331648"));
        assert!(j.contains("\"FinishLSN\":50335744"));
        assert!(j.contains("\"PgVersion\":160003"));
        assert!(j.contains("\"FilesMetadataDisabled\":true"));
        let back: BackupSentinelDto = serde_json::from_str(&j).unwrap();
        assert_eq!(back.backup_start_lsn, NonZeroU64::new(0x0300_0000));
        assert_eq!(back.system_identifier, Some(7000000000000000000));
    }

    #[test]
    fn lsn_zero_null_absent_deserialize_to_none() {
        // 0 = InvalidXLogRecPtr; foreign/zero metadata must read as None, not error
        let back: BackupSentinelDto = serde_json::from_str(
            r#"{"LSN":0,"FinishLSN":null,"UncompressedSize":0,"CompressedSize":0}"#,
        )
        .unwrap();
        assert_eq!(back.backup_start_lsn, None);
        assert_eq!(back.backup_finish_lsn, None);
        assert_eq!(back.increment_from_lsn, None);
    }

    #[test]
    fn increment_format_sentinel_field() {
        use increment::Format;
        let mut s = BackupSentinelDto {
            backup_start_lsn: NonZeroU64::new(1),
            increment_from_lsn: NonZeroU64::new(1),
            increment_from: Some("base_x".into()),
            increment_full_name: Some("base_x".into()),
            increment_count: Some(1),
            increment_format: Format::Native,
            pg_version: 170000,
            backup_finish_lsn: NonZeroU64::new(2),
            ..Default::default()
        };
        // Native deltas record the format
        let j = serde_json::to_string(&s).unwrap();
        assert!(j.contains("\"IncrementFormat\":\"native\""), "{j}");

        // wi1 (default) omits the field — wal-g-compatible sentinel
        s.increment_format = Format::Wi1;
        let j = serde_json::to_string(&s).unwrap();
        assert!(!j.contains("IncrementFormat"), "{j}");

        // Absent field reads as wi1 (wal-g & pre-field walrus sentinels)
        let back: BackupSentinelDto = serde_json::from_str(&j).unwrap();
        assert_eq!(back.increment_format, Format::Wi1);

        // Explicit native parses back
        let back: BackupSentinelDto = serde_json::from_str(
            r#"{"IncrementFormat":"native","UncompressedSize":0,"CompressedSize":0}"#,
        )
        .unwrap();
        assert_eq!(back.increment_format, Format::Native);
    }

    #[test]
    fn tablespace_spec_roundtrips() {
        let mut spec = TablespaceSpec::new("/var/lib/pg/16/main");
        spec.add(16384, "/srv/ts_a");
        spec.add(16385, "/srv/ts_b");
        let j = serde_json::to_value(&spec).unwrap();
        assert_eq!(j["base_prefix"], "/var/lib/pg/16/main");
        let names: Vec<String> = serde_json::from_value(j["tablespaces"].clone()).unwrap();
        assert_eq!(names, vec!["16384", "16385"]);
        assert_eq!(j["16384"]["loc"], "/srv/ts_a");
        assert_eq!(j["16384"]["link"], "pg_tblspc/16384");

        let s = serde_json::to_string(&spec).unwrap();
        let back: TablespaceSpec = serde_json::from_str(&s).unwrap();
        assert_eq!(back.tablespace_names, spec.tablespace_names);
        assert_eq!(back.locations.get("16385").unwrap().location, "/srv/ts_b");
    }

    #[test]
    fn sentinel_v2_extra_fields_present() {
        let s = BackupSentinelDtoV2 {
            sentinel: BackupSentinelDto {
                backup_start_lsn: NonZeroU64::new(1),
                pg_version: 160003,
                backup_finish_lsn: NonZeroU64::new(2),
                files_metadata_disabled: true,
                ..Default::default()
            },
            hostname: "h".into(),
            data_dir: "/d".into(),
            ..Default::default()
        };
        let j = serde_json::to_string(&s).unwrap();
        assert!(j.contains("\"Version\":2"));
        assert!(j.contains("\"Hostname\":\"h\""));
        // and the embedded V1 fields
        assert!(j.contains("\"PgVersion\":160003"));
    }

    #[test]
    fn strip_leftmost_rejects_bare_sentinel_suffix() {
        let key = format!(
            "{}/_backup_stop_sentinel.json",
            crate::pg::BASEBACKUP_FOLDER
        );
        assert_eq!(strip_leftmost_backup_name(&key), None);
    }

    #[tokio::test]
    async fn resolve_latest_without_backups_errors() {
        let dir = tempfile::tempdir().unwrap();
        let s = test_fixtures::fs_store(dir.path());
        let err = resolve_name(&s, LATEST).await.unwrap_err();
        assert!(err.to_string().contains("no backups found"), "{err:#}");
    }

    #[test]
    fn tablespace_spec_add_dedups_and_lenient_decode() {
        let mut spec = TablespaceSpec::new("/d");
        spec.add(16384, "/a");
        spec.add(16384, "/b");
        assert_eq!(spec.tablespace_names, ["16384"]);
        assert_eq!(spec.locations["16384"].location, "/b");

        let err = serde_json::from_str::<TablespaceSpec>("{}").unwrap_err();
        assert!(err.to_string().contains("base_prefix"), "{err}");
        let bare: TablespaceSpec = serde_json::from_str(r#"{"base_prefix":"/d"}"#).unwrap();
        assert!(bare.is_empty());
        let unlocated: TablespaceSpec =
            serde_json::from_str(r#"{"base_prefix":"/d","tablespaces":["1"]}"#).unwrap();
        assert_eq!(unlocated.tablespace_names, ["1"]);
        assert!(unlocated.locations.is_empty());
    }
}
