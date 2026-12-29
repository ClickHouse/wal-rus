//! backup-fetch: resolve backup name (or LATEST), restore tablespace
//! symlinks from sentinel `Spec`, then download + decompress + untar each
//! tar part under `basebackups_005/<name>/tar_partitions/`
//!
//! pg_control.tar applies last (sorted in `list_tar_parts`) so an
//! interrupted restore can't leave a stale pg_control behind

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures::StreamExt;
use tokio::io::AsyncBufReadExt;
use tokio::sync::mpsc;
use tokio_util::io::SyncIoBridge;

use crate::compression;
use crate::concurrency::BoundedTasks;
use crate::config::Settings;
use crate::pg::backup::increment::apply_increment_in_place;
use crate::pg::backup::tarball::{Body, Entry, Kind, Reader};
use crate::pg::backup::{
    BackupSentinelDtoV2, FilesMetadataDto, TablespaceSpec, files_metadata_key,
    tar_partitions_prefix,
};
use crate::pg::replication::base_backup::ChannelReader;
use crate::storage::DynStorage;

pub use crate::pg::backup::{fetch_sentinel, resolve_name};

#[derive(Debug, Clone, Default)]
pub struct FetchArgs {
    /// `--tablespace-mapping from=to` pairs. When set, applied to each
    /// sentinel Spec location before creating the symlink; supports
    /// relocating a tablespace at restore time
    pub tablespace_mappings: Vec<(String, String)>,
}

pub async fn handle(
    settings: &Settings,
    storage: DynStorage,
    name: &str,
    dst: &Path,
) -> Result<()> {
    handle_with_args(settings, storage, name, dst, &FetchArgs::default()).await
}

pub async fn handle_with_args(
    settings: &Settings,
    storage: DynStorage,
    name: &str,
    dst: &Path,
    args: &FetchArgs,
) -> Result<()> {
    let resolved = resolve_name(&storage, name).await?;
    tracing::info!(
        target: "backup_fetch",
        "fetching {resolved} -> {}",
        dst.display()
    );

    // Walk the delta chain leaf → root then reverse. The leaf sentinel
    // carries Spec/tablespace_mappings; intermediate ancestors share the
    // same Spec (Spec is a function of `pgdata`, not of LSN) so applying
    // symlinks from the leaf covers all parts
    let chain = build_chain(&storage, &resolved).await?;
    let leaf_sentinel = chain.last().expect("chain has leaf").1.clone();

    tokio::fs::create_dir_all(dst)
        .await
        .with_context(|| format!("create_dir_all {}", dst.display()))?;

    // PGDATA itself has no tar entry (the push walk emits its contents, not the
    // root), so its mode would otherwise be the umask default and PG refuses to
    // start on anything but 0700/0750. Subdir modes come from their tar entries
    // in unpack_entry
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o700))
            .await
            .with_context(|| format!("chmod {}", dst.display()))?;
    }

    // Restore tablespace symlinks BEFORE extracting parts so the tar crate
    // writes through the symlink rather than materializing a real dir at
    // pg_tblspc/<oid>. wal-g does the same in `EnsureSymlinkExist`
    if let Some(spec) = leaf_sentinel.sentinel.tablespace_spec.as_ref() {
        restore_tablespace_symlinks(dst, spec, &args.tablespace_mappings).await?;
    }

    if chain.len() > 1 {
        tracing::info!(
            target: "backup_fetch",
            "delta chain depth {}: {}",
            chain.len(),
            chain
                .iter()
                .map(|(n, _)| n.as_str())
                .collect::<Vec<_>>()
                .join(" -> ")
        );
    }

    let download_concurrency = settings.download_concurrency.max(1);

    // Files deleted before leaf must not come back from ancestors, like
    // wal-g's GetFilesToUnwrap
    let mut leaf_files =
        fetch_file_list(&storage, &chain.last().expect("chain has leaf").0).await?;
    let keep = (!leaf_files.is_empty()).then(|| Arc::new(leaf_files.keys().cloned().collect()));

    // Chain steps stay sequential: a delta's increments apply in place onto
    // the file the parent step wrote, so leaf-after-root ordering is a hard
    // dependency. Concurrency is confined to one backup's data parts
    for (step, (name, _)) in chain.iter().enumerate() {
        let is_leaf = step + 1 == chain.len();
        let parts = list_tar_parts(&storage, name).await?;
        if parts.is_empty() {
            bail!(
                "backup {name} has no tar parts under {}/",
                tar_partitions_prefix(name)
            );
        }
        // Increment lookup: paged files that came down wi1/native-encoded
        // need apply_increment_in_place rather than overwrite. Pulled once
        // per backup; small (~hundreds of KB even for big clusters). Arc'd so
        // the per-part tasks share one copy instead of cloning the set
        let files = if is_leaf {
            std::mem::take(&mut leaf_files)
        } else {
            fetch_file_list(&storage, name).await?
        };
        let files = Arc::new(StepFiles {
            incremented: files
                .into_iter()
                .filter_map(|(k, inc)| inc.then_some(k))
                .collect(),
            keep: keep.clone().filter(|_| !is_leaf),
        });
        tracing::info!(
            target: "backup_fetch",
            "found {} tar part(s) for {name} ({} incremented file(s), download_concurrency={download_concurrency})",
            parts.len(),
            files.incremented.len(),
        );

        // pg_control parts (sorted last by list_tar_parts) must apply strictly
        // after every data part. Fan the data parts out under the download
        // bound, barrier-join, then unpack pg_control. The chain stays
        // sequential, so the leaf's pg_control remains the final write of the
        // whole restore (crash mid-restore leaves no stale-but-complete one).
        // Any part failure aborts the restore (a half-applied backup is unusable)
        let (control, data): (Vec<String>, Vec<String>) =
            parts.into_iter().partition(|k| k.contains("pg_control"));

        let mut tasks = BoundedTasks::new(download_concurrency, "download", |r: Result<()>| r);
        for key in data {
            let settings = settings.clone();
            let storage = storage.clone();
            let dst = dst.to_path_buf();
            let files = files.clone();
            tasks
                .spawn(async move { unpack_part(&settings, &storage, &key, &dst, files).await })
                .await?;
        }
        tasks.join().await?;

        for key in control {
            unpack_part(settings, &storage, &key, dst, files.clone()).await?;
        }
    }
    Ok(())
}

/// Walk the delta chain via sentinel `increment_from`, root-first.
/// Returns `[(name, sentinel)]` from chain root to the requested leaf.
/// A full backup yields a single-entry vec
async fn build_chain(
    storage: &DynStorage,
    leaf: &str,
) -> Result<Vec<(String, BackupSentinelDtoV2)>> {
    let mut out: Vec<(String, BackupSentinelDtoV2)> = Vec::new();
    let mut cur = leaf.to_string();
    let mut seen: HashSet<String> = HashSet::new();
    loop {
        if !seen.insert(cur.clone()) {
            bail!("delta chain has a cycle at {cur}");
        }
        let s = fetch_sentinel(storage, &cur).await?;
        let parent = s.sentinel.increment_from.clone();
        out.push((cur, s));
        match parent {
            Some(p) => cur = p,
            None => break,
        }
        if out.len() > 64 {
            bail!("delta chain longer than 64 steps; refusing to walk further");
        }
    }
    out.reverse();
    Ok(out)
}

/// Which tar entries one chain step writes & how
#[derive(Default)]
struct StepFiles {
    incremented: HashSet<String>,
    /// Leaf's file list while restoring ancestor
    keep: Option<Arc<HashSet<String>>>,
}

/// Relative path → incremented, from files_metadata.json
async fn fetch_file_list(storage: &DynStorage, name: &str) -> Result<HashMap<String, bool>> {
    let key = files_metadata_key(name);
    // Older backups may omit files_metadata.json; treat any load failure as
    // empty rather than propagating (matches wal-g's tolerant behaviour)
    let meta: FilesMetadataDto = match crate::pg::backup::load_json(storage, &key, 4096).await {
        Ok(m) => m,
        Err(_) => return Ok(HashMap::new()),
    };
    Ok(meta
        .files
        .into_iter()
        .map(|(k, v)| {
            // wal-g records files_metadata keys with a leading `/`
            // (`GetFileRelPath`), but extraction keys off the leading-slash-
            // stripped tar path. Normalize identically so the lookup hits;
            // otherwise wal-g increments are written out as their raw wi1
            // bytes, corrupting the file (garbage page header)
            let rel = strip_to_relative(Path::new(&k));
            (rel.to_string_lossy().into_owned(), v.is_incremented)
        })
        .collect())
}

/// Reduce a tar-entry / metadata path to its safe relative form, dropping
/// absolute-root, drive-prefix, `.` and `..` components. Both the extraction
/// path and the incremented-file lookup must agree on this, since wal-g and
/// walrus disagree on the leading slash
fn strip_to_relative(p: &Path) -> PathBuf {
    use std::path::Component;
    let mut rel = PathBuf::new();
    for c in p.components() {
        match c {
            Component::Prefix(..)
            | Component::RootDir
            | Component::CurDir
            | Component::ParentDir => {}
            Component::Normal(s) => rel.push(s),
        }
    }
    rel
}

async fn restore_tablespace_symlinks(
    dst: &Path,
    spec: &TablespaceSpec,
    mappings: &[(String, String)],
) -> Result<()> {
    let pg_tblspc = dst.join("pg_tblspc");
    tokio::fs::create_dir_all(&pg_tblspc)
        .await
        .with_context(|| format!("create pg_tblspc under {}", dst.display()))?;
    for name in &spec.tablespace_names {
        let Some(loc) = spec.locations.get(name) else {
            continue;
        };
        let target = apply_mapping(&loc.location, mappings);
        // Materialize the destination dir so the tar extraction writes into it
        tokio::fs::create_dir_all(&target)
            .await
            .with_context(|| format!("create tablespace dir {target}"))?;
        let link = pg_tblspc.join(name);
        match tokio::fs::symlink_metadata(&link).await {
            Ok(_) => {
                // existing entry; replace only if it's a symlink, else bail
                let md = tokio::fs::symlink_metadata(&link).await?;
                if md.file_type().is_symlink() {
                    tokio::fs::remove_file(&link).await.ok();
                } else {
                    bail!(
                        "{} exists and is not a symlink; refusing to overwrite",
                        link.display()
                    );
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        #[cfg(unix)]
        tokio::fs::symlink(&target, &link)
            .await
            .with_context(|| format!("symlink {} -> {target}", link.display()))?;
        tracing::info!(
            target: "backup_fetch",
            "tablespace symlink {} -> {}",
            link.display(),
            target
        );
    }
    Ok(())
}

fn apply_mapping(location: &str, mappings: &[(String, String)]) -> String {
    mappings
        .iter()
        .find(|(from, _)| from == location)
        .map_or_else(|| location.to_string(), |(_, to)| to.clone())
}

pub async fn list_tar_parts(storage: &DynStorage, name: &str) -> Result<Vec<String>> {
    let prefix = format!("{}/", tar_partitions_prefix(name));
    let mut stream = storage.list(&prefix).await?;
    let mut keys = Vec::new();
    while let Some(item) = stream.next().await {
        let obj = item?;
        // pick up part_*.tar* and pg_control.tar* (order: data parts first, then pg_control)
        keys.push(obj.key);
    }
    keys.sort_by(|a, b| {
        let ac = a.contains("pg_control");
        let bc = b.contains("pg_control");
        ac.cmp(&bc).then_with(|| a.cmp(b))
    });
    Ok(keys)
}

async fn unpack_part(
    settings: &Settings,
    storage: &DynStorage,
    key: &str,
    dst: &Path,
    files: Arc<StepFiles>,
) -> Result<()> {
    let method = method_from_key(key);
    let body = storage
        .get(key)
        .await
        .with_context(|| format!("get {key}"))?;
    let throttled = settings.throttle_network(body);
    let decrypted = settings.decrypt(throttled);
    let decoded = compression::decode(method, decrypted);

    // Servers before PG15 stream tarballs without end marker
    let mut reader = Reader::new(decoded).allow_missing_end_marker();
    while let Some((entry, body)) = reader.next().await.context("read tar entry")? {
        unpack_entry(entry, body, dst, &files)
            .await
            .with_context(|| format!("unpack {key}"))?;
    }
    tracing::info!(target: "backup_fetch", "unpacked {key}");
    Ok(())
}

/// Restore one tar entry. PG restores legitimately follow `pg_tblspc/<oid>`
/// symlinks pointing outside `dst`, so we skip the tar crate's "stays inside
/// dst" canonicalization. File bodies stream over a channel to a
/// `spawn_blocking` apply path because `apply_increment_in_place` needs `Seek`
async fn unpack_entry<R>(
    entry: Entry,
    mut body: Body<'_, R>,
    dst: &Path,
    files: &StepFiles,
) -> Result<()>
where
    R: tokio::io::AsyncRead + Unpin + Send,
{
    // Skip absolute / parent-dir traversals
    let rel = strip_to_relative(Path::new(&entry.path));
    if rel.as_os_str().is_empty() {
        return Ok(());
    }
    let path_key = rel.to_string_lossy().into_owned();
    // Leaf lists no dirs, its own parts carry them
    if files.keep.as_ref().is_some_and(|k| !k.contains(&path_key)) {
        return Ok(());
    }
    let target = dst.join(&rel);
    tokio::fs::create_dir_all(target.parent().unwrap_or(dst)).await?;
    if entry.kind == Kind::Directory {
        match tokio::fs::create_dir(&target).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        // Apply the archived directory mode (wal-g chmods restored dirs too).
        // Without this dirs land at the umask default (0775) and PG rejects the
        // restored data dir; files already get their mode applied below
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&target, std::fs::Permissions::from_mode(entry.mode))
                .await
                .with_context(|| format!("chmod dir {}", target.display()))?;
        }
        return Ok(());
    }
    if entry.kind == Kind::SymbolicLink {
        // pg_tblspc/<oid> links are restored up-front from the sentinel
        // TablespaceSpec (mapping-aware) before any part unpacks. Recreating
        // them from a part entry would race the concurrent data fan-out — its
        // remove+recreate window vs another part materializing the link's
        // pg_tblspc/<oid>/... contents — and would clobber a
        // --tablespace-mapping relocation with the archived (backup-time)
        // target. PG basebackup emits symlinks only under pg_tblspc, so the
        // sentinel link is authoritative; skip the entry
        if rel.parent() == Some(Path::new("pg_tblspc")) {
            return Ok(());
        }
        #[cfg(unix)]
        {
            if entry.link.is_empty() {
                bail!("symlink without target");
            }
            // best-effort overwrite
            let _ = tokio::fs::remove_file(&target).await;
            tokio::fs::symlink(&entry.link, &target).await?;
        }
        return Ok(());
    }
    // ignore fifo, char/block devices — none appear in a PG basebackup. Hard
    // links are treated like regular files (basebackup emits none)
    if !matches!(entry.kind, Kind::Regular | Kind::HardLink) {
        return Ok(());
    }

    let is_increment = files.incremented.contains(&path_key);
    let target = target.clone();
    let mode = entry.mode;
    let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(4);
    let bridge = SyncIoBridge::new(ChannelReader::new(rx));
    let apply = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        use std::io::Write;
        let mut bridge = bridge;
        if is_increment {
            // Increment path: apply onto whatever the earlier chain step left
            // in place. The target must already exist (chain root wrote the
            // full file). open() in r+w (not truncate)
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&target)
                .map_err(|e| {
                    std::io::Error::new(
                        e.kind(),
                        format!("apply increment {path_key}: open target: {e}"),
                    )
                })?;
            let (final_size, _, _) =
                apply_increment_in_place(&mut bridge, &mut f).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("apply increment {path_key}: {e}"),
                    )
                })?;
            f.set_len(final_size)?;
            f.flush()?;
        } else {
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&target)?;
            std::io::copy(&mut bridge, &mut f)?;
            f.flush()?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&target, std::fs::Permissions::from_mode(mode));
        }
        Ok(())
    });
    // send fails once apply stops reading; its own result then says why
    let pumped = async {
        loop {
            let chunk = body.fill_buf().await?;
            if chunk.is_empty() {
                return Ok::<_, std::io::Error>(());
            }
            let chunk = Bytes::copy_from_slice(chunk);
            body.consume(chunk.len());
            if tx.send(Ok(chunk)).await.is_err() {
                return Ok(());
            }
        }
    }
    .await;
    drop(tx);
    let applied = apply.await.context("unpack file join")?;
    pumped.context("read tar body")?;
    applied?;
    Ok(())
}

fn method_from_key(key: &str) -> compression::Method {
    let ext = key.rsplit('.').next().unwrap_or("");
    compression::Method::from_extension(ext).unwrap_or(compression::Method::None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::fs::FsStorage;

    /// A tar part whose only file is flagged incremented, restored into an
    /// empty dir: `apply_increment_in_place` needs the base file the parent
    /// chain step wrote, so the missing-target open must surface a wrapped,
    /// path-tagged error rather than a bare io error
    #[tokio::test]
    async fn increment_apply_wraps_missing_target_error() {
        let dir = tempfile::tempdir().unwrap();
        let storage: DynStorage = Arc::new(FsStorage::new(dir.path()).unwrap());

        let mut builder = tar::Builder::new(Vec::new());
        let data = crate::pg::backup::increment::INCREMENT_MAGIC.to_vec();
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_entry_type(tar::EntryType::Regular);
        builder
            .append_data(&mut header, "base/16384/16385", &data[..])
            .unwrap();
        let tar_bytes = builder.into_inner().unwrap();

        let key = "basebackups_005/base_test/tar_partitions/part_001.tar";
        let len = tar_bytes.len() as u64;
        let r: compression::AsyncReader = Box::pin(std::io::Cursor::new(tar_bytes));
        storage.put(key, r, Some(len)).await.unwrap();

        let restore = dir.path().join("restore");
        let settings = Settings::default();
        let files = Arc::new(StepFiles {
            incremented: HashSet::from(["base/16384/16385".to_string()]),
            keep: None,
        });
        let err = unpack_part(&settings, &storage, key, &restore, files)
            .await
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("apply increment"), "{msg}");
        assert!(msg.contains("open target"), "{msg}");
    }

    /// A tar dir entry carries its mode; restore must apply it. PG refuses to
    /// start on a data dir that isn't 0700/0750, and dirs previously landed at
    /// the umask default (0775) because only files got their mode set
    #[cfg(unix)]
    #[tokio::test]
    async fn restores_directory_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let storage: DynStorage = Arc::new(FsStorage::new(dir.path()).unwrap());

        let mut builder = tar::Builder::new(Vec::new());
        let mut dh = tar::Header::new_gnu();
        dh.set_size(0);
        dh.set_mode(0o700);
        dh.set_entry_type(tar::EntryType::Directory);
        builder
            .append_data(&mut dh, "global", std::io::empty())
            .unwrap();
        let data = b"x".to_vec();
        let mut fh = tar::Header::new_gnu();
        fh.set_size(data.len() as u64);
        fh.set_mode(0o600);
        fh.set_entry_type(tar::EntryType::Regular);
        builder
            .append_data(&mut fh, "global/pg_filenode.map", &data[..])
            .unwrap();
        let tar_bytes = builder.into_inner().unwrap();

        let key = "basebackups_005/base_test/tar_partitions/part_001.tar";
        let len = tar_bytes.len() as u64;
        let r: compression::AsyncReader = Box::pin(std::io::Cursor::new(tar_bytes));
        storage.put(key, r, Some(len)).await.unwrap();

        let restore = dir.path().join("restore");
        let settings = Settings::default();
        unpack_part(&settings, &storage, key, &restore, Arc::default())
            .await
            .unwrap();

        let dir_mode = std::fs::metadata(restore.join("global"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "restored dir mode");
        let file_mode = std::fs::metadata(restore.join("global/pg_filenode.map"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(file_mode, 0o600, "restored file mode");
    }

    use crate::pg::backup::test_fixtures::{Op, fault_store, fs_store, put_bytes, put_sentinel};
    use crate::pg::backup::{BackupSentinelDto, TablespaceLocation};

    fn tar_with(entries: &[(&str, tar::EntryType, &str, &[u8])]) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for (path, kind, link, data) in entries {
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(*kind);
            h.set_size(data.len() as u64);
            h.set_mode(0o700);
            if !link.is_empty() {
                h.set_link_name(link).unwrap();
            }
            b.append_data(&mut h, path, *data).unwrap();
        }
        b.into_inner().unwrap()
    }

    async fn unpack(s: &DynStorage, tar: Vec<u8>, dst: &Path, incremented: &[&str]) -> Result<()> {
        let key = "basebackups_005/base_t/tar_partitions/part_001.tar";
        put_bytes(s, key, tar).await;
        let files = StepFiles {
            incremented: incremented.iter().map(|p| p.to_string()).collect(),
            keep: None,
        };
        unpack_part(&Settings::default(), s, key, dst, Arc::new(files)).await
    }

    #[tokio::test]
    async fn unpack_entry_links_specials_and_failures() {
        use tar::EntryType::{Directory, Fifo, Regular, Symlink};
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(dir.path());
        let dst = dir.path().join("restore");

        let ok = tar_with(&[("lnk", Symlink, "elsewhere", b""), ("fifo", Fifo, "", b"")]);
        unpack(&s, ok, &dst, &[]).await.unwrap();
        assert_eq!(
            std::fs::read_link(dst.join("lnk")).unwrap(),
            Path::new("elsewhere")
        );
        assert!(!dst.join("fifo").exists(), "special files skipped");

        let err = unpack(&s, tar_with(&[("bare", Symlink, "", b"")]), &dst, &[]).await;
        assert!(format!("{:#}", err.unwrap_err()).contains("symlink without target"));

        let long = "d".repeat(300);
        let err = unpack(&s, tar_with(&[(&long, Directory, "", b"")]), &dst, &[]).await;
        assert!(format!("{:#}", err.unwrap_err()).contains("unpack"));

        std::fs::write(dst.join("inc"), b"base").unwrap();
        let tar = tar_with(&[("inc", Regular, "", b"not an increment")]);
        let err = unpack(&s, tar, &dst, &["inc"]).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("apply increment inc"),
            "{err:#}"
        );

        let failing = fault_store(s, |op, _| op == Op::Get);
        let err = unpack(&failing, Vec::new(), &dst, &[]).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("get basebackups_005/"),
            "{err:#}"
        );
    }

    #[tokio::test]
    async fn build_chain_rejects_cycles_and_overlong_chains() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(dir.path());
        let link = |from: &str| BackupSentinelDtoV2 {
            sentinel: BackupSentinelDto {
                increment_from: Some(from.into()),
                ..Default::default()
            },
            ..Default::default()
        };
        put_sentinel(&s, "loop", &link("loop")).await;
        let err = build_chain(&s, "loop").await.unwrap_err();
        assert!(err.to_string().contains("cycle"), "{err:#}");
        for i in 0..70 {
            put_sentinel(&s, &format!("c{i}"), &link(&format!("c{}", i + 1))).await;
        }
        let err = build_chain(&s, "c0").await.unwrap_err();
        assert!(err.to_string().contains("longer than 64"), "{err:#}");
    }

    /// File or database dropped between full & delta stays gone, file list
    /// keys carry wal-g's leading slash
    #[tokio::test]
    async fn chain_restore_drops_files_absent_from_leaf() {
        use crate::pg::backup::FileDescription;
        use tar::EntryType::{Directory, Regular};
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(dir.path());
        let (root, leaf) = (
            "base_000000010000000000000002",
            "base_000000010000000000000004_D_2",
        );
        put_sentinel(&s, root, &BackupSentinelDtoV2::default()).await;
        let delta = BackupSentinelDtoV2 {
            sentinel: BackupSentinelDto {
                increment_from: Some(root.into()),
                ..Default::default()
            },
            ..Default::default()
        };
        put_sentinel(&s, leaf, &delta).await;
        let part = |name| format!("{}/part_001.tar", tar_partitions_prefix(name));
        let tar = tar_with(&[
            ("base/1/100", Regular, "", b"old"),
            ("base/1/200", Regular, "", b"gone"),
            ("base/2", Directory, "", b""),
            ("base/2/300", Regular, "", b"dropped db"),
        ]);
        put_bytes(&s, &part(root), tar).await;
        put_bytes(
            &s,
            &part(leaf),
            tar_with(&[("base/1/100", Regular, "", b"new")]),
        )
        .await;
        let meta = FilesMetadataDto {
            files: [("/base/1/100".to_string(), FileDescription::default())].into(),
            ..Default::default()
        };
        let body = serde_json::to_vec(&meta).unwrap();
        put_bytes(&s, &files_metadata_key(leaf), body).await;

        let dst = dir.path().join("restore");
        handle(&Settings::default(), s, leaf, &dst).await.unwrap();
        assert_eq!(std::fs::read(dst.join("base/1/100")).unwrap(), b"new");
        assert!(!dst.join("base/1/200").exists());
        assert!(!dst.join("base/2").exists());
    }

    #[tokio::test]
    async fn handle_fails_when_dst_cannot_be_created() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(dir.path());
        put_sentinel(&s, "base_x", &BackupSentinelDtoV2::default()).await;
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, b"").unwrap();
        let err = handle(&Settings::default(), s, "base_x", &blocker.join("sub"))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("create_dir_all"), "{err:#}");
    }

    /// procfs refuses chmod with EPERM, even for root
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn chmod_failures_name_path() {
        let dir = tempfile::tempdir().unwrap();
        let s = fs_store(dir.path());
        let proc_self = Path::new("/proc/self");

        let tar = tar_with(&[("fd", tar::EntryType::Directory, "", b"")]);
        let err = unpack(&s, tar, proc_self, &[]).await.unwrap_err();
        assert!(
            format!("{err:#}").contains("chmod dir /proc/self/fd"),
            "{err:#}"
        );

        put_sentinel(&s, "base_x", &BackupSentinelDtoV2::default()).await;
        let err = handle(&Settings::default(), s, "base_x", proc_self)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("chmod /proc/self"), "{err:#}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn tablespace_symlink_restore_edge_cases() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let spec_of = |names: &[&str], loc: &Path| {
            let mut spec = TablespaceSpec::new("/d");
            for n in names {
                spec.tablespace_names.push(n.to_string());
                let location = loc.to_string_lossy().into_owned();
                let symlink = format!("pg_tblspc/{n}");
                spec.locations
                    .insert(n.to_string(), TablespaceLocation { location, symlink });
            }
            spec
        };
        let ts = root.join("ts");

        // Replace stale links and skip tablespaces without a location.
        let dst = root.join("a");
        std::fs::create_dir_all(dst.join("pg_tblspc")).unwrap();
        std::os::unix::fs::symlink("/stale", dst.join("pg_tblspc/1")).unwrap();
        let mut spec = spec_of(&["1"], &ts);
        spec.tablespace_names.push("2".into());
        restore_tablespace_symlinks(&dst, &spec, &[]).await.unwrap();
        assert_eq!(std::fs::read_link(dst.join("pg_tblspc/1")).unwrap(), ts);

        // real dir in the way
        std::fs::create_dir(dst.join("pg_tblspc/3")).unwrap();
        let err = restore_tablespace_symlinks(&dst, &spec_of(&["3"], &ts), &[]).await;
        assert!(err.unwrap_err().to_string().contains("not a symlink"));

        // Exceed NAME_MAX to make symlink creation fail.
        let long = "9".repeat(300);
        let err = restore_tablespace_symlinks(&dst, &spec_of(&[&long], &ts), &[]).await;
        assert!(err.is_err());

        // location under a regular file
        let file = root.join("file");
        std::fs::write(&file, b"").unwrap();
        let err = restore_tablespace_symlinks(&dst, &spec_of(&["4"], &file.join("x")), &[]).await;
        assert!(format!("{:#}", err.unwrap_err()).contains("create tablespace dir"));

        // Root can write to pg_tblspc despite its permissions.
        use std::os::unix::fs::PermissionsExt;
        let ro = std::fs::Permissions::from_mode(0o555);
        std::fs::set_permissions(dst.join("pg_tblspc"), ro).unwrap();
        let err = restore_tablespace_symlinks(&dst, &spec_of(&["5"], &ts), &[]).await;
        let rw = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(dst.join("pg_tblspc"), rw).unwrap();
        assert!(format!("{:#}", err.unwrap_err()).contains("symlink"));

        // pg_tblspc itself is a regular file
        let dst = root.join("b");
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(dst.join("pg_tblspc"), b"").unwrap();
        let err = restore_tablespace_symlinks(&dst, &spec_of(&["1"], &ts), &[]).await;
        assert!(format!("{:#}", err.unwrap_err()).contains("create pg_tblspc"));
    }
}
