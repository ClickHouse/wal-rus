//! Local filesystem backend
//!
//! Atomic puts via temp + rename so partial writes never appear at final key

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use tokio::fs;
use tokio::io::AsyncWriteExt;

use super::{
    AsyncReader, CopySource, ObjectMeta, ObjectStream, PutIfAbsentOutcome, Result, Storage,
    StorageError,
};

pub struct FsStorage {
    root: PathBuf,
}

impl FsStorage {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn full(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    /// Path of `key` with parent dirs created
    async fn prepare(&self, key: &str) -> Result<PathBuf> {
        let path = self.full(key);
        fs::create_dir_all(path.parent().unwrap_or(&self.root)).await?;
        Ok(path)
    }

    /// Write `body` to a synced tmp sibling of `key`'s path, returning both paths
    async fn write_tmp(&self, key: &str, body: AsyncReader) -> Result<(PathBuf, PathBuf)> {
        let final_path = self.prepare(key).await?;
        let tmp_path = tmp_sibling(&final_path);
        let tmp = fs::File::create(&tmp_path).await?;
        fill(tmp, &tmp_path, body).await?;
        Ok((tmp_path, final_path))
    }
}

/// Copy `body` into `file` & sync, removing `path` on failure
async fn fill(mut file: fs::File, path: &Path, mut body: AsyncReader) -> Result<()> {
    let written = async {
        tokio::io::copy(&mut body, &mut file).await?;
        file.flush().await?;
        file.sync_all().await
    }
    .await;
    drop(file);
    if let Err(e) = written {
        let _ = fs::remove_file(path).await;
        return Err(e.into());
    }
    Ok(())
}

/// tmp lives next to final so rename stays on same fs
fn tmp_sibling(final_path: &Path) -> PathBuf {
    final_path.with_extension(format!(
        "{}.tmp.{}",
        final_path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or(""),
        std::process::id(),
    ))
}

#[async_trait]
impl Storage for FsStorage {
    fn describe(&self) -> String {
        format!("file://{}", self.root.display())
    }

    async fn put(&self, key: &str, body: AsyncReader, _size_hint: Option<u64>) -> Result<()> {
        let (tmp_path, final_path) = self.write_tmp(key, body).await?;
        fs::rename(&tmp_path, &final_path).await?;
        Ok(())
    }

    async fn put_if_absent(
        &self,
        key: &str,
        body: AsyncReader,
        _size_hint: Option<u64>,
    ) -> Result<PutIfAbsentOutcome> {
        // O_EXCL on final key, hard links fail on CIFS, FAT & many FUSE mounts.
        // Body is briefly partial at final key, fine for existence-only claims
        let final_path = self.prepare(key).await?;
        let file = match fs::File::create_new(&final_path).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Ok(PutIfAbsentOutcome::AlreadyExists);
            }
            Err(e) => return Err(e.into()),
        };
        fill(file, &final_path, body).await?;
        Ok(PutIfAbsentOutcome::Created)
    }

    async fn get(&self, key: &str) -> Result<AsyncReader> {
        let path = self.full(key);
        let file = match fs::File::open(&path).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(StorageError::NotFound(key.to_string()));
            }
            Err(e) => return Err(e.into()),
        };
        Ok(Box::pin(file))
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        match fs::metadata(self.full(key)).await {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    async fn list(&self, prefix: &str) -> Result<ObjectStream> {
        // object store semantics, prefix may end mid file name
        let dir = &prefix[..prefix.rfind('/').map_or(0, |i| i + 1)];
        let mut out = Vec::new();
        walk(&self.full(dir), &self.root, &mut out).await?;
        out.retain(|m| m.key.starts_with(prefix));
        Ok(Box::pin(stream::iter(out).map(Ok)))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        match fs::remove_file(self.full(key)).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    fn copy_source(&self, key: &str) -> Option<CopySource> {
        Some(CopySource {
            backend: "fs".into(),
            bucket: String::new(),
            key: self.full(key).to_string_lossy().into_owned(),
        })
    }

    async fn copy_within(&self, src: &CopySource, dst_key: &str) -> Result<()> {
        if src.backend != "fs" {
            return Err(StorageError::Unimplemented("copy_within backend mismatch"));
        }
        let final_path = self.prepare(dst_key).await?;
        let tmp_path = tmp_sibling(&final_path);
        // fs::copy uses copy_file_range / reflink where kernel supports it
        match fs::copy(&src.key, &tmp_path).await {
            Ok(_) => {
                fs::rename(&tmp_path, &final_path).await?;
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(StorageError::NotFound(src.key.clone()))
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp_path).await;
                Err(e.into())
            }
        }
    }
}

/// None when entry is gone
fn present<T>(r: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

async fn walk(dir: &Path, root: &Path, out: &mut Vec<ObjectMeta>) -> Result<()> {
    // recursive async walk via explicit stack, no Box::pin recursion
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Some(mut rd) = present(fs::read_dir(&d).await)? else {
            continue;
        };
        while let Some(entry) = rd.next_entry().await? {
            // in-progress puts rename their tmp file away
            let Some(meta) = present(entry.metadata().await)? else {
                continue;
            };
            let path = entry.path();
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                let key = path
                    .strip_prefix(root)
                    .expect("walk stays under root")
                    .to_string_lossy()
                    .into_owned();
                out.push(ObjectMeta {
                    key,
                    size: meta.len(),
                    last_modified: meta.modified().ok().map(crate::time::Timestamp::from),
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use std::io::Cursor;
    use tokio::io::AsyncReadExt;

    fn reader(bytes: &[u8]) -> AsyncReader {
        Box::pin(Cursor::new(bytes.to_vec()))
    }

    #[tokio::test]
    async fn roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        s.put("wal_005/foo.zst", reader(b"hello"), Some(5))
            .await
            .unwrap();
        assert!(s.exists("wal_005/foo.zst").await.unwrap());
        let mut r = s.get("wal_005/foo.zst").await.unwrap();
        let mut buf = Vec::new();
        r.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, b"hello");
    }

    #[tokio::test]
    async fn missing_get() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        assert!(matches!(
            s.get("nope").await,
            Err(StorageError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn list_recursive() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        s.put("a/b.txt", reader(b"x"), None).await.unwrap();
        s.put("a/c/d.txt", reader(b"yy"), None).await.unwrap();
        let mut keys: Vec<String> = s
            .list("a")
            .await
            .unwrap()
            .map(|r| r.unwrap().key)
            .collect()
            .await;
        keys.sort();
        assert_eq!(keys, vec!["a/b.txt", "a/c/d.txt"]);
        let keys: Vec<String> = s
            .list("a/b")
            .await
            .unwrap()
            .map(|r| r.unwrap().key)
            .collect()
            .await;
        assert_eq!(keys, vec!["a/b.txt"]);
    }

    #[tokio::test]
    async fn copy_within_across_roots() {
        let dir = tempfile::tempdir().unwrap();
        let src = FsStorage::new(dir.path().join("src")).unwrap();
        let dst = FsStorage::new(dir.path().join("dst")).unwrap();
        src.put("a/b.zst", reader(b"payload"), None).await.unwrap();

        let loc = src.copy_source("a/b.zst").unwrap();
        dst.copy_within(&loc, "a/b.zst").await.unwrap();
        let mut r = dst.get("a/b.zst").await.unwrap();
        let mut buf = Vec::new();
        r.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, b"payload");

        let missing = src.copy_source("nope").unwrap();
        assert!(matches!(
            dst.copy_within(&missing, "x").await,
            Err(StorageError::NotFound(_))
        ));

        let mismatched = CopySource {
            backend: "s3:other".into(),
            bucket: "b".into(),
            key: "k".into(),
        };
        assert!(matches!(
            dst.copy_within(&mismatched, "x").await,
            Err(StorageError::Unimplemented(_))
        ));
    }

    #[tokio::test]
    async fn put_if_absent_keeps_existing() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        for (body, want) in [
            (b"a", PutIfAbsentOutcome::Created),
            (b"b", PutIfAbsentOutcome::AlreadyExists),
        ] {
            let got = s.put_if_absent("d/k", reader(body), None).await.unwrap();
            assert_eq!(got, want);
        }
        assert_eq!(std::fs::read(dir.path().join("d/k")).unwrap(), b"a");
        assert_eq!(std::fs::read_dir(dir.path().join("d")).unwrap().count(), 1);
    }

    /// Reader failing every read
    struct Fail;

    impl tokio::io::AsyncRead for Fail {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::other("boom")))
        }
    }

    #[tokio::test]
    async fn failed_body_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        assert!(s.put("d/k", Box::pin(Fail), None).await.is_err());
        assert!(s.put_if_absent("d/k", Box::pin(Fail), None).await.is_err());
        assert_eq!(std::fs::read_dir(dir.path().join("d")).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn delete_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        s.delete("missing").await.unwrap();
        s.put("k", reader(b"v"), None).await.unwrap();
        s.delete("k").await.unwrap();
        assert!(!s.exists("k").await.unwrap());
    }

    #[tokio::test]
    async fn list_skips_symlinks_and_errors_on_file_as_dir() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        s.put("a", reader(b"x"), None).await.unwrap();
        std::os::unix::fs::symlink(dir.path().join("a"), dir.path().join("link")).unwrap();
        let keys: Vec<String> = s
            .list("")
            .await
            .unwrap()
            .map(|r| r.unwrap().key)
            .collect()
            .await;
        assert_eq!(keys, ["a"]);
        assert!(s.list("a/").await.is_err());
    }

    /// wal-push renames its tmp file away while --wait-for-archive lists
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn list_tolerates_concurrent_puts() {
        let dir = tempfile::tempdir().unwrap();
        let s = FsStorage::new(dir.path()).unwrap();
        s.put("d/k", reader(b"x"), None).await.unwrap();
        let writer = FsStorage::new(dir.path()).unwrap();
        let puts = tokio::spawn(async move {
            for _ in 0..300 {
                writer.put("d/k", reader(b"x"), None).await.unwrap();
            }
        });
        while !puts.is_finished() {
            s.list("d/").await.map(drop).unwrap();
        }
        puts.await.unwrap();
    }
}
