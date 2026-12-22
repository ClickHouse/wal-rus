//! Config loading from env, mirroring wal-g WALG_/AWS_/GOOGLE_ vars

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};

use crate::compression;
use crate::crypto::{self, DynCrypter};
use crate::retry::RetryPolicy;
#[cfg(feature = "gcs")]
use crate::storage::gcs;
#[cfg(feature = "s3")]
use crate::storage::s3;
use crate::storage::{DynStorage, Storage, fs::FsStorage};

mod vars;
pub use vars::{Vars, parse_duration};

#[derive(Debug, Clone)]
pub struct Settings {
    pub storage: StorageSettings,
    pub compression: compression::Method,
    pub compression_level: i32,
    pub upload_concurrency: usize,
    /// `WALG_UPLOAD_DISK_CONCURRENCY`: tar packers for filesystem backup-push
    pub upload_disk_concurrency: usize,
    /// `WALG_DIRECT_IO`: O_DIRECT reads of full files in filesystem backup-push,
    /// `WALG_DIRECT_IO_BLOCK_COUNT` × 4 KiB per read
    pub direct_io_block: Option<usize>,
    /// `WALG_UPLOAD_QUEUE`: buffer between part producer & uploader workers.
    /// Caps how many parts may sit fully-finalized waiting for an uploader
    pub upload_queue: usize,
    pub download_concurrency: usize,
    pub prevent_wal_overwrite: bool,
    /// `WALG_USE_WAL_DELTA`: record `<group>_delta` sidecars during wal-push so
    /// delta backups read changed-block sets per 16-segment group instead of
    /// re-parsing every segment. Off by default, matching wal-g
    pub use_wal_delta: bool,
    pub retry: RetryPolicy,
    /// WALG_NETWORK_RATE_LIMIT in bytes/sec, 0 = unthrottled
    pub network_rate_limit: u64,
    /// WALG_DISK_RATE_LIMIT in bytes/sec, 0 = unthrottled
    pub disk_rate_limit: u64,
    pub delta: DeltaSettings,
    /// Optional libsodium crypter — set via `WALG_LIBSODIUM_KEY` / `_KEY_PATH`.
    /// OpenPGP is intentionally not supported (see `src/crypto/mod.rs`);
    /// detection of `WALG_PGP_*` is a hard error so plaintext writes can't
    /// silently happen when the operator intended encryption
    pub crypter: Option<DynCrypter>,
    /// `WALG_PREFETCH_DIR` override for the `pg_wal`-relative prefetch staging
    /// dir. Resolved once here so the leaf path helpers stay env-free
    pub prefetch_dir: Option<PathBuf>,
    /// `WALG_PREWARM_DIR` (walrus-only): when set, each prefetched segment also
    /// publishes `<dir>/<seg>.blk`, the block locations its redo will touch
    pub prewarm_dir: Option<PathBuf>,
    /// `--config` path, forwarded to self-spawned children (wal-prefetch fork)
    /// so they re-resolve the same file rather than relying on inherited env
    pub config_path: Option<PathBuf>,
}

/// Delta-backup config: WALG_DELTA_MAX_STEPS / _ORIGIN / _FROM_NAME / _FROM_USER_DATA
///
/// `max_steps == 0` means deltas are disabled (default). `from_full=true`
/// (`WALG_DELTA_ORIGIN=LATEST_FULL`) means delta from the chain's root
/// full backup, vs `LATEST` (default) which means delta from whichever
/// backup is most recent — full or delta
#[derive(Debug, Clone, Default)]
pub struct DeltaSettings {
    pub max_steps: u32,
    pub from_full: bool,
    pub from_name: Option<String>,
    pub from_user_data: Option<String>,
}

#[derive(Debug, Clone)]
pub enum StorageSettings {
    Fs {
        path: String,
    },
    #[cfg(feature = "s3")]
    S3(s3::S3Config),
    #[cfg(feature = "gcs")]
    Gcs(gcs::GcsConfig),
}

/// Error for a storage scheme whose backend feature is compiled out. Keeps a
/// configured-but-unavailable backend from falling through to another one
#[cfg(not(all(feature = "s3", feature = "gcs")))]
fn backend_not_built(what: &str, feature: &str) -> anyhow::Error {
    anyhow!("{what} requires walrus built with the `{feature}` feature")
}

impl Default for Settings {
    /// Convenience defaults: single-worker fs pipeline at the default codec
    /// (lz4 when built), no throttling or encryption. Production constructs via [`Settings::resolve`]; this
    /// lets tests vary only the fields they exercise via `..Default::default()`
    fn default() -> Self {
        Settings {
            storage: StorageSettings::Fs {
                path: String::new(),
            },
            compression: compression::Method::default(),
            compression_level: 3,
            upload_concurrency: 1,
            upload_disk_concurrency: 1,
            direct_io_block: None,
            upload_queue: 1,
            download_concurrency: 1,
            prevent_wal_overwrite: false,
            use_wal_delta: false,
            retry: RetryPolicy::default(),
            network_rate_limit: 0,
            disk_rate_limit: 0,
            delta: DeltaSettings::default(),
            crypter: None,
            prefetch_dir: None,
            prewarm_dir: None,
            config_path: None,
        }
    }
}

impl Settings {
    pub fn resolve(vars: &Vars, config_path: Option<PathBuf>) -> Result<Self> {
        let storage = detect_storage(vars)?;
        let compression = match vars.get("WALG_COMPRESSION_METHOD").as_deref() {
            None => compression::Method::default(),
            Some(s) => {
                let m = compression::Method::from_name(s)
                    .ok_or_else(|| anyhow!("unsupported WALG_COMPRESSION_METHOD={s}"))?;
                #[cfg(not(all(
                    feature = "zstd",
                    feature = "lz4",
                    feature = "brotli",
                    feature = "lzma",
                    feature = "gzip"
                )))]
                if !m.is_available() {
                    bail!(
                        "WALG_COMPRESSION_METHOD={s} requires walrus built with the `{}` feature",
                        m.feature()
                    );
                }
                m
            }
        };
        let compression_level = vars.int("WALG_COMPRESSION_LEVEL", 1)? as i32;
        let upload_concurrency = upload_concurrency(vars)?;
        let upload_disk_concurrency = upload_disk_concurrency(vars)?;
        let direct_io_block = direct_io_block(vars)?;
        let upload_queue = vars.int("WALG_UPLOAD_QUEUE", 2)?.max(1) as usize;
        let download_concurrency = download_concurrency(vars)?;
        let prevent_wal_overwrite = vars.bool("WALG_PREVENT_WAL_OVERWRITE", false)?;
        let use_wal_delta = vars.bool("WALG_USE_WAL_DELTA", false)?;
        let retry = RetryPolicy::resolve(vars);
        let network_rate_limit = vars.int("WALG_NETWORK_RATE_LIMIT", 0)?.max(0) as u64;
        let disk_rate_limit = vars.int("WALG_DISK_RATE_LIMIT", 0)?.max(0) as u64;
        let delta = DeltaSettings::resolve(vars)?;
        let crypter = crypto::resolve(vars)?;
        let prefetch_dir = vars
            .get_os("WALG_PREFETCH_DIR")
            .filter(|d| !d.is_empty())
            .map(PathBuf::from);
        let prewarm_dir = vars
            .get_os("WALG_PREWARM_DIR")
            .filter(|d| !d.is_empty())
            .map(PathBuf::from);
        Ok(Settings {
            storage,
            compression,
            compression_level,
            upload_concurrency,
            upload_disk_concurrency,
            direct_io_block,
            upload_queue,
            download_concurrency,
            prevent_wal_overwrite,
            use_wal_delta,
            retry,
            network_rate_limit,
            disk_rate_limit,
            delta,
            crypter,
            prefetch_dir,
            prewarm_dir,
            config_path,
        })
    }

    /// Wrap a plaintext reader with the configured encryption. No-op when
    /// no crypter is configured
    pub fn encrypt(
        &self,
        reader: crate::compression::AsyncReader,
    ) -> crate::compression::AsyncReader {
        match self.crypter.as_ref() {
            Some(c) => c.encrypt_reader(reader),
            None => reader,
        }
    }

    /// Wrap a ciphertext reader with the configured decryption. No-op when
    /// no crypter is configured. Bucket layout doesn't tell us whether a
    /// given object is encrypted, so callers must apply this consistently;
    /// mixed plaintext/ciphertext buckets are not supported (matches wal-g)
    pub fn decrypt(
        &self,
        reader: crate::compression::AsyncReader,
    ) -> crate::compression::AsyncReader {
        match self.crypter.as_ref() {
            Some(c) => c.decrypt_reader(reader),
            None => reader,
        }
    }

    /// Wrap an AsyncRead with WALG_NETWORK_RATE_LIMIT throttling. No-op when unset
    pub fn throttle_network(
        &self,
        reader: crate::compression::AsyncReader,
    ) -> crate::compression::AsyncReader {
        if self.network_rate_limit == 0 {
            reader
        } else {
            Box::pin(crate::throttle::RateLimited::new(
                reader,
                self.network_rate_limit,
            ))
        }
    }

    /// Wrap an AsyncRead with WALG_DISK_RATE_LIMIT throttling. No-op when unset
    pub fn throttle_disk(
        &self,
        reader: crate::compression::AsyncReader,
    ) -> crate::compression::AsyncReader {
        if self.disk_rate_limit == 0 {
            reader
        } else {
            Box::pin(crate::throttle::RateLimited::new(
                reader,
                self.disk_rate_limit,
            ))
        }
    }

    pub fn build_storage(&self) -> Result<DynStorage> {
        Self::build_storage_for(&self.storage, self.retry)
    }

    /// Construct a storage handle for a destination URI like `file:///tmp/x`,
    /// `s3://bucket/prefix`, `gs://bucket/prefix`. Inherits credentials &
    /// retry policy from the current Settings; lets `copy` target a different
    /// prefix or bucket without reconfiguring the global env
    pub fn build_dst_storage(&self, vars: &Vars, uri: &str) -> Result<DynStorage> {
        let dst = storage_from_uri(vars, uri, &self.storage)?;
        Self::build_storage_for(&dst, self.retry)
    }

    #[cfg_attr(not(any(feature = "s3", feature = "gcs")), allow(unused_variables))]
    fn build_storage_for(s: &StorageSettings, policy: RetryPolicy) -> Result<DynStorage> {
        match s {
            StorageSettings::Fs { path } => {
                // local fs: skip retry wrapper; no transient failures worth retrying
                let s = FsStorage::new(path).context("init fs storage")?;
                Ok(Arc::new(s) as Arc<dyn Storage>)
            }
            #[cfg(feature = "s3")]
            StorageSettings::S3(c) => {
                let s = s3::S3Storage::with_retry_policy(c.clone(), policy)
                    .context("init s3 storage")?;
                Ok(Arc::new(s) as Arc<dyn Storage>)
            }
            #[cfg(feature = "gcs")]
            StorageSettings::Gcs(c) => {
                let s = gcs::GcsStorage::with_retry_policy(c.clone(), policy)
                    .context("init gcs storage")?;
                Ok(Arc::new(s) as Arc<dyn Storage>)
            }
        }
    }
}

/// Build `StorageSettings` from a destination URI, inheriting credentials
/// from the source settings. Cross-scheme is allowed; cross-bucket within
/// the same scheme is allowed too. Bare paths (`/tmp/foo`) are treated as fs
#[cfg_attr(not(any(feature = "s3", feature = "gcs")), allow(unused_variables))]
fn storage_from_uri(vars: &Vars, uri: &str, src: &StorageSettings) -> Result<StorageSettings> {
    if let Some(rest) = uri.strip_prefix("file://") {
        return Ok(StorageSettings::Fs {
            path: rest.to_string(),
        });
    }
    if let Some(rest) = uri.strip_prefix("s3://") {
        #[cfg(feature = "s3")]
        {
            let (bucket, prefix) = split_bucket_prefix(rest);
            let s3_src = match src {
                StorageSettings::S3(c) => Some(c),
                _ => None,
            };
            return Ok(StorageSettings::S3(s3_config(
                vars, bucket, prefix, s3_src,
            )?));
        }
        #[cfg(not(feature = "s3"))]
        {
            let _ = rest;
            return Err(backend_not_built(uri, "s3"));
        }
    }
    if let Some(rest) = uri.strip_prefix("gs://") {
        #[cfg(feature = "gcs")]
        {
            let (bucket, prefix) = split_bucket_prefix(rest);
            let gcs_src = match src {
                StorageSettings::Gcs(c) => Some(c),
                _ => None,
            };
            let credentials_path = gcs_src
                .and_then(|c| c.credentials_path.clone())
                .or_else(|| vars.get("GOOGLE_APPLICATION_CREDENTIALS"));
            let endpoint = gcs_src
                .and_then(|c| c.endpoint.clone())
                .or_else(|| gcs_endpoint(vars));
            let disable_http2_client =
                gcs_src.is_some_and(|c| c.disable_http2_client) || gcs_disable_http2_client(vars)?;
            return Ok(StorageSettings::Gcs(gcs::GcsConfig {
                bucket,
                prefix,
                credentials_path,
                endpoint,
                disable_http2_client,
            }));
        }
        #[cfg(not(feature = "gcs"))]
        {
            let _ = rest;
            return Err(backend_not_built(uri, "gcs"));
        }
    }
    if let Some((scheme, _)) = uri.split_once("://") {
        bail!("unsupported storage scheme {scheme}:// in {uri}, expected file, s3 or gs");
    }
    // bare path falls back to fs
    Ok(StorageSettings::Fs {
        path: uri.to_string(),
    })
}

/// Emulator endpoint for GCS: `WALG_GS_ENDPOINT` then `STORAGE_EMULATOR_HOST`
/// (fake-gcs-server). Empty values count as unset
#[cfg(feature = "gcs")]
fn gcs_endpoint(vars: &Vars) -> Option<String> {
    vars.get("WALG_GS_ENDPOINT")
        .or_else(|| vars.get("STORAGE_EMULATOR_HOST"))
        .filter(|s| !s.is_empty())
}

#[cfg(feature = "gcs")]
fn gcs_disable_http2_client(vars: &Vars) -> Result<bool> {
    vars.bool("WALG_GS_DISABLE_HTTP2_CLIENT", false)
}

#[cfg(any(feature = "s3", feature = "gcs"))]
fn split_bucket_prefix(rest: &str) -> (String, String) {
    match rest.split_once('/') {
        Some((b, p)) => (b.to_string(), p.trim_end_matches('/').to_string()),
        None => (rest.to_string(), String::new()),
    }
}

/// Resolve an `S3Config` for `bucket`/`prefix`, layering credential fields.
/// `src` (an existing S3 source for `backup-copy`) takes priority; otherwise
/// fall back to env honoring every wal-g alias so detection & destination
/// resolution read the same names: AWS_REGION/WALG_S3_REGION,
/// AWS_ACCESS_KEY_ID/AWS_ACCESS_KEY, AWS_SECRET_ACCESS_KEY/AWS_SECRET_KEY,
/// AWS_SESSION_TOKEN, AWS_ENDPOINT_URL/WALG_S3_ENDPOINT, AWS_S3_FORCE_PATH_STYLE.
/// Path-style defaults on for custom endpoints, which rarely have wildcard DNS
#[cfg(feature = "s3")]
fn s3_config(
    vars: &Vars,
    bucket: String,
    prefix: String,
    src: Option<&s3::S3Config>,
) -> Result<s3::S3Config> {
    let region = src
        .map(|c| c.region.clone())
        .or_else(|| vars.get("AWS_REGION"))
        .or_else(|| vars.get("WALG_S3_REGION"))
        .unwrap_or_else(|| "us-east-1".into());
    let creds = s3_credentials(vars, src)?;
    let endpoint = src
        .and_then(|c| c.endpoint.clone())
        .or_else(|| vars.get("AWS_ENDPOINT_URL"))
        .or_else(|| vars.get("AWS_ENDPOINT"))
        .or_else(|| vars.get("WALG_S3_ENDPOINT"));
    let path_style = match src {
        Some(c) => c.path_style,
        None => vars.bool("AWS_S3_FORCE_PATH_STYLE", endpoint.is_some())?,
    };
    Ok(s3::S3Config {
        bucket,
        prefix,
        region,
        creds,
        endpoint,
        path_style,
    })
}

/// Pick a credential source: inherit `src`, else explicit static env keys,
/// else the EC2 metadata service. IMDS is skipped (surfacing the missing-keys
/// error) when AWS_EC2_METADATA_DISABLED is set. One static key without the
/// other is a hard error rather than a silent IMDS fallback
#[cfg(feature = "s3")]
fn s3_credentials(vars: &Vars, src: Option<&s3::S3Config>) -> Result<s3::CredentialSource> {
    if let Some(c) = src {
        return Ok(c.creds.clone());
    }
    let access_key = vars
        .get("AWS_ACCESS_KEY_ID")
        .or_else(|| vars.get("AWS_ACCESS_KEY"));
    let secret_key = vars
        .get("AWS_SECRET_ACCESS_KEY")
        .or_else(|| vars.get("AWS_SECRET_KEY"));
    match (access_key, secret_key) {
        (Some(access_key), Some(secret_key)) => Ok(s3::CredentialSource::Static(s3::Credentials {
            access_key,
            secret_key,
            session_token: vars.get("AWS_SESSION_TOKEN"),
            expires_at: None,
        })),
        (None, None) if vars.bool("AWS_EC2_METADATA_DISABLED", false)? => {
            Err(anyhow!("AWS_ACCESS_KEY_ID not set and IMDS disabled"))
        }
        (None, None) => {
            let endpoint = vars.get("AWS_EC2_METADATA_SERVICE_ENDPOINT");
            Ok(s3::CredentialSource::Imds(Arc::new(
                s3::ImdsProvider::new(endpoint).map_err(|e| anyhow!("{e}"))?,
            )))
        }
        _ => Err(anyhow!(
            "incomplete static credentials: set both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
        )),
    }
}

impl DeltaSettings {
    pub fn resolve(vars: &Vars) -> Result<Self> {
        let max_steps = vars.int("WALG_DELTA_MAX_STEPS", 0)?.max(0) as u32;
        let origin = vars.get("WALG_DELTA_ORIGIN");
        let from_full = match origin.as_deref() {
            None | Some("LATEST") => false,
            Some("LATEST_FULL") => true,
            Some(s) => bail!("WALG_DELTA_ORIGIN={s} must be LATEST or LATEST_FULL"),
        };
        let from_name = vars.get("WALG_DELTA_FROM_NAME");
        let from_user_data = vars.get("WALG_DELTA_FROM_USER_DATA");
        Ok(Self {
            max_steps,
            from_full,
            from_name,
            from_user_data,
        })
    }

    pub fn enabled(&self) -> bool {
        self.max_steps > 0
    }
}

fn detect_storage(vars: &Vars) -> Result<StorageSettings> {
    let set: Vec<&str> = ["WALG_FILE_PREFIX", "WALG_S3_PREFIX", "WALG_GS_PREFIX"]
        .into_iter()
        .filter(|k| vars.get(k).is_some())
        .collect();
    if set.len() > 1 {
        bail!(
            "multiple storage backends configured ({}), set one",
            set.join(", ")
        );
    }
    if let Some(prefix) = vars.get("WALG_FILE_PREFIX") {
        return Ok(StorageSettings::Fs { path: prefix });
    }
    if let Some(s3_prefix) = vars.get("WALG_S3_PREFIX") {
        #[cfg(not(feature = "s3"))]
        {
            let _ = s3_prefix;
            return Err(backend_not_built("WALG_S3_PREFIX", "s3"));
        }
        #[cfg(feature = "s3")]
        {
            let (bucket, prefix) = parse_uri_prefix(&s3_prefix, "s3://")?;
            return Ok(StorageSettings::S3(s3_config(vars, bucket, prefix, None)?));
        }
    }
    if let Some(gs_prefix) = vars.get("WALG_GS_PREFIX") {
        #[cfg(not(feature = "gcs"))]
        {
            let _ = gs_prefix;
            return Err(backend_not_built("WALG_GS_PREFIX", "gcs"));
        }
        #[cfg(feature = "gcs")]
        {
            let (bucket, prefix) = parse_uri_prefix(&gs_prefix, "gs://")?;
            return Ok(StorageSettings::Gcs(gcs::GcsConfig {
                bucket,
                prefix,
                credentials_path: vars.get("GOOGLE_APPLICATION_CREDENTIALS"),
                endpoint: gcs_endpoint(vars),
                disable_http2_client: gcs_disable_http2_client(vars)?,
            }));
        }
    }
    bail!("no storage configured: set WALG_FILE_PREFIX, WALG_S3_PREFIX, or WALG_GS_PREFIX")
}

#[cfg(any(feature = "s3", feature = "gcs"))]
fn parse_uri_prefix(uri: &str, scheme: &str) -> Result<(String, String)> {
    let rest = uri
        .strip_prefix(scheme)
        .ok_or_else(|| anyhow!("expected {scheme} prefix on {uri}"))?;
    let (bucket, prefix) = match rest.split_once('/') {
        Some((b, p)) => (b.to_string(), p.trim_end_matches('/').to_string()),
        None => (rest.to_string(), String::new()),
    };
    if bucket.is_empty() {
        bail!("bucket is empty in {uri}");
    }
    Ok((bucket, prefix))
}

/// `WALG_UPLOAD_CONCURRENCY`; read before runtime construction to cap
/// worker threads for backup-push
pub fn upload_concurrency(vars: &Vars) -> Result<usize> {
    Ok(vars.int("WALG_UPLOAD_CONCURRENCY", 4)?.max(1) as usize)
}

fn direct_io_block(vars: &Vars) -> Result<Option<usize>> {
    if !vars.bool("WALG_DIRECT_IO", false)? {
        return Ok(None);
    }
    ensure!(cfg!(target_os = "linux"), "WALG_DIRECT_IO requires Linux");
    let count = vars.int("WALG_DIRECT_IO_BLOCK_COUNT", 1024)?;
    ensure!(
        count > 0,
        "WALG_DIRECT_IO_BLOCK_COUNT is expected to be positive but is: {count}"
    );
    Ok(Some(count as usize * 4096))
}

/// `WALG_UPLOAD_DISK_CONCURRENCY`, else `WALG_UPLOAD_CONCURRENCY`. wal-g splits
/// tar packers from per-object multipart concurrency, so configs tuned for it
/// may set few uploads per object with many packers
pub fn upload_disk_concurrency(vars: &Vars) -> Result<usize> {
    let fallback = upload_concurrency(vars)? as i64;
    Ok(vars.int("WALG_UPLOAD_DISK_CONCURRENCY", fallback)?.max(1) as usize)
}

/// `WALG_DOWNLOAD_CONCURRENCY`; read before runtime construction to cap
/// worker threads for fetch-side commands
pub fn download_concurrency(vars: &Vars) -> Result<usize> {
    Ok(vars.int("WALG_DOWNLOAD_CONCURRENCY", 4)?.max(1) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    // set_var/remove_var are unsafe in edition 2024 and process-global;
    // serialize env-touching tests so they can't observe each other's writes
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    #[cfg(feature = "s3")]
    fn static_creds(c: &s3::S3Config) -> &s3::Credentials {
        use s3::CredentialSource::Static;
        let Static(cr) = &c.creds else { panic!() };
        cr
    }

    struct EnvGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
        saved: Vec<(String, Option<String>)>,
    }

    impl EnvGuard {
        fn new(vars: &[(&str, Option<&str>)]) -> Self {
            let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let saved = vars
                .iter()
                .map(|(k, v)| {
                    let prev = std::env::var(k).ok();
                    unsafe {
                        match v {
                            Some(val) => std::env::set_var(k, val),
                            None => std::env::remove_var(k),
                        }
                    }
                    (k.to_string(), prev)
                })
                .collect();
            EnvGuard { _lock: lock, saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in &self.saved {
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        }
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn parses_s3_uri() {
        let (b, p) = parse_uri_prefix("s3://my-bucket/some/prefix", "s3://").unwrap();
        assert_eq!(b, "my-bucket");
        assert_eq!(p, "some/prefix");

        let (b, p) = parse_uri_prefix("s3://just-bucket", "s3://").unwrap();
        assert_eq!(b, "just-bucket");
        assert_eq!(p, "");
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn rejects_wrong_scheme() {
        assert!(parse_uri_prefix("gs://x/y", "s3://").is_err());
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn parse_uri_prefix_trims_trailing_slash_and_rejects_empty_bucket() {
        let (b, p) = parse_uri_prefix("s3://bucket/some/prefix/", "s3://").unwrap();
        assert_eq!(b, "bucket");
        assert_eq!(p, "some/prefix");
        assert!(parse_uri_prefix("s3:///prefix", "s3://").is_err());
    }

    #[cfg(feature = "s3")]
    #[test]
    fn s3_dst_from_non_s3_src_honors_walg_aliases() {
        // file://->s3:// copy: no S3 source to inherit, so credential fields
        // come from env. Must read the same aliases as detect_storage, not just
        // the bare AWS_* names
        let vars = [
            ("AWS_REGION", None),
            ("WALG_S3_REGION", Some("eu-west-2")),
            ("AWS_ACCESS_KEY_ID", None),
            ("AWS_ACCESS_KEY", Some("AKIA_ALIAS")),
            ("AWS_SECRET_ACCESS_KEY", None),
            ("AWS_SECRET_KEY", Some("secret_alias")),
            ("AWS_SESSION_TOKEN", None),
            ("AWS_ENDPOINT_URL", None),
            ("WALG_S3_ENDPOINT", Some("http://seaweedfs:8333")),
            ("AWS_S3_FORCE_PATH_STYLE", Some("false")),
        ];
        let _g = EnvGuard::new(&vars);
        let src = StorageSettings::Fs { path: "/x".into() };
        let s = storage_from_uri(&Vars::default(), "s3://bkt/pre/fix", &src).unwrap();
        let StorageSettings::S3(c) = s else { panic!() };
        assert_eq!(c.bucket, "bkt");
        assert_eq!(c.prefix, "pre/fix");
        assert_eq!(c.region, "eu-west-2");
        assert_eq!(static_creds(&c).access_key, "AKIA_ALIAS");
        assert_eq!(static_creds(&c).secret_key, "secret_alias");
        assert_eq!(c.endpoint.as_deref(), Some("http://seaweedfs:8333"));
        assert!(!c.path_style);
    }

    #[test]
    fn vars_int_default_valid_and_malformed() {
        let key = "WALRUS_TEST_PARSE_INT";
        let v = Vars::default();
        {
            let _g = EnvGuard::new(&[(key, None)]);
            assert_eq!(v.int(key, 7).unwrap(), 7);
        }
        {
            let _g = EnvGuard::new(&[(key, Some("42"))]);
            assert_eq!(v.int(key, 7).unwrap(), 42);
        }
        {
            let _g = EnvGuard::new(&[(key, Some("-5"))]);
            assert_eq!(v.int(key, 7).unwrap(), -5);
        }
        for bad in ["abc", "", "1.5", "9999999999999999999999"] {
            let _g = EnvGuard::new(&[(key, Some(bad))]);
            assert!(v.int(key, 7).is_err(), "{bad:?} should not parse");
        }
    }

    #[test]
    fn vars_bool_tokens_and_rejection() {
        let key = "WALRUS_TEST_PARSE_BOOL";
        let v = Vars::default();
        for t in ["1", "true", "TRUE", "yes", "On"] {
            let _g = EnvGuard::new(&[(key, Some(t))]);
            assert!(v.bool(key, false).unwrap(), "{t:?} should be true");
        }
        for f in ["0", "false", "NO", "off"] {
            let _g = EnvGuard::new(&[(key, Some(f))]);
            assert!(!v.bool(key, true).unwrap(), "{f:?} should be false");
        }
        for bad in ["maybe", "", "2"] {
            let _g = EnvGuard::new(&[(key, Some(bad))]);
            assert!(v.bool(key, false).is_err(), "{bad:?} should error");
        }
        {
            let _g = EnvGuard::new(&[(key, None)]);
            assert!(v.bool(key, true).unwrap());
            assert!(!v.bool(key, false).unwrap());
        }
    }

    #[cfg(any(feature = "s3", feature = "gcs"))]
    #[test]
    fn split_bucket_prefix_variants() {
        assert_eq!(
            split_bucket_prefix("bkt/some/prefix"),
            ("bkt".into(), "some/prefix".into())
        );
        // trailing slash trimmed
        assert_eq!(
            split_bucket_prefix("bkt/some/prefix/"),
            ("bkt".into(), "some/prefix".into())
        );
        // bucket only, no slash -> empty prefix
        assert_eq!(split_bucket_prefix("bkt"), ("bkt".into(), String::new()));
    }

    #[test]
    fn storage_from_uri_file_and_bare_path() {
        let src = StorageSettings::Fs { path: "/x".into() };
        let s = storage_from_uri(&Vars::default(), "file:///tmp/dst", &src).unwrap();
        assert!(matches!(s, StorageSettings::Fs { path } if path == "/tmp/dst"));
        // bare path with no scheme falls back to fs verbatim
        let s = storage_from_uri(&Vars::default(), "/var/backups", &src).unwrap();
        assert!(matches!(s, StorageSettings::Fs { path } if path == "/var/backups"));
        let e = storage_from_uri(&Vars::default(), "az://c/p", &src).unwrap_err();
        assert!(
            e.to_string().contains("unsupported storage scheme az://"),
            "{e}"
        );
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn storage_from_uri_gs_inherits_then_falls_back_to_env() {
        // gs src carries credentials_path and disable_http2_client -> inherited, env ignored
        {
            let _g = EnvGuard::new(&[
                ("GOOGLE_APPLICATION_CREDENTIALS", Some("/env/sa.json")),
                ("WALG_GS_DISABLE_HTTP2_CLIENT", None),
            ]);
            let src = StorageSettings::Gcs(gcs::GcsConfig {
                bucket: "srcb".into(),
                prefix: "srcp".into(),
                credentials_path: Some("/src/sa.json".into()),
                endpoint: None,
                disable_http2_client: true,
            });
            let s = storage_from_uri(&Vars::default(), "gs://dstb/dst/pre", &src).unwrap();
            let StorageSettings::Gcs(c) = s else { panic!() };
            assert_eq!(c.bucket, "dstb");
            assert_eq!(c.prefix, "dst/pre");
            assert_eq!(c.credentials_path.as_deref(), Some("/src/sa.json"));
            assert!(c.disable_http2_client);
        }
        // non-gcs src -> credentials_path and disable_http2_client fall back to env
        {
            let _g = EnvGuard::new(&[
                ("GOOGLE_APPLICATION_CREDENTIALS", Some("/env/sa.json")),
                ("WALG_GS_DISABLE_HTTP2_CLIENT", None),
            ]);
            let src = StorageSettings::Fs { path: "/x".into() };
            let s = storage_from_uri(&Vars::default(), "gs://b", &src).unwrap();
            let StorageSettings::Gcs(c) = s else { panic!() };
            assert_eq!(c.bucket, "b");
            assert_eq!(c.prefix, "");
            assert_eq!(c.credentials_path.as_deref(), Some("/env/sa.json"));
            assert!(!c.disable_http2_client);
        }
        {
            let _g = EnvGuard::new(&[("WALG_GS_DISABLE_HTTP2_CLIENT", Some("true"))]);
            let src = StorageSettings::Fs { path: "/x".into() };
            let s = storage_from_uri(&Vars::default(), "gs://b", &src).unwrap();
            let StorageSettings::Gcs(c) = s else { panic!() };
            assert!(c.disable_http2_client);
        }
        {
            let _g = EnvGuard::new(&[("WALG_GS_DISABLE_HTTP2_CLIENT", Some("bogus"))]);
            let src = StorageSettings::Fs { path: "/x".into() };
            assert!(storage_from_uri(&Vars::default(), "gs://b", &src).is_err());
        }
    }

    #[cfg(feature = "s3")]
    #[test]
    fn storage_from_uri_s3_inherits_credentials_from_s3_src() {
        // S3 source -> every credential field copied, env not consulted
        let _g = EnvGuard::new(&[
            ("AWS_REGION", None),
            ("AWS_ACCESS_KEY_ID", None),
            ("AWS_SECRET_ACCESS_KEY", None),
        ]);
        let src = StorageSettings::S3(s3::S3Config {
            bucket: "srcb".into(),
            prefix: "srcp".into(),
            region: "ap-south-1".into(),
            creds: s3::CredentialSource::Static(s3::Credentials {
                access_key: "AKIASRC".into(),
                secret_key: "secretsrc".into(),
                session_token: Some("toksrc".into()),
                expires_at: None,
            }),
            endpoint: Some("http://ceph:7480".into()),
            path_style: true,
        });
        let s = storage_from_uri(&Vars::default(), "s3://dstb/dst", &src).unwrap();
        let StorageSettings::S3(c) = s else { panic!() };
        assert_eq!(c.bucket, "dstb");
        assert_eq!(c.prefix, "dst");
        assert_eq!(c.region, "ap-south-1");
        assert_eq!(static_creds(&c).access_key, "AKIASRC");
        assert_eq!(static_creds(&c).secret_key, "secretsrc");
        assert_eq!(static_creds(&c).session_token.as_deref(), Some("toksrc"));
        assert_eq!(c.endpoint.as_deref(), Some("http://ceph:7480"));
    }

    #[cfg(all(feature = "s3", feature = "gcs"))]
    #[test]
    fn detect_storage_arms() {
        // file prefix wins
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", Some("/srv/wal")),
                ("WALG_S3_PREFIX", None),
                ("WALG_GS_PREFIX", None),
            ]);
            let s = detect_storage(&Vars::default()).unwrap();
            assert!(matches!(s, StorageSettings::Fs { path } if path == "/srv/wal"));
        }
        // s3 prefix with credential env
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", None),
                ("WALG_S3_PREFIX", Some("s3://mybkt/walg")),
                ("WALG_GS_PREFIX", None),
                ("AWS_REGION", Some("us-west-1")),
                ("WALG_S3_REGION", None),
                ("AWS_ACCESS_KEY_ID", Some("AKID")),
                ("AWS_ACCESS_KEY", None),
                ("AWS_SECRET_ACCESS_KEY", Some("SEKRIT")),
                ("AWS_SECRET_KEY", None),
                ("AWS_SESSION_TOKEN", None),
                ("AWS_ENDPOINT_URL", None),
                ("WALG_S3_ENDPOINT", None),
            ]);
            let s = detect_storage(&Vars::default()).unwrap();
            let StorageSettings::S3(c) = s else { panic!() };
            assert_eq!(c.bucket, "mybkt");
            assert_eq!(c.prefix, "walg");
            assert_eq!(c.region, "us-west-1");
            assert_eq!(static_creds(&c).access_key, "AKID");
            assert_eq!(static_creds(&c).secret_key, "SEKRIT");
        }
        // s3 prefix, no static keys -> IMDS credential source (no network here,
        // the provider only builds its client)
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", None),
                ("WALG_S3_PREFIX", Some("s3://mybkt")),
                ("WALG_GS_PREFIX", None),
                ("AWS_ACCESS_KEY_ID", None),
                ("AWS_ACCESS_KEY", None),
                ("AWS_SECRET_ACCESS_KEY", None),
                ("AWS_SECRET_KEY", None),
                ("AWS_EC2_METADATA_DISABLED", None),
            ]);
            let s = detect_storage(&Vars::default()).unwrap();
            let StorageSettings::S3(c) = s else { panic!() };
            assert!(matches!(c.creds, s3::CredentialSource::Imds(_)));
        }
        // s3 prefix, no static keys, IMDS disabled -> error
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", None),
                ("WALG_S3_PREFIX", Some("s3://mybkt")),
                ("WALG_GS_PREFIX", None),
                ("AWS_ACCESS_KEY_ID", None),
                ("AWS_ACCESS_KEY", None),
                ("AWS_SECRET_ACCESS_KEY", None),
                ("AWS_SECRET_KEY", None),
                ("AWS_EC2_METADATA_DISABLED", Some("true")),
            ]);
            assert!(detect_storage(&Vars::default()).is_err());
        }
        // gs prefix, credentials path from env (path not opened here)
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", None),
                ("WALG_S3_PREFIX", None),
                ("WALG_GS_PREFIX", Some("gs://gbkt/walg/")),
                ("GOOGLE_APPLICATION_CREDENTIALS", Some("/creds/sa.json")),
                ("WALG_GS_DISABLE_HTTP2_CLIENT", Some("on")),
            ]);
            let s = detect_storage(&Vars::default()).unwrap();
            let StorageSettings::Gcs(c) = s else { panic!() };
            assert_eq!(c.bucket, "gbkt");
            assert_eq!(c.prefix, "walg");
            assert_eq!(c.credentials_path.as_deref(), Some("/creds/sa.json"));
            assert!(c.disable_http2_client);
        }
        // two backends -> error, not first match
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", Some("/srv/wal")),
                ("WALG_S3_PREFIX", None),
                ("WALG_GS_PREFIX", Some("gs://gbkt/walg/")),
            ]);
            let e = detect_storage(&Vars::default()).unwrap_err();
            assert!(
                e.to_string().contains("WALG_FILE_PREFIX, WALG_GS_PREFIX"),
                "{e}"
            );
        }
        // nothing configured -> error
        {
            let _g = EnvGuard::new(&[
                ("WALG_FILE_PREFIX", None),
                ("WALG_S3_PREFIX", None),
                ("WALG_GS_PREFIX", None),
            ]);
            assert!(detect_storage(&Vars::default()).is_err());
        }
    }

    #[cfg(all(feature = "s3", feature = "gcs"))]
    #[test]
    fn build_storage_for_each_backend() {
        let dir = tempfile::tempdir().unwrap();
        // fs: no retry wrapper
        let fs = Settings::build_storage_for(
            &StorageSettings::Fs {
                path: dir.path().to_string_lossy().into(),
            },
            RetryPolicy::default(),
        )
        .unwrap();
        assert!(fs.describe().starts_with("file://"));

        // s3: client construction only, no IO
        let s3 = Settings::build_storage_for(
            &StorageSettings::S3(s3::S3Config {
                bucket: "b".into(),
                prefix: "p".into(),
                region: "us-east-1".into(),
                creds: s3::CredentialSource::Static(s3::Credentials {
                    access_key: "AKID".into(),
                    secret_key: "sek".into(),
                    session_token: None,
                    expires_at: None,
                }),
                endpoint: None,
                path_style: false,
            }),
            RetryPolicy::default(),
        )
        .unwrap();
        assert_eq!(s3.describe(), "s3://b/p");

        // gcs: a credentials file lets new() succeed without env or network
        // (avoids racing the gcs WALG_GS_ENDPOINT unit test)
        let sa = dir.path().join("sa.json");
        std::fs::write(&sa, r#"{"client_email":"x@y","private_key":"dummy"}"#).unwrap();
        let gcs = Settings::build_storage_for(
            &StorageSettings::Gcs(gcs::GcsConfig {
                bucket: "gb".into(),
                prefix: "gp".into(),
                credentials_path: Some(sa.to_string_lossy().into()),
                endpoint: None,
                disable_http2_client: false,
            }),
            RetryPolicy::default(),
        )
        .unwrap();
        assert_eq!(gcs.describe(), "gs://gb/gp");
    }

    #[test]
    fn build_dst_storage_resolves_uri() {
        let dir = tempfile::tempdir().unwrap();
        let settings = Settings {
            storage: StorageSettings::Fs {
                path: dir.path().to_string_lossy().into(),
            },
            ..Settings::default()
        };
        let dst = settings
            .build_dst_storage(
                &Vars::default(),
                &format!("file://{}", dir.path().display()),
            )
            .unwrap();
        assert!(dst.describe().starts_with("file://"));

        // build_storage (instance) rides the same path
        assert!(
            settings
                .build_storage()
                .unwrap()
                .describe()
                .starts_with("file://")
        );
    }

    #[test]
    fn delta_settings_origin_and_steps() {
        let keys = [
            "WALG_DELTA_MAX_STEPS",
            "WALG_DELTA_ORIGIN",
            "WALG_DELTA_FROM_NAME",
            "WALG_DELTA_FROM_USER_DATA",
        ];
        let clear: Vec<(&str, Option<&str>)> = keys.iter().map(|k| (*k, None)).collect();
        // Unset → disabled, LATEST semantics
        {
            let _g = EnvGuard::new(&clear);
            let d = DeltaSettings::resolve(&Vars::default()).unwrap();
            assert!(!d.enabled());
            assert!(!d.from_full);
            assert_eq!(d.max_steps, 0);
        }
        // LATEST_FULL with steps
        {
            let mut v = clear.clone();
            v[0] = ("WALG_DELTA_MAX_STEPS", Some("3"));
            v[1] = ("WALG_DELTA_ORIGIN", Some("LATEST_FULL"));
            let _g = EnvGuard::new(&v);
            let d = DeltaSettings::resolve(&Vars::default()).unwrap();
            assert!(d.enabled());
            assert!(d.from_full);
            assert_eq!(d.max_steps, 3);
        }
        // Explicit LATEST → not from_full
        {
            let mut v = clear.clone();
            v[1] = ("WALG_DELTA_ORIGIN", Some("LATEST"));
            let _g = EnvGuard::new(&v);
            assert!(!DeltaSettings::resolve(&Vars::default()).unwrap().from_full);
        }
        // Garbage origin → error
        {
            let mut v = clear.clone();
            v[1] = ("WALG_DELTA_ORIGIN", Some("SIDEWAYS"));
            let _g = EnvGuard::new(&v);
            assert!(DeltaSettings::resolve(&Vars::default()).is_err());
        }
    }

    #[tokio::test]
    async fn throttle_wraps_reader_when_rate_limited() {
        use tokio::io::AsyncReadExt;
        let payload = vec![7u8; 64];
        let mk = || -> crate::compression::AsyncReader {
            Box::pin(std::io::Cursor::new(payload.clone()))
        };
        // non-zero limits take the RateLimited-wrapping arm; bytes pass through
        let s = Settings {
            network_rate_limit: 1 << 20,
            disk_rate_limit: 1 << 20,
            ..Default::default()
        };
        for mut r in [s.throttle_network(mk()), s.throttle_disk(mk())] {
            let mut got = Vec::new();
            r.read_to_end(&mut got).await.unwrap();
            assert_eq!(got, payload);
        }
    }

    #[cfg(feature = "s3")]
    #[test]
    fn s3_credentials_incomplete_static_is_error() {
        // access key without its secret is a hard error, never a silent IMDS
        // fallback
        let _g = EnvGuard::new(&[
            ("AWS_ACCESS_KEY_ID", Some("AKIAEXAMPLE")),
            ("AWS_ACCESS_KEY", None),
            ("AWS_SECRET_ACCESS_KEY", None),
            ("AWS_SECRET_KEY", None),
        ]);
        assert!(s3_credentials(&Vars::default(), None).is_err());
    }

    #[cfg(feature = "s3")]
    #[test]
    fn s3_reads_aws_endpoint_name() {
        let _g = EnvGuard::new(&[
            ("WALG_FILE_PREFIX", None),
            ("WALG_GS_PREFIX", None),
            ("WALG_S3_PREFIX", Some("s3://bkt")),
            ("AWS_ENDPOINT_URL", None),
            ("WALG_S3_ENDPOINT", None),
            ("AWS_ENDPOINT", Some("http://seaweedfs:8333")),
            ("AWS_REGION", Some("us-east-1")),
            ("AWS_ACCESS_KEY_ID", Some("k")),
            ("AWS_SECRET_ACCESS_KEY", Some("s")),
        ]);
        let s = detect_storage(&Vars::default()).unwrap();
        let StorageSettings::S3(c) = s else { panic!() };
        assert_eq!(c.endpoint.as_deref(), Some("http://seaweedfs:8333"));
    }

    #[test]
    fn config_file_env_wins_file_fills_gaps() {
        // viper AutomaticEnv: env overrides the file; unset keys come from file
        let _g = EnvGuard::new(&[
            ("WALG_S3_PREFIX", Some("s3://envbkt")), // set in env: env wins
            ("AWS_REGION", None),                    // unset: file supplies
            ("AWS_ACCESS_KEY_ID", None),
        ]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal-g.env");
        std::fs::write(
            &path,
            "# region + key, prefix also in env\n\
             WALG_S3_PREFIX=s3://filebkt\n\
             \n\
             export AWS_REGION=eu-west-3\n\
             AWS_ACCESS_KEY_ID=\"quoted\"\n",
        )
        .unwrap();
        let vars = Vars::load(&path).unwrap();
        assert_eq!(vars.get("WALG_S3_PREFIX").as_deref(), Some("s3://envbkt"));
        assert_eq!(vars.get("AWS_REGION").as_deref(), Some("eu-west-3"));
        assert_eq!(vars.get("AWS_ACCESS_KEY_ID").as_deref(), Some("quoted"));
    }

    #[cfg(not(feature = "s3"))]
    #[test]
    fn s3_without_feature_is_error_not_fallthrough() {
        let _g = EnvGuard::new(&[
            ("WALG_FILE_PREFIX", None),
            ("WALG_S3_PREFIX", Some("s3://b/p")),
        ]);
        let err = detect_storage(&Vars::default()).unwrap_err();
        assert!(err.to_string().contains("`s3` feature"), "{err}");
        let src = StorageSettings::Fs { path: "/x".into() };
        assert!(storage_from_uri(&Vars::default(), "s3://b/p", &src).is_err());
    }

    #[cfg(not(feature = "zstd"))]
    #[test]
    fn compression_without_feature_is_error() {
        let _g = EnvGuard::new(&[
            ("WALG_FILE_PREFIX", Some("/tmp/walrus-resolve")),
            ("WALG_S3_PREFIX", None),
            ("WALG_GS_PREFIX", None),
            ("WALG_COMPRESSION_METHOD", Some("zstd")),
        ]);
        let err = Settings::resolve(&Vars::default(), None).unwrap_err();
        assert!(err.to_string().contains("`zstd` feature"), "{err}");
    }

    #[cfg(not(feature = "gcs"))]
    #[test]
    fn gcs_without_feature_is_error_not_fallthrough() {
        let _g = EnvGuard::new(&[
            ("WALG_FILE_PREFIX", None),
            ("WALG_S3_PREFIX", None),
            ("WALG_GS_PREFIX", Some("gs://b/p")),
        ]);
        let err = detect_storage(&Vars::default()).unwrap_err();
        assert!(err.to_string().contains("`gcs` feature"), "{err}");
        let src = StorageSettings::Fs { path: "/x".into() };
        assert!(storage_from_uri(&Vars::default(), "gs://b/p", &src).is_err());
    }

    #[test]
    fn resolve_compression_direct_io_and_prefetch_dir() {
        let resolve = |extra: &[(&str, Option<&str>)]| {
            let mut vars = vec![
                ("WALG_FILE_PREFIX", Some("/tmp/walrus-resolve")),
                ("WALG_S3_PREFIX", None),
                ("WALG_GS_PREFIX", None),
                ("WALG_COMPRESSION_METHOD", None),
                ("WALG_DIRECT_IO", None),
                ("WALG_DIRECT_IO_BLOCK_COUNT", None),
                ("WALG_PREFETCH_DIR", Some("")),
                ("WALG_PREWARM_DIR", Some("")),
            ];
            vars.extend_from_slice(extra);
            let _g = EnvGuard::new(&vars);
            Settings::resolve(&Vars::default(), None)
        };
        let s = resolve(&[]).unwrap();
        assert_eq!(s.compression, compression::Method::default());
        let s = resolve(&[("WALG_COMPRESSION_METHOD", Some("none"))]).unwrap();
        assert_eq!(s.compression, compression::Method::None);
        assert_eq!(s.direct_io_block, None);
        assert_eq!(s.prefetch_dir, None);
        assert_eq!(s.prewarm_dir, None);
        let s = resolve(&[
            ("WALG_DIRECT_IO", Some("true")),
            ("WALG_PREFETCH_DIR", Some("/p")),
            ("WALG_PREWARM_DIR", Some("/w")),
        ]);
        if cfg!(target_os = "linux") {
            let s = s.unwrap();
            assert_eq!(s.direct_io_block, Some(1024 * 4096));
            assert_eq!(s.prefetch_dir.as_deref(), Some(std::path::Path::new("/p")));
            assert_eq!(s.prewarm_dir.as_deref(), Some(std::path::Path::new("/w")));
        } else {
            let err = s.unwrap_err();
            assert!(err.to_string().contains("requires Linux"), "{err}");
        }
        for bad in [
            [("WALG_COMPRESSION_METHOD", Some("bogus"))].as_slice(),
            &[
                ("WALG_DIRECT_IO", Some("on")),
                ("WALG_DIRECT_IO_BLOCK_COUNT", Some("0")),
            ],
        ] {
            assert!(resolve(bad).is_err(), "{bad:?}");
        }
    }
}
