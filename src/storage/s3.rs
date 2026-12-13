//! S3 backend, hand-rolled SigV4 request signing (see `s3_signing_headers`)
//!
//! UNSIGNED-PAYLOAD on HTTPS so we don't buffer or hash request bodies
//!
//! Env vars: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN,
//! AWS_REGION (default us-east-1), endpoint from AWS_ENDPOINT_URL / AWS_ENDPOINT
//! / WALG_S3_ENDPOINT, path-style from AWS_S3_FORCE_PATH_STYLE. Without static
//! keys, credentials come from the EC2 metadata service (see [`super::creds`])

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_lc_rs::{digest, hmac};
use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt, stream};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::Client;
use tokio::io::AsyncReadExt;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::io::StreamReader;
use url::Url;

pub use super::creds::{CredentialSource, Credentials, ImdsProvider};
use super::{
    AsyncReader, CopySource, ObjectMeta, ObjectStream, PutIfAbsentOutcome, Result, Storage,
    StorageError, UploadBody,
};
use crate::retry::{RetryPolicy, with_retry};
use crate::time::Timestamp;

const MULTIPART_THRESHOLD: u64 = 32 * 1024 * 1024;
const PART_SIZE: usize = 8 * 1024 * 1024;

/// Parts kept in flight across every concurrent multipart upload, capped by a
/// per-backend permit pool. Shared so a single stream and an N-way fan-out
/// converge on the same aggregate in-flight budget: deep enough to hide per-part
/// network RTT behind compression, bounded so resident part buffers stay at
/// MAX_INFLIGHT_PARTS × PART_SIZE regardless of stream count. One S3 PUT
/// stream runs ~70 MB/s, so 32 parts are needed to fill a 15 Gbps NIC
const MAX_INFLIGHT_PARTS: usize = 32;

/// Path component encoding per SigV4 spec
/// Same set as URL path-segment, but '/' kept literal
const PATH_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~')
    .remove(b'/');

const QUERY_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

#[derive(Debug, Clone)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub creds: CredentialSource,
    pub endpoint: Option<String>,
    pub force_path_style: bool,
}

pub struct S3Storage {
    cfg: S3Config,
    client: Client,
    base: String,
    retry_policy: RetryPolicy,
    /// In-flight part budget shared across all concurrent multipart uploads
    part_permits: Arc<Semaphore>,
}

impl S3Storage {
    pub fn new(cfg: S3Config) -> Result<Self> {
        Self::with_retry_policy(cfg, RetryPolicy::default())
    }

    pub fn with_retry_policy(cfg: S3Config, retry_policy: RetryPolicy) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(crate::storage::CONNECT_TIMEOUT)
            .read_timeout(crate::storage::READ_TIMEOUT)
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| StorageError::Config(e.to_string()))?;
        let base = build_base_url(&cfg);
        Ok(Self {
            cfg,
            client,
            base,
            retry_policy,
            part_permits: Arc::new(Semaphore::new(MAX_INFLIGHT_PARTS)),
        })
    }

    fn full_key(&self, key: &str) -> String {
        super::join_prefix_key(&self.cfg.prefix, key)
    }

    /// Cheap clone of the request context (shared `Client`, copied config, same
    /// permit pool) so a per-part PUT can run as its own `'static` task instead
    /// of borrowing `&self`
    fn worker(&self) -> S3Storage {
        S3Storage {
            cfg: self.cfg.clone(),
            client: self.client.clone(),
            base: self.base.clone(),
            retry_policy: self.retry_policy,
            part_permits: self.part_permits.clone(),
        }
    }

    /// Server-side copy identity: same endpoint/region + same credential.
    /// Conservative: AWS allows cross-region CopyObject, but mismatched
    /// region ids fall back to stream-through rather than risk custom
    /// endpoints (seaweedfs, ceph) that don't
    fn backend_id(&self) -> String {
        format!(
            "s3:{}:{}",
            self.cfg.endpoint.as_deref().unwrap_or(&self.cfg.region),
            self.cfg.creds.identity(),
        )
    }

    /// Request URL with the query baked in, so the string the signer signs and
    /// the string reqwest sends are byte-identical (both read path+query off
    /// this one `Url`). Path-style endpoints carry the bucket in `base`, so it
    /// lands in the signed path automatically.
    fn build_url(&self, key_path: &str, query: &[(&str, &str)]) -> Result<Url> {
        let mut s = if key_path.is_empty() {
            self.base.clone()
        } else {
            format!(
                "{}/{}",
                self.base,
                utf8_percent_encode(key_path, PATH_ENCODE)
            )
        };
        if !query.is_empty() {
            s.push('?');
            let qs = query
                .iter()
                .map(|(k, v)| {
                    format!(
                        "{}={}",
                        utf8_percent_encode(k, QUERY_ENCODE),
                        utf8_percent_encode(v, QUERY_ENCODE)
                    )
                })
                .collect::<Vec<_>>()
                .join("&");
            s.push_str(&qs);
        }
        Url::parse(&s).map_err(|e| StorageError::Config(format!("bad url {s}: {e}")))
    }

    async fn signed_request(
        &self,
        method: &str,
        key_path: &str,
        query: &[(&str, &str)],
        body: Bytes,
        extra_headers: &[(&str, &str)],
    ) -> Result<reqwest::Response> {
        let url = self.build_url(key_path, query)?;
        let creds = self.cfg.creds.get().await?;
        let signed = s3_signing_headers(
            &creds,
            &self.cfg.region,
            method,
            url.as_str(),
            extra_headers,
            SystemTime::now(),
        )?;

        let mut req = self.client.request(
            method
                .parse()
                .map_err(|_| StorageError::Config(format!("bad method {method}")))?,
            url,
        );
        // headers we set and sign; host is derived from the URI by the signer
        // and set on the wire by reqwest, so it isn't threaded through here
        for (k, v) in extra_headers {
            req = req.header(*k, *v);
        }
        // signer output: authorization, x-amz-date, x-amz-content-sha256, and
        // x-amz-security-token when the credential carries a session token
        for (k, v) in &signed {
            req = req.header(k.as_str(), v.as_str());
        }
        let req = if body.is_empty() { req } else { req.body(body) };
        let resp = req.send().await?;
        Ok(resp)
    }

    async fn put_single(&self, key: &str, body: Bytes) -> Result<()> {
        let resp = self
            .signed_request("PUT", &self.full_key(key), &[], body, &[])
            .await?;
        check_status(resp).await?;
        Ok(())
    }

    /// Single PUT retrying transients in place; `body` is buffered so replayable,
    /// matching multipart's per-part retry
    async fn put_single_retrying(&self, key: &str, body: Bytes) -> Result<()> {
        with_retry(&self.retry_policy, StorageError::is_transient, || {
            let body = body.clone();
            async move { self.put_single(key, body).await }
        })
        .await
    }

    /// One conditional (create-if-absent) PUT of an already-buffered body.
    async fn put_if_absent_once(&self, key: &str, body: Bytes) -> Result<PutIfAbsentOutcome> {
        let resp = self
            .signed_request(
                "PUT",
                &self.full_key(key),
                &[],
                body,
                &[("if-none-match", "*")],
            )
            .await?;
        if matches!(
            resp.status(),
            reqwest::StatusCode::PRECONDITION_FAILED | reqwest::StatusCode::CONFLICT
        ) {
            return Ok(PutIfAbsentOutcome::AlreadyExists);
        }
        check_status(resp).await?;
        Ok(PutIfAbsentOutcome::Created)
    }

    /// PUT one already-buffered part, retrying transients in place (the buffer
    /// is owned so the body replays without re-reading source). Returns the
    /// part's ETag for the completion manifest
    async fn put_one_part(
        &self,
        key_full: &str,
        part_no: u32,
        upload_id: &str,
        chunk: Bytes,
    ) -> Result<String> {
        let part_no_str = part_no.to_string();
        with_retry(&self.retry_policy, StorageError::is_transient, || async {
            let resp = self
                .signed_request(
                    "PUT",
                    key_full,
                    &[
                        ("partNumber", part_no_str.as_str()),
                        ("uploadId", upload_id),
                    ],
                    chunk.clone(),
                    &[],
                )
                .await?;
            let resp = check_status(resp).await?;
            let etag = resp
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| StorageError::InvalidResponse("missing ETag".into()))?
                .to_string();
            Ok::<String, StorageError>(etag)
        })
        .await
    }

    async fn put_multipart(&self, key: &str, mut body: AsyncReader) -> Result<()> {
        // initiate
        let init_resp = self
            .signed_request(
                "POST",
                &self.full_key(key),
                &[("uploads", "")],
                Bytes::new(),
                &[],
            )
            .await?;
        let init_resp = check_status(init_resp).await?;
        let init_body = init_resp.text().await?;
        let upload_id = first_tag_text(&init_body, "UploadId").ok_or_else(|| {
            StorageError::InvalidResponse("missing UploadId in CreateMultipartUpload".into())
        })?;

        // Pipeline parts: fill one PART_SIZE buffer (reads stay sequential, so
        // byte boundaries match the serial path), spawn its PUT under a shared
        // in-flight permit, then read the next part while prior PUTs run. The
        // permit pool overlaps compression with several concurrent PUTs and
        // bounds aggregate in-flight parts across streams. PUTs finish out of
        // order, so collected ETags are sorted by partNumber before completion
        let ctx = Arc::new(self.worker());
        let key_full = Arc::new(self.full_key(key));
        let upload_id = Arc::new(upload_id);
        let mut join: JoinSet<Result<(u32, String)>> = JoinSet::new();
        let mut part_no: u32 = 0;
        let mut read_result: Result<()> = Ok(());

        'read: loop {
            let mut buf = BytesMut::with_capacity(PART_SIZE);
            while buf.len() < PART_SIZE {
                match body.read_buf(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) => {
                        read_result = Err(e.into());
                        break 'read;
                    }
                }
            }
            let filled = buf.len();
            if filled == 0 && part_no > 0 {
                break;
            }
            part_no += 1;
            let chunk = buf.freeze();

            // Acquire before spawning so reading backpressures once the budget
            // is exhausted, capping resident part buffers
            let permit = match self.part_permits.clone().acquire_owned().await {
                Ok(p) => p,
                Err(_) => {
                    read_result = Err(StorageError::Config("part permit pool closed".into()));
                    break;
                }
            };
            let ctx = ctx.clone();
            let key_full = key_full.clone();
            let upload_id = upload_id.clone();
            join.spawn(async move {
                let _permit = permit;
                let etag = ctx
                    .put_one_part(&key_full, part_no, &upload_id, chunk)
                    .await?;
                Ok((part_no, etag))
            });

            if filled < PART_SIZE {
                break;
            }
        }

        // Drain finished PUTs; on the first failure (read error or part PUT)
        // stop collecting, cancel the siblings still in flight, then abort the
        // whole upload so no parts outlive the aborted multipart
        let mut parts: Vec<(u32, String)> = Vec::with_capacity(part_no as usize);
        let mut first_err = read_result.err();
        if first_err.is_none() {
            while let Some(joined) = join.join_next().await {
                match joined {
                    Ok(Ok(pe)) => parts.push(pe),
                    Ok(Err(e)) => {
                        first_err = Some(e);
                        break;
                    }
                    Err(je) => {
                        first_err = Some(StorageError::Transport(format!(
                            "multipart part task: {je}"
                        )));
                        break;
                    }
                }
            }
        }
        if let Some(e) = first_err {
            join.shutdown().await;
            let _ = self.abort_multipart(key, &upload_id).await;
            return Err(e);
        }

        // CompleteMultipartUpload lists every part sorted by partNumber
        parts.sort_by_key(|(n, _)| *n);
        let mut xml = String::from("<CompleteMultipartUpload>");
        for (n, etag) in &parts {
            xml.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                n, etag
            ));
        }
        xml.push_str("</CompleteMultipartUpload>");
        let resp = self
            .signed_request(
                "POST",
                &self.full_key(key),
                &[("uploadId", upload_id.as_str())],
                Bytes::from(xml),
                &[("content-type", "application/xml")],
            )
            .await?;
        check_status(resp).await?;
        Ok(())
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let resp = self
            .signed_request(
                "DELETE",
                &self.full_key(key),
                &[("uploadId", upload_id)],
                Bytes::new(),
                &[],
            )
            .await?;
        let _ = resp.status();
        Ok(())
    }
}

#[async_trait]
impl Storage for S3Storage {
    fn describe(&self) -> String {
        format!("s3://{}/{}", self.cfg.bucket, self.cfg.prefix)
    }

    async fn put(&self, key: &str, body: AsyncReader, size_hint: Option<u64>) -> Result<()> {
        // Small uploads need only one PUT; multipart needs create and complete too
        match UploadBody::read(body, size_hint, MULTIPART_THRESHOLD).await? {
            UploadBody::Buffered(body) => self.put_single_retrying(key, body).await,
            UploadBody::Stream(body) => self.put_multipart(key, body).await,
        }
    }

    async fn put_if_absent(
        &self,
        key: &str,
        body: AsyncReader,
        size_hint: Option<u64>,
    ) -> Result<PutIfAbsentOutcome> {
        // A conditional PUT needs a rewindable body and bypasses the multipart
        // manager, so buffer it. WAL segments compress well under the multipart
        // threshold; a body over it is rejected rather than silently split (a
        // multipart create-if-absent write is not atomic).
        let UploadBody::Buffered(body) =
            UploadBody::read(body, size_hint, MULTIPART_THRESHOLD).await?
        else {
            return Err(StorageError::Config(format!(
                "put_if_absent body exceeds single-PUT limit {MULTIPART_THRESHOLD} B"
            )));
        };
        with_retry(&self.retry_policy, StorageError::is_transient, || {
            let body = body.clone();
            async move { self.put_if_absent_once(key, body).await }
        })
        .await
    }

    async fn get(&self, key: &str) -> Result<AsyncReader> {
        let resp = with_retry(&self.retry_policy, StorageError::is_transient, || async {
            let resp = self
                .signed_request("GET", &self.full_key(key), &[], Bytes::new(), &[])
                .await?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                return Err(StorageError::NotFound(key.to_string()));
            }
            check_status(resp).await
        })
        .await?;
        let stream = resp
            .bytes_stream()
            .map_err(|e| std::io::Error::other(e.to_string()));
        Ok(Box::pin(StreamReader::new(stream)))
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        with_retry(&self.retry_policy, StorageError::is_transient, || async {
            let resp = self
                .signed_request("HEAD", &self.full_key(key), &[], Bytes::new(), &[])
                .await?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok(false);
            }
            check_status(resp).await.map(|_| true)
        })
        .await
    }

    async fn list(&self, prefix: &str) -> Result<ObjectStream> {
        let full_prefix = self.full_key(prefix);
        let cfg = self.cfg.clone();
        let client = self.client.clone();
        let base = self.base.clone();
        let retry_policy = self.retry_policy;
        let part_permits = self.part_permits.clone();

        let s = stream::unfold(
            (Some(String::new()), full_prefix, cfg, client, base),
            move |(token, prefix, cfg, client, base)| {
                // list only issues GETs; the reconstructed handle shares the
                // real permit pool but never reaches the multipart path
                let part_permits = part_permits.clone();
                async move {
                    let token = token?;
                    let s = S3Storage {
                        cfg: cfg.clone(),
                        client: client.clone(),
                        base: base.clone(),
                        retry_policy,
                        part_permits,
                    };
                    let q: [(&str, &str); _] = [
                        ("list-type", "2"),
                        ("prefix", prefix.as_str()),
                        ("continuation-token", token.as_str()),
                    ];
                    let q = if token.is_empty() { &q[..2] } else { &q[..] };
                    let page = with_retry(&retry_policy, StorageError::is_transient, || async {
                        let resp = s.signed_request("GET", "", q, Bytes::new(), &[]).await?;
                        Ok(check_status(resp).await?.text().await?)
                    })
                    .await;
                    let body = match page {
                        Ok(b) => b,
                        Err(e) => return Some((Err(e), (None, prefix, cfg, client, base))),
                    };
                    match parse_list_v2(&body, &cfg.prefix) {
                        Ok((objects, next)) => {
                            let next_state = (next, prefix, cfg, client, base);
                            Some((Ok(objects), next_state))
                        }
                        Err(e) => Some((Err(e), (None, prefix, cfg, client, base))),
                    }
                }
            },
        )
        .flat_map(|res| match res {
            Ok(v) => stream::iter(v.into_iter().map(Ok)).left_stream(),
            Err(e) => stream::iter(std::iter::once(Err(e))).right_stream(),
        });

        Ok(Box::pin(s))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        with_retry(&self.retry_policy, StorageError::is_transient, || async {
            let resp = self
                .signed_request("DELETE", &self.full_key(key), &[], Bytes::new(), &[])
                .await?;
            let st = resp.status();
            if st.is_success() || st == reqwest::StatusCode::NOT_FOUND {
                Ok(())
            } else {
                let body = resp.text().await.unwrap_or_default();
                Err(StorageError::Http {
                    status: st.as_u16(),
                    body: format!("delete {key}: {body}"),
                })
            }
        })
        .await
    }

    fn copy_source(&self, key: &str) -> Option<CopySource> {
        Some(CopySource {
            backend: self.backend_id(),
            bucket: self.cfg.bucket.clone(),
            key: self.full_key(key),
        })
    }

    async fn copy_within(&self, src: &CopySource, dst_key: &str) -> Result<()> {
        if src.backend != self.backend_id() {
            return Err(StorageError::Unimplemented("copy_within backend mismatch"));
        }
        // CopyObject caps at 5 GiB per request; larger sources fail with 400
        // and caller falls back to stream-through
        let header = copy_source_header(&src.bucket, &src.key);
        // CopyObject can be retried after a lost response
        with_retry(&self.retry_policy, StorageError::is_transient, || async {
            let resp = self
                .signed_request(
                    "PUT",
                    &self.full_key(dst_key),
                    &[],
                    Bytes::new(),
                    &[("x-amz-copy-source", header.as_str())],
                )
                .await?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                return Err(StorageError::NotFound(src.key.clone()));
            }
            let resp = check_status(resp).await?;
            copy_object_result(&resp.text().await?)
        })
        .await
    }
}

/// x-amz-copy-source value: /bucket/key, key path-encoded per SigV4
fn copy_source_header(bucket: &str, key: &str) -> String {
    format!("/{}/{}", bucket, utf8_percent_encode(key, PATH_ENCODE))
}

/// CopyObject can return 200 with <Error> in response body. Treat these errors
/// as 500 so copy_within retries, as AWS recommends
fn copy_object_result(body: &str) -> Result<()> {
    if body.contains("<CopyObjectResult") {
        Ok(())
    } else {
        Err(StorageError::Http {
            status: 500,
            body: format!("copy object: {body}"),
        })
    }
}

fn build_base_url(cfg: &S3Config) -> String {
    if let Some(ep) = &cfg.endpoint {
        let ep = ep.trim_end_matches('/');
        if cfg.force_path_style {
            format!("{}/{}", ep, cfg.bucket)
        } else {
            // virtual-host style on custom endpoint: prepend bucket
            // most setups (seaweedfs, ceph) want path-style; default conservatively path
            format!("{}/{}", ep, cfg.bucket)
        }
    } else {
        format!("https://{}.s3.{}.amazonaws.com", cfg.bucket, cfg.region)
    }
}

const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

fn hmac_sha256(key: &[u8], data: &[u8]) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(digest::digest(&digest::SHA256, data))
}

/// SigV4 headers (authorization, x-amz-date, x-amz-content-sha256, and
/// x-amz-security-token when a session token is present) for one request.
/// `url` must be byte-identical to the wire URL. S3 specifics: single
/// percent-encoding (path+query already encoded by `build_url`, never
/// re-encoded here), UNSIGNED-PAYLOAD, no path normalization. Explicit
/// credentials only, never profile discovery.
///
/// host is omitted from the result: it's signed but reqwest sets it on the
/// wire from the URL authority. `extra_headers` are signed but returned by
/// the caller, not here.
fn s3_signing_headers(
    creds: &Credentials,
    region: &str,
    method: &str,
    url: &str,
    extra_headers: &[(&str, &str)],
    time: SystemTime,
) -> Result<Vec<(String, String)>> {
    let parsed =
        Url::parse(url).map_err(|e| StorageError::Auth(format!("sigv4 url {url}: {e}")))?;
    let host = match parsed.port() {
        Some(p) => format!("{}:{p}", parsed.host_str().unwrap_or_default()),
        None => parsed.host_str().unwrap_or_default().to_string(),
    };

    let dt = Timestamp::from(time);
    let amz_date = dt.basic();
    let date_stamp = dt.basic_date();
    let scope = format!("{date_stamp}/{region}/s3/aws4_request");

    // headers to sign: auto headers + caller extras, lowercased, value-trimmed
    let mut signed: Vec<(String, String)> = vec![
        ("host".into(), host),
        ("x-amz-content-sha256".into(), UNSIGNED_PAYLOAD.into()),
        ("x-amz-date".into(), amz_date.clone()),
    ];
    if let Some(tok) = &creds.session_token {
        signed.push(("x-amz-security-token".into(), tok.clone()));
    }
    for (k, v) in extra_headers {
        signed.push((k.to_ascii_lowercase(), v.trim().to_string()));
    }
    signed.sort_by(|a, b| a.0.cmp(&b.0));

    let canonical_headers: String = signed.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers = signed
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");

    // already single-encoded by build_url; sort query params by encoded string
    let canonical_uri = if parsed.path().is_empty() {
        "/"
    } else {
        parsed.path()
    };
    let canonical_query = match parsed.query() {
        Some(q) if !q.is_empty() => {
            let mut parts: Vec<&str> = q.split('&').collect();
            parts.sort_unstable();
            parts.join("&")
        }
        _ => String::new(),
    };

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{UNSIGNED_PAYLOAD}"
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(
        format!("AWS4{}", creds.secret_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(k_date.as_ref(), region.as_bytes());
    let k_service = hmac_sha256(k_region.as_ref(), b"s3");
    let k_signing = hmac_sha256(k_service.as_ref(), b"aws4_request");
    let signature = hex::encode(hmac_sha256(k_signing.as_ref(), string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        creds.access_key
    );

    let mut out = vec![
        (
            "x-amz-content-sha256".to_string(),
            UNSIGNED_PAYLOAD.to_string(),
        ),
        ("x-amz-date".to_string(), amz_date),
        ("authorization".to_string(), authorization),
    ];
    if let Some(tok) = &creds.session_token {
        out.push(("x-amz-security-token".to_string(), tok.clone()));
    }
    Ok(out)
}

async fn check_status(resp: reqwest::Response) -> Result<reqwest::Response> {
    let st = resp.status();
    if st.is_success() {
        Ok(resp)
    } else {
        let body = resp.text().await.unwrap_or_default();
        Err(StorageError::Http {
            status: st.as_u16(),
            body,
        })
    }
}

/// Resolve XML entities. quick-xml text events carry the escaped source, so
/// unescaping is explicit.
fn decode_text(t: &quick_xml::events::BytesText) -> Result<String> {
    let unescaped = quick_xml::escape::unescape(t)
        .map_err(|e| StorageError::InvalidResponse(format!("xml unescape: {e}")))?;
    Ok(unescaped.into_owned())
}

/// Text of the first element whose local name matches `tag`. Used for the
/// single-valued CreateMultipartUpload `UploadId`.
fn first_tag_text(xml: &str, tag: &str) -> Option<String> {
    let mut reader = Reader::from_str(xml);
    let mut capture = false;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) if e.local_name().as_ref() == tag => capture = true,
            Ok(Event::Text(t)) if capture => return decode_text(&t).ok(),
            Ok(Event::End(e)) if e.local_name().as_ref() == tag => capture = false,
            Ok(Event::Eof) | Err(_) => return None,
            _ => {}
        }
    }
}

/// Field currently being read; selects where the next `Text` event lands.
#[derive(Clone, Copy, PartialEq)]
enum ListField {
    None,
    Key,
    Size,
    LastModified,
    IsTruncated,
    NextToken,
}

fn parse_list_v2(xml: &str, strip_prefix: &str) -> Result<(Vec<ObjectMeta>, Option<String>)> {
    let mut reader = Reader::from_str(xml);
    let mut out = Vec::new();
    let mut truncated = false;
    let mut next_token: Option<String> = None;

    let mut in_contents = false;
    let mut field = ListField::None;
    let mut key = String::new();
    let mut size: u64 = 0;
    let mut last_modified = None;

    loop {
        match reader
            .read_event()
            .map_err(|e| StorageError::InvalidResponse(format!("list xml: {e}")))?
        {
            Event::Eof => break,
            Event::Start(e) => match e.local_name().as_ref() {
                "Contents" => {
                    in_contents = true;
                    key.clear();
                    size = 0;
                    last_modified = None;
                }
                "Key" if in_contents => field = ListField::Key,
                "Size" if in_contents => field = ListField::Size,
                "LastModified" if in_contents => field = ListField::LastModified,
                "IsTruncated" => field = ListField::IsTruncated,
                "NextContinuationToken" => field = ListField::NextToken,
                _ => {}
            },
            Event::Text(t) if field != ListField::None => {
                let txt = decode_text(&t)?;
                let txt = txt.trim();
                match field {
                    ListField::Key => key = txt.to_string(),
                    ListField::Size => size = txt.parse().unwrap_or(0),
                    ListField::LastModified => {
                        last_modified = txt.parse().ok();
                    }
                    ListField::IsTruncated => truncated = txt == "true",
                    ListField::NextToken if !txt.is_empty() => next_token = Some(txt.to_string()),
                    _ => {}
                }
            }
            Event::End(e) => {
                if e.local_name().as_ref() == "Contents" {
                    in_contents = false;
                    let trimmed = if strip_prefix.is_empty() {
                        std::mem::take(&mut key)
                    } else {
                        match key.strip_prefix(strip_prefix.trim_end_matches('/')) {
                            Some(s) => s.trim_start_matches('/').to_string(),
                            None => std::mem::take(&mut key),
                        }
                    };
                    out.push(ObjectMeta {
                        key: trimmed,
                        size,
                        last_modified,
                    });
                }
                field = ListField::None;
            }
            _ => {}
        }
    }

    let next = if truncated { next_token } else { None };
    Ok((out, next))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use tokio::io::AsyncRead;

    const TEST_REGION: &str = "us-east-1";

    fn test_creds() -> Credentials {
        Credentials {
            access_key: "AKIDEXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
            expires_at: None,
        }
    }

    fn test_cfg() -> S3Config {
        S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: TEST_REGION.into(),
            creds: CredentialSource::Static(test_creds()),
            endpoint: None,
            force_path_style: false,
        }
    }

    #[test]
    fn signing_emits_sigv4_headers() {
        // Deterministic time so the scope date is stable; structural wiring
        // here, cryptographic parity in signing_matches_aws_sigv4_golden.
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_440_938_160); // 20150830T123600Z
        let headers = s3_signing_headers(
            &test_creds(),
            TEST_REGION,
            "GET",
            "https://bkt.s3.us-east-1.amazonaws.com/p/a.zst",
            &[],
            time,
        )
        .unwrap();
        let get = |name: &str| {
            headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(get("x-amz-content-sha256"), Some("UNSIGNED-PAYLOAD"));
        assert!(get("x-amz-date").unwrap().starts_with("20150830T123600Z"));
        let auth = get("authorization").expect("authorization header");
        assert!(auth.starts_with("AWS4-HMAC-SHA256 "));
        assert!(auth.contains("Credential=AKIDEXAMPLE/20150830/us-east-1/s3/aws4_request"));
        assert!(auth.contains("SignedHeaders=host;"));
        // no session token configured => no security-token header
        assert!(get("x-amz-security-token").is_none());
    }

    #[test]
    fn build_url_bakes_path_and_query() {
        let mut cfg = test_cfg();
        cfg.endpoint = Some("http://127.0.0.1:9000".into());
        cfg.force_path_style = true;
        let s = S3Storage::new(cfg).unwrap();
        let u = s
            .build_url(
                "wal_005/x.zst",
                &[("list-type", "2"), ("continuation-token", "1/a+b=")],
            )
            .unwrap();
        assert_eq!(u.path(), "/bkt/wal_005/x.zst");
        let q = u.query().unwrap();
        assert!(q.contains("list-type=2"), "{q}");
        // reserved chars stay percent-encoded so the signed and wire query match
        assert!(q.contains("continuation-token=1%2Fa%2Bb%3D"), "{q}");
    }

    #[test]
    fn signing_a_url_with_query_succeeds() {
        let headers = s3_signing_headers(
            &test_creds(),
            TEST_REGION,
            "GET",
            "https://bkt.s3.us-east-1.amazonaws.com/?list-type=2&continuation-token=1%2Fa%2Bb%3D",
            &[],
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_440_938_160),
        )
        .unwrap();
        assert!(
            headers
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case("authorization"))
        );
    }

    #[test]
    fn signing_includes_session_token() {
        let mut creds = test_creds();
        creds.session_token = Some("FwoTOKEN".into());
        let headers = s3_signing_headers(
            &creds,
            TEST_REGION,
            "GET",
            "https://bkt.s3.us-east-1.amazonaws.com/p/a.zst",
            &[],
            SystemTime::UNIX_EPOCH + Duration::from_secs(1_440_938_160),
        )
        .unwrap();
        let tok = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("x-amz-security-token"));
        assert_eq!(tok.map(|(_, v)| v.as_str()), Some("FwoTOKEN"));
    }

    #[test]
    fn upload_id_extraction() {
        let xml = "<InitiateMultipartUploadResult><UploadId>abc123</UploadId></InitiateMultipartUploadResult>";
        assert_eq!(first_tag_text(xml, "UploadId"), Some("abc123".into()));
        assert_eq!(first_tag_text(xml, "Missing"), None);
    }

    #[test]
    fn list_parses_contents() {
        let xml = r#"<?xml version="1.0"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>p/a.zst</Key><Size>5</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>
  <Contents><Key>p/b.zst</Key><Size>9</Size><LastModified>2026-01-02T00:00:00Z</LastModified></Contents>
</ListBucketResult>"#;
        let (out, next) = parse_list_v2(xml, "p").unwrap();
        assert_eq!(next, None);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].key, "a.zst");
        assert_eq!(out[0].size, 5);
        assert_eq!(out[1].key, "b.zst");
    }

    #[test]
    fn list_returns_continuation_token_when_truncated() {
        let xml = r#"<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>1/abc+def=</NextContinuationToken>
  <Contents><Key>p/a.zst</Key><Size>5</Size></Contents>
</ListBucketResult>"#;
        let (out, next) = parse_list_v2(xml, "p").unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(next.as_deref(), Some("1/abc+def="));
    }

    #[test]
    fn copy_source_header_encodes_key() {
        assert_eq!(
            copy_source_header("bkt", "p/wal_005/000000010000000000000001.zst"),
            "/bkt/p/wal_005/000000010000000000000001.zst"
        );
        assert_eq!(copy_source_header("bkt", "a b+c"), "/bkt/a%20b%2Bc");
    }

    #[test]
    fn copy_object_result_detects_embedded_error() {
        assert!(copy_object_result("<CopyObjectResult><ETag>x</ETag></CopyObjectResult>").is_ok());
        // whitespace keep-alive prefix before result is fine
        assert!(copy_object_result("\n\n<CopyObjectResult/>").is_ok());
        match copy_object_result("<Error><Code>InternalError</Code></Error>") {
            Err(StorageError::Http { status: 500, .. }) => {}
            other => panic!("expected Http 500, got {:?}", other.err()),
        }
    }

    /// Golden Authorization values captured from `aws-sigv4` before the
    /// hand-rolled signer replaced it; pins byte-for-byte parity across the
    /// header shapes the codebase actually signs (plain, session token,
    /// query, content-type, copy-source).
    #[test]
    fn signing_matches_aws_sigv4_golden() {
        let t = SystemTime::UNIX_EPOCH + Duration::from_secs(1_440_938_160);
        let auth = |creds: &Credentials, m: &str, u: &str, eh: &[(&str, &str)]| {
            s3_signing_headers(creds, TEST_REGION, m, u, eh, t)
                .unwrap()
                .into_iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                .map(|(_, v)| v)
                .unwrap()
        };
        let mut tok = test_creds();
        tok.session_token = Some("FwoTOKEN".into());

        let cred = "Credential=AKIDEXAMPLE/20150830/us-east-1/s3/aws4_request";
        assert_eq!(
            auth(
                &test_creds(),
                "GET",
                "https://bkt.s3.us-east-1.amazonaws.com/p/a.zst",
                &[]
            ),
            format!(
                "AWS4-HMAC-SHA256 {cred}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=a3fa24177c78f0fe6dde93d8cd7a42c15f618091bcd6ed0d03dbc5f35c877ce6"
            )
        );
        assert_eq!(
            auth(
                &tok,
                "GET",
                "https://bkt.s3.us-east-1.amazonaws.com/p/a.zst",
                &[]
            ),
            format!(
                "AWS4-HMAC-SHA256 {cred}, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=dead50163c66e73ab2ea9b15e088446f9b8d47da20d3b693979f4b894e544b95"
            )
        );
        assert_eq!(
            auth(
                &test_creds(),
                "GET",
                "https://bkt.s3.us-east-1.amazonaws.com/?list-type=2&continuation-token=1%2Fa%2Bb%3D",
                &[],
            ),
            format!(
                "AWS4-HMAC-SHA256 {cred}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=04a8b4b81e2bfb6ad0ad029281c526680284a44464cd804ee38dd84a5ff525b9"
            )
        );
        assert_eq!(
            auth(
                &test_creds(),
                "POST",
                "https://bkt.s3.us-east-1.amazonaws.com/p/a.zst?uploadId=xyz",
                &[("content-type", "application/xml")],
            ),
            format!(
                "AWS4-HMAC-SHA256 {cred}, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date, Signature=ecdb0664fe05d69c683f8dbec37bf00c1cfc3cdceb59c44b50f586328ed8ee6c"
            )
        );
        assert_eq!(
            auth(
                &test_creds(),
                "PUT",
                "https://bkt.s3.us-east-1.amazonaws.com/p/a.zst",
                &[("x-amz-copy-source", "/bkt/p/b.zst")],
            ),
            format!(
                "AWS4-HMAC-SHA256 {cred}, SignedHeaders=host;x-amz-content-sha256;x-amz-copy-source;x-amz-date, Signature=5ee06fb0e05be8b694bdcb85cea1f7ee0b8ea171fc4a70cb985d8e7b1d06faa1"
            )
        );
    }

    /// Full roundtrip against an in-process mock speaking minimal S3 REST,
    /// reached via the path-style endpoint override. Drives every network op
    /// (single PUT, multipart, get, exists, list pagination, delete, copy)
    /// so the signer + request plumbing actually execute; the mock accepts
    /// the signature blindly.
    #[tokio::test]
    async fn s3_roundtrip_through_mock() {
        use crate::storage::test_http::{
            Req, Resp, drain_keys, payload, pct_decode, read_all, reader, serve,
        };
        use std::collections::BTreeMap;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::sync::{Arc, Mutex};

        type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;
        type Uploads = Arc<Mutex<BTreeMap<String, BTreeMap<u32, Vec<u8>>>>>;

        let objects: Objects = Arc::new(Mutex::new(BTreeMap::new()));
        let uploads: Uploads = Arc::new(Mutex::new(BTreeMap::new()));
        let upload_seq = Arc::new(AtomicU32::new(0));

        let (o, u, seq) = (objects.clone(), uploads.clone(), upload_seq.clone());
        let base = serve(move |req: &Req| {
            let rest = req.path.trim_start_matches('/');
            let key = rest.split_once('/').map(|(_, k)| k).unwrap_or("");
            match req.method.as_str() {
                "PUT" if req.has_query("partNumber") && req.has_query("uploadId") => {
                    let part: u32 = req.query("partNumber").unwrap().parse().unwrap();
                    // transient on the 2nd part for "boom" keys -> exercises abort
                    if key.contains("boom") && part >= 2 {
                        return Resp::new(503).body(b"<Error/>".to_vec());
                    }
                    // late parts of an aborted upload must not resurrect it
                    let id = req.query("uploadId").unwrap();
                    if let Some(parts) = u.lock().unwrap().get_mut(id) {
                        parts.insert(part, req.body.clone());
                    }
                    Resp::new(200).header("etag", &format!("\"etag-{part}\""))
                }
                "PUT" if req.headers.contains_key("x-amz-copy-source") => {
                    let hdr = req.headers.get("x-amz-copy-source").unwrap();
                    let src_key =
                        pct_decode(hdr.trim_start_matches('/').split_once('/').map_or("", |(_, k)| k));
                    let mut objs = o.lock().unwrap();
                    match objs.get(&src_key).cloned() {
                        Some(bytes) => {
                            objs.insert(key.to_string(), bytes);
                            Resp::new(200)
                                .body(b"<CopyObjectResult><ETag>e</ETag></CopyObjectResult>".to_vec())
                        }
                        None => Resp::new(404).body(b"<Error><Code>NoSuchKey</Code></Error>".to_vec()),
                    }
                }
                "PUT" => {
                    o.lock().unwrap().insert(key.to_string(), req.body.clone());
                    Resp::new(200)
                }
                "POST" if req.has_query("uploads") => {
                    let n = seq.fetch_add(1, Ordering::SeqCst);
                    let id = format!("upload-{n}");
                    u.lock().unwrap().insert(id.clone(), BTreeMap::new());
                    Resp::new(200).body(
                        format!(
                            "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                        )
                        .into_bytes(),
                    )
                }
                "POST" if req.has_query("uploadId") => {
                    let parts = u
                        .lock()
                        .unwrap()
                        .remove(req.query("uploadId").unwrap())
                        .unwrap_or_default();
                    let buf: Vec<u8> = parts.into_values().flatten().collect();
                    o.lock().unwrap().insert(key.to_string(), buf);
                    Resp::new(200).body(b"<CompleteMultipartUploadResult/>".to_vec())
                }
                "GET" if key.is_empty() || req.has_query("list-type") => {
                    let prefix = req.query("prefix").unwrap_or("");
                    let start: usize = req
                        .query("continuation-token")
                        .and_then(|t| t.parse().ok())
                        .unwrap_or(0);
                    let objs = o.lock().unwrap();
                    let matching: Vec<(String, usize)> = objs
                        .iter()
                        .filter(|(k, _)| k.starts_with(prefix))
                        .map(|(k, v)| (k.clone(), v.len()))
                        .collect();
                    const PAGE: usize = 2;
                    let end = (start + PAGE).min(matching.len());
                    let truncated = end < matching.len();
                    let mut xml = String::from("<ListBucketResult>");
                    xml.push_str(if truncated {
                        "<IsTruncated>true</IsTruncated>"
                    } else {
                        "<IsTruncated>false</IsTruncated>"
                    });
                    if truncated {
                        xml.push_str(&format!("<NextContinuationToken>{end}</NextContinuationToken>"));
                    }
                    for (k, len) in &matching[start..end] {
                        xml.push_str(&format!(
                            "<Contents><Key>{k}</Key><Size>{len}</Size>\
                             <LastModified>2026-01-01T00:00:00Z</LastModified></Contents>"
                        ));
                    }
                    xml.push_str("</ListBucketResult>");
                    Resp::new(200).body(xml.into_bytes())
                }
                "GET" => match o.lock().unwrap().get(key) {
                    Some(b) => Resp::new(200).body(b.clone()),
                    None => Resp::new(404).body(b"<Error><Code>NoSuchKey</Code></Error>".to_vec()),
                },
                "HEAD" => {
                    if o.lock().unwrap().contains_key(key) {
                        Resp::new(200)
                    } else {
                        Resp::new(404)
                    }
                }
                "DELETE" if req.has_query("uploadId") => {
                    u.lock().unwrap().remove(req.query("uploadId").unwrap());
                    Resp::new(204)
                }
                "DELETE" => {
                    o.lock().unwrap().remove(key);
                    Resp::new(204)
                }
                _ => Resp::new(400),
            }
        })
        .await;

        let cfg = S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: "us-east-1".into(),
            creds: CredentialSource::Static(Credentials {
                access_key: "AKID".into(),
                secret_key: "sek".into(),
                session_token: None,
                expires_at: None,
            }),
            endpoint: Some(base),
            force_path_style: true,
        };
        let policy = RetryPolicy {
            max_attempts: 2,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(1),
            jitter: false,
        };
        let s = S3Storage::with_retry_policy(cfg, policy).unwrap();

        // single PUT (known small size), get, exists, missing
        s.put("a.zst", reader(b"hello"), Some(5)).await.unwrap();
        assert_eq!(read_all(s.get("a.zst").await.unwrap()).await, b"hello");
        assert!(s.exists("a.zst").await.unwrap());
        assert!(!s.exists("nope").await.unwrap());
        assert!(matches!(
            s.get("nope").await,
            Err(StorageError::NotFound(_))
        ));

        // unknown-size small body buffers to a single PUT
        s.put("b.zst", reader(b"world!!"), None).await.unwrap();
        s.put("c.zst", reader(b"three"), Some(5)).await.unwrap();

        // list walks the continuation token (PAGE=2 over 3 objects)
        let mut keys = drain_keys(&s, "").await;
        keys.sort();
        assert_eq!(keys, ["a.zst", "b.zst", "c.zst"]);

        // server-side copy (matching backend id)
        let src = s.copy_source("b.zst").unwrap();
        s.copy_within(&src, "d.zst").await.unwrap();
        assert_eq!(read_all(s.get("d.zst").await.unwrap()).await, b"world!!");

        s.delete("a.zst").await.unwrap();
        assert!(!s.exists("a.zst").await.unwrap());

        // multipart: size_hint over the 32 MiB threshold walks the part loop
        let big = payload(33 * 1024 * 1024);
        s.put("big.zst", reader(&big), Some(big.len() as u64))
            .await
            .unwrap();
        assert_eq!(read_all(s.get("big.zst").await.unwrap()).await, big);

        // transient part failure -> abort_multipart, surfaced error
        let err = s
            .put("boom.zst", reader(&big), Some(big.len() as u64))
            .await;
        assert!(matches!(err, Err(StorageError::Http { status: 503, .. })));
        assert!(uploads.lock().unwrap().is_empty(), "abort must clean up");
    }

    /// Conditional (create-if-absent) PUT roundtrip against the in-process mock.
    /// The mock tracks presence and rejects a second write of the same key with
    /// 412, asserting the two mappings: fresh key → Created, existing key →
    /// AlreadyExists (never an overwrite). Also checks the `If-None-Match: *`
    /// header actually reaches the wire.
    #[tokio::test]
    async fn s3_put_if_absent_maps_created_and_already_exists() {
        use crate::storage::test_http::{Req, Resp, reader, serve};
        use std::collections::BTreeSet;
        use std::sync::{Arc, Mutex};

        let present: Arc<Mutex<BTreeSet<String>>> = Arc::new(Mutex::new(BTreeSet::new()));
        let saw_header = Arc::new(Mutex::new(false));
        let (p, sh) = (present.clone(), saw_header.clone());
        let base = serve(move |req: &Req| {
            let rest = req.path.trim_start_matches('/');
            let key = rest
                .split_once('/')
                .map(|(_, k)| k)
                .unwrap_or("")
                .to_string();
            match req.method.as_str() {
                "PUT" => {
                    if req.headers.get("if-none-match").map(String::as_str) == Some("*") {
                        *sh.lock().unwrap() = true;
                    }
                    let mut set = p.lock().unwrap();
                    if set.contains(&key) {
                        // create-if-absent rejected: object already present
                        Resp::new(412)
                            .body(b"<Error><Code>PreconditionFailed</Code></Error>".to_vec())
                    } else {
                        set.insert(key);
                        Resp::new(200)
                    }
                }
                _ => Resp::new(400),
            }
        })
        .await;

        let cfg = S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: "us-east-1".into(),
            creds: CredentialSource::Static(Credentials {
                access_key: "AKID".into(),
                secret_key: "sek".into(),
                session_token: None,
                expires_at: None,
            }),
            endpoint: Some(base),
            force_path_style: true,
        };
        let policy = RetryPolicy {
            max_attempts: 2,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(1),
            jitter: false,
        };
        let s = S3Storage::with_retry_policy(cfg, policy).unwrap();

        // absent key → written, reported Created
        assert_eq!(
            s.put_if_absent("wal_005/x.lz4", reader(b"hello"), Some(5))
                .await
                .unwrap(),
            PutIfAbsentOutcome::Created
        );
        assert!(*saw_header.lock().unwrap(), "If-None-Match: * must be sent");
        // same key again → server 412, reported AlreadyExists (no overwrite)
        assert_eq!(
            s.put_if_absent("wal_005/x.lz4", reader(b"world"), Some(5))
                .await
                .unwrap(),
            PutIfAbsentOutcome::AlreadyExists
        );
    }

    #[tokio::test]
    async fn s3_put_if_absent_retries_transient_then_created() {
        use crate::storage::test_http::{Req, Resp, reader, serve};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        // First PUT → transient 503; the retry (in s3's put_if_absent: buffer-once
        // + with_retry over put_if_absent_once) → 200 Created.
        let attempts = Arc::new(AtomicU32::new(0));
        let a = attempts.clone();
        let base = serve(move |req: &Req| {
            if req.method == "PUT" {
                if a.fetch_add(1, Ordering::SeqCst) == 0 {
                    Resp::new(503).body(b"<Error><Code>SlowDown</Code></Error>".to_vec())
                } else {
                    Resp::new(200)
                }
            } else {
                Resp::new(400)
            }
        })
        .await;

        let cfg = S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: "us-east-1".into(),
            creds: CredentialSource::Static(Credentials {
                access_key: "AKID".into(),
                secret_key: "sek".into(),
                session_token: None,
                expires_at: None,
            }),
            endpoint: Some(base),
            force_path_style: true,
        };
        let policy = RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(1),
            jitter: false,
        };
        let s = S3Storage::with_retry_policy(cfg, policy).unwrap();

        assert_eq!(
            s.put_if_absent("wal_005/x.lz4", reader(b"hello"), Some(5))
                .await
                .unwrap(),
            PutIfAbsentOutcome::Created
        );
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "one transient retry then success"
        );
    }

    #[tokio::test]
    async fn s3_exists_errors_unless_found_or_missing() {
        use crate::storage::test_http::{Req, Resp, serve};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        let flaky = Arc::new(AtomicU32::new(0));
        let f = flaky.clone();
        let base = serve(move |req: &Req| match req.path.rsplit('/').next() {
            Some("denied") => Resp::new(403),
            Some("flaky") if f.fetch_add(1, Ordering::SeqCst) == 0 => Resp::new(503),
            Some("here") => Resp::new(200),
            _ => Resp::new(404),
        })
        .await;

        let cfg = S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: "us-east-1".into(),
            creds: CredentialSource::Static(Credentials {
                access_key: "AKID".into(),
                secret_key: "sek".into(),
                session_token: None,
                expires_at: None,
            }),
            endpoint: Some(base),
            force_path_style: true,
        };
        let policy = RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(1),
            jitter: false,
        };
        let s = S3Storage::with_retry_policy(cfg, policy).unwrap();

        assert!(s.exists("here").await.unwrap());
        assert!(!s.exists("flaky").await.unwrap());
        assert_eq!(flaky.load(Ordering::SeqCst), 2);
        assert!(matches!(
            s.exists("denied").await,
            Err(StorageError::Http { status: 403, .. })
        ));
    }

    #[tokio::test]
    async fn s3_get_and_list_pages_retry_transient() {
        use crate::storage::test_http::{Req, Resp, serve};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        // Fail first object GET and first list page with 503
        let gets = Arc::new(AtomicU32::new(0));
        let lists = Arc::new(AtomicU32::new(0));
        let (g, l) = (gets.clone(), lists.clone());
        let base = serve(move |req: &Req| {
            let counter = if req.query("list-type").is_some() {
                &l
            } else {
                &g
            };
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                return Resp::new(503).body(b"<Error><Code>SlowDown</Code></Error>".to_vec());
            }
            if req.query("list-type").is_some() {
                Resp::new(200).body(
                    b"<ListBucketResult><IsTruncated>false</IsTruncated>\
                      <Contents><Key>p/a</Key><Size>2</Size></Contents></ListBucketResult>"
                        .to_vec(),
                )
            } else {
                Resp::new(200).body(b"ok".to_vec())
            }
        })
        .await;

        let cfg = S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: "us-east-1".into(),
            creds: CredentialSource::Static(Credentials {
                access_key: "AKID".into(),
                secret_key: "sek".into(),
                session_token: None,
                expires_at: None,
            }),
            endpoint: Some(base),
            force_path_style: true,
        };
        let policy = RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(1),
            jitter: false,
        };
        let s = S3Storage::with_retry_policy(cfg, policy).unwrap();

        let mut buf = Vec::new();
        s.get("a")
            .await
            .unwrap()
            .read_to_end(&mut buf)
            .await
            .unwrap();
        assert_eq!(buf, b"ok");
        let keys: Vec<_> = s
            .list("")
            .await
            .unwrap()
            .map(|m| m.unwrap().key)
            .collect()
            .await;
        assert_eq!(keys, ["a"]);
        assert_eq!(gets.load(Ordering::SeqCst), 2);
        assert_eq!(lists.load(Ordering::SeqCst), 2);
    }

    /// Pipelined multipart keeps several part PUTs in flight, so they finish
    /// out of order; CompleteMultipartUpload must still list every part
    /// ascending by partNumber with its matching ETag (S3 rejects unsorted
    /// manifests). Force part 1 to land last via a one-shot transient — its
    /// retry backoff outlasts the other parts' PUTs — then assert the captured
    /// completion XML is sorted and the bytes survive the reorder.
    #[tokio::test]
    async fn multipart_completion_orders_parts_by_number() {
        use crate::storage::test_http::{Req, Resp, payload, read_all, reader, serve};
        use std::collections::BTreeMap;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};

        let parts: Arc<Mutex<BTreeMap<u32, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
        let complete_xml: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let part1_failed = Arc::new(AtomicBool::new(false));

        let (p, cx, pf) = (parts.clone(), complete_xml.clone(), part1_failed.clone());
        let base = serve(move |req: &Req| match req.method.as_str() {
            "POST" if req.has_query("uploads") => Resp::new(200).body(
                b"<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>"
                    .to_vec(),
            ),
            "PUT" if req.has_query("partNumber") => {
                let part: u32 = req.query("partNumber").unwrap().parse().unwrap();
                // fail part 1's first attempt once; its retry backoff lands it
                // last in completion order, forcing the sort to do real work
                if part == 1 && !pf.swap(true, Ordering::SeqCst) {
                    return Resp::new(503).body(b"<Error/>".to_vec());
                }
                p.lock().unwrap().insert(part, req.body.clone());
                Resp::new(200).header("etag", &format!("\"e{part}\""))
            }
            "POST" if req.has_query("uploadId") => {
                *cx.lock().unwrap() = Some(String::from_utf8_lossy(&req.body).into_owned());
                Resp::new(200).body(b"<CompleteMultipartUploadResult/>".to_vec())
            }
            "GET" => {
                let buf: Vec<u8> = p.lock().unwrap().values().flatten().copied().collect();
                Resp::new(200).body(buf)
            }
            _ => Resp::new(400),
        })
        .await;

        let cfg = S3Config {
            bucket: "bkt".into(),
            prefix: "p".into(),
            region: "us-east-1".into(),
            creds: CredentialSource::Static(Credentials {
                access_key: "AKID".into(),
                secret_key: "sek".into(),
                session_token: None,
                expires_at: None,
            }),
            endpoint: Some(base),
            force_path_style: true,
        };
        // base_delay long enough that part 1's retry completes well after the
        // sub-ms loopback PUTs of parts 2..5
        let policy = RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(80),
            max_delay: Duration::from_millis(80),
            jitter: false,
        };
        let s = S3Storage::with_retry_policy(cfg, policy).unwrap();

        let big = payload(33 * 1024 * 1024); // 5 parts: 8,8,8,8,1 MiB
        s.put("big.zst", reader(&big), Some(big.len() as u64))
            .await
            .unwrap();

        let xml = complete_xml
            .lock()
            .unwrap()
            .clone()
            .expect("completion sent");
        let nums: Vec<u32> = xml
            .split("<PartNumber>")
            .skip(1)
            .filter_map(|s| s.split("</PartNumber>").next())
            .filter_map(|n| n.parse().ok())
            .collect();
        assert_eq!(
            nums,
            vec![1, 2, 3, 4, 5],
            "parts must be sorted by partNumber: {xml}"
        );
        for n in 1..=5u32 {
            assert!(
                xml.contains(&format!(
                    "<PartNumber>{n}</PartNumber><ETag>\"e{n}\"</ETag>"
                )),
                "part {n} etag mapping wrong in {xml}"
            );
        }
        // bytes survive the out-of-order pipeline
        assert_eq!(read_all(s.get("big.zst").await.unwrap()).await, big);
    }
}
