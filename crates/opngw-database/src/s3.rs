//! A small S3 client for backups (path-style, `SigV4` from `opngw-storage`): put, multipart upload
//! of large files, get, list and delete. Works against opngw's object storage and any S3.

use std::fmt::Write as _;
use std::path::Path;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use opngw_storage::sigv4;
use tokio::io::AsyncReadExt;

use crate::backup::ObjectStore;

/// Size of the parts of a multipart upload.
const PART: usize = 16 * 1024 * 1024;
/// Largest response body read into memory (a WAL segment or snapshot to restore is larger; it is
/// read in full on purpose, limited by the database size limit).
const MAX_LIST_RESPONSE: usize = 16 * 1024 * 1024;

/// Credentials and location of the backup bucket.
#[derive(Clone)]
pub struct S3Config {
    /// `http(s)://host[:port]`, without a path.
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key_id", &self.access_key_id)
            .finish_non_exhaustive()
    }
}

/// An S3 bucket as backup store.
#[derive(Debug)]
pub struct S3Store {
    config: S3Config,
    host: String,
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
}

impl S3Store {
    /// A client for the bucket.
    ///
    /// # Errors
    ///
    /// The endpoint is not an `http(s)` URL with a host.
    pub fn new(config: S3Config) -> Result<Self, String> {
        let uri: hyper::Uri = config
            .endpoint
            .parse()
            .map_err(|_| format!("invalid endpoint {}", config.endpoint))?;
        let host = uri
            .authority()
            .ok_or_else(|| format!("the endpoint {} has no host", config.endpoint))?
            .to_string();
        if !matches!(uri.scheme_str(), Some("http" | "https")) {
            return Err(format!("the endpoint {} is not http(s)", config.endpoint));
        }
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        Ok(Self {
            config,
            host,
            client: Client::builder(TokioExecutor::new()).build(connector),
        })
    }

    fn path(&self, key: &str) -> String {
        let key = sigv4::uri_encode(key.as_bytes(), false);
        if key.is_empty() {
            format!("/{}", self.config.bucket)
        } else {
            format!("/{}/{key}", self.config.bucket)
        }
    }

    /// Sends a signed request; returns the status and the body (up to `limit` bytes).
    async fn send(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Vec<u8>,
        limit: usize,
    ) -> Result<(StatusCode, Bytes), String> {
        let response = self.request(method, key, query, body).await?;
        let status = response.status();
        let bytes = http_body_util::Limited::new(response.into_body(), limit)
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        Ok((status, bytes))
    }

    /// Sends a signed request; the response body is not read yet.
    async fn request(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Vec<u8>,
    ) -> Result<hyper::Response<hyper::body::Incoming>, String> {
        self.request_typed(method, key, query, body, None).await
    }

    /// Like [`S3Store::request`], with the object's content type (not signed, as S3 allows).
    async fn request_typed(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<hyper::Response<hyper::body::Incoming>, String> {
        let path = self.path(key);
        let now = sigv4::format_datetime(time::OffsetDateTime::now_utc());
        let payload =
            opngw_storage::hex(ring::digest::digest(&ring::digest::SHA256, &body).as_ref());
        let mut headers = hyper::HeaderMap::new();
        let value = |v: &str| {
            v.parse::<hyper::header::HeaderValue>()
                .map_err(|e| e.to_string())
        };
        headers.insert(hyper::header::HOST, value(&self.host)?);
        headers.insert("x-amz-content-sha256", value(&payload)?);
        headers.insert("x-amz-date", value(&now)?);
        let authorization =
            sigv4::Signer::new(&self.config.secret_access_key, &now, &self.config.region)
                .authorization(
                    &self.config.access_key_id,
                    &sigv4::Request {
                        method: &method,
                        path: &path,
                        query,
                        headers: &headers,
                    },
                    "host;x-amz-content-sha256;x-amz-date",
                );
        let uri = if query.is_empty() {
            format!("{}{path}", self.config.endpoint.trim_end_matches('/'))
        } else {
            format!(
                "{}{path}?{query}",
                self.config.endpoint.trim_end_matches('/')
            )
        };
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in &headers {
            request = request.header(name, value);
        }
        if let Some(content_type) = content_type {
            request = request.header(hyper::header::CONTENT_TYPE, content_type);
        }
        let request = request
            .header(hyper::header::AUTHORIZATION, authorization)
            .body(Full::new(Bytes::from(body)))
            .map_err(|e| e.to_string())?;
        tokio::time::timeout(
            std::time::Duration::from_secs(300),
            self.client.request(request),
        )
        .await
        .map_err(|_| "the object storage did not answer in time".to_owned())?
        .map_err(|e| e.to_string())
    }

    async fn expect(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Vec<u8>,
    ) -> Result<Bytes, String> {
        self.expect_typed(method, key, query, body, None).await
    }

    async fn expect_typed(
        &self,
        method: Method,
        key: &str,
        query: &str,
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<Bytes, String> {
        let response = self
            .request_typed(method, key, query, body, content_type)
            .await?;
        let status = response.status();
        let bytes = http_body_util::Limited::new(response.into_body(), MAX_LIST_RESPONSE)
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        if status.is_success() {
            Ok(bytes)
        } else {
            Err(format!(
                "object storage answered {status}: {}",
                String::from_utf8_lossy(&bytes)
                    .chars()
                    .take(300)
                    .collect::<String>()
            ))
        }
    }
}

impl S3Store {
    /// Uploads a file (in parts when large) with its content type.
    ///
    /// # Errors
    ///
    /// The file cannot be read or the object storage refused.
    pub async fn upload(
        &self,
        key: &str,
        path: &Path,
        content_type: Option<&str>,
    ) -> Result<(), String> {
        let mut file = tokio::fs::File::open(path)
            .await
            .map_err(|e| e.to_string())?;
        let size = file.metadata().await.map_err(|e| e.to_string())?.len();
        if size <= PART as u64 {
            let mut body = Vec::new();
            file.read_to_end(&mut body)
                .await
                .map_err(|e| e.to_string())?;
            return self
                .expect_typed(Method::PUT, key, "", body, content_type)
                .await
                .map(|_| ());
        }
        let created = self
            .expect_typed(Method::POST, key, "uploads=", Vec::new(), content_type)
            .await?;
        let upload = xml(&created)?
            .text_of("UploadId")
            .ok_or("no upload id")?
            .to_owned();
        let encoded = sigv4::uri_encode(upload.as_bytes(), true);
        let mut parts = Vec::new();
        let result = async {
            for number in 1u32.. {
                let mut chunk = Vec::with_capacity(PART);
                (&mut file)
                    .take(PART as u64)
                    .read_to_end(&mut chunk)
                    .await
                    .map_err(|e| e.to_string())?;
                if chunk.is_empty() {
                    break;
                }
                let (status, _) = self
                    .send(
                        Method::PUT,
                        key,
                        &format!("partNumber={number}&uploadId={encoded}"),
                        chunk,
                        1024 * 1024,
                    )
                    .await?;
                // The ETag is in the response headers; ask the part list instead (simpler).
                if !status.is_success() {
                    return Err(format!("part {number}: object storage answered {status}"));
                }
                parts.push(number);
            }
            let listed = self
                .expect(Method::GET, key, &format!("uploadId={encoded}"), Vec::new())
                .await?;
            let listed = xml(&listed)?;
            let mut document = String::from("<CompleteMultipartUpload>");
            for part in listed.all("Part") {
                let _ = write!(
                    document,
                    "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                    part.text_of("PartNumber").unwrap_or_default(),
                    part.text_of("ETag").unwrap_or_default()
                );
            }
            document.push_str("</CompleteMultipartUpload>");
            self.expect(
                Method::POST,
                key,
                &format!("uploadId={encoded}"),
                document.into_bytes(),
            )
            .await
            .map(|_| ())
        }
        .await;
        if result.is_err() {
            let _ = self
                .send(
                    Method::DELETE,
                    key,
                    &format!("uploadId={encoded}"),
                    Vec::new(),
                    1024,
                )
                .await;
        }
        result
    }

    /// Writes an object to a new private file; its content type, `None` if it does not exist.
    ///
    /// # Errors
    ///
    /// The object storage refused or the file cannot be written.
    pub async fn download(&self, key: &str, path: &Path) -> Result<Option<String>, String> {
        use tokio::io::AsyncWriteExt as _;

        let response = self.request(Method::GET, key, "", Vec::new()).await?;
        match response.status() {
            StatusCode::OK => {}
            StatusCode::NOT_FOUND => return Ok(None),
            status => return Err(format!("object storage answered {status}")),
        }
        let content_type = response
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let mut file = crate::backup::private_file(path)
            .await
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let mut body = response.into_body();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|e| e.to_string())?;
            if let Some(data) = frame.data_ref() {
                file.write_all(data).await.map_err(|e| e.to_string())?;
            }
        }
        file.sync_all().await.map_err(|e| e.to_string())?;
        Ok(Some(content_type))
    }
}

fn xml(bytes: &[u8]) -> Result<opngw_storage::xml::Element, String> {
    opngw_storage::xml::parse(bytes).map_err(|e| format!("invalid response: {e:?}"))
}

#[async_trait::async_trait]
impl ObjectStore for S3Store {
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), String> {
        self.expect(Method::PUT, key, "", body).await.map(|_| ())
    }

    async fn put_file(&self, key: &str, path: &Path) -> Result<(), String> {
        self.upload(key, path, None).await
    }

    async fn get_to_file(&self, key: &str, path: &Path) -> Result<bool, String> {
        Ok(self.download(key, path).await?.is_some())
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        // Small objects only (WAL segments, documents); large ones go to a file.
        let (status, bytes) = self
            .send(Method::GET, key, "", Vec::new(), 256 * 1024 * 1024)
            .await?;
        match status {
            StatusCode::OK => Ok(Some(bytes.to_vec())),
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(format!("object storage answered {status}")),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = String::new();
            if let Some(token) = &token {
                let _ = write!(
                    query,
                    "continuation-token={}&",
                    sigv4::uri_encode(token.as_bytes(), true)
                );
            }
            let _ = write!(
                query,
                "list-type=2&prefix={}",
                sigv4::uri_encode(prefix.as_bytes(), true)
            );
            let page = xml(&self.expect(Method::GET, "", &query, Vec::new()).await?)?;
            keys.extend(
                page.all("Contents")
                    .filter_map(|c| c.text_of("Key").map(str::to_owned)),
            );
            match page.text_of("NextContinuationToken") {
                Some(next) if page.text_of("IsTruncated") == Some("true") => {
                    token = Some(next.to_owned());
                }
                _ => break,
            }
        }
        keys.sort();
        Ok(keys)
    }

    async fn delete(&self, keys: Vec<String>) -> Result<(), String> {
        for key in keys {
            let (status, _) = self
                .send(Method::DELETE, &key, "", Vec::new(), 1024)
                .await?;
            if !status.is_success() && status != StatusCode::NOT_FOUND {
                return Err(format!("object storage answered {status}"));
            }
        }
        Ok(())
    }
}
