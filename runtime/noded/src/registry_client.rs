//! Minimal HTTP/1.1 client for the deployment's private OCI registry
//! (`sandboxes/managed_registry.py::RegistryClient`).
//!
//! Uses `hyper::client::conn::http1` + `tokio::net::TcpStream` already in the
//! dependency tree. Supports manifest GET/PUT and blob GET/PUT with bounded
//! reads and redirect following.

use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper::header::{self, HeaderValue};
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::net::TcpStream;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_REDIRECTS: usize = 4;

const MANIFEST_ACCEPT: &str = concat!(
    "application/vnd.oci.image.manifest.v1+json, ",
    "application/vnd.docker.distribution.manifest.v2+json, ",
    "application/vnd.oci.image.index.v1+json, ",
    "application/vnd.docker.distribution.manifest.list.v2+json",
);

#[derive(Debug)]
pub enum RegistryHttpError {
    NotFound(String),
    Http { status: u16, message: String },
    Invalid(String),
    Transport(String),
}

impl std::fmt::Display for RegistryHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegistryHttpError::NotFound(msg) => write!(f, "registry object not found: {msg}"),
            RegistryHttpError::Http { status, message } => write!(f, "registry returned HTTP {status}: {message}"),
            RegistryHttpError::Invalid(msg) | RegistryHttpError::Transport(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for RegistryHttpError {}

#[derive(Clone, Debug)]
pub struct RegistryHttpClient {
    base_url: String,
    host_header: String,
    connect_addr: String,
}

impl RegistryHttpClient {
    pub fn new(base_url: &str) -> Result<Self, RegistryHttpError> {
        let trimmed = base_url.trim().trim_end_matches('/');
        let uri: Uri = trimmed
            .parse()
            .map_err(|_| RegistryHttpError::Invalid(format!("invalid registry url: {base_url}")))?;
        let scheme = uri.scheme_str().unwrap_or("");
        if scheme != "http" {
            return Err(RegistryHttpError::Invalid(format!(
                "rust registry client supports http:// private registry origins (got {base_url})"
            )));
        }
        let authority = uri
            .authority()
            .ok_or_else(|| RegistryHttpError::Invalid(format!("registry url missing authority: {base_url}")))?;
        let host = authority.host();
        let port = authority.port_u16().unwrap_or(80);
        let connect_addr = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Ok(RegistryHttpClient {
            base_url: trimmed.to_string(),
            host_header: authority.as_str().to_string(),
            connect_addr,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn netloc(&self) -> &str {
        &self.host_header
    }

    async fn send_once(
        connect_addr: &str,
        host_header: &str,
        method: Method,
        path_and_query: &str,
        headers: &[(&str, &str)],
        body: Bytes,
        max_response_bytes: usize,
    ) -> Result<(StatusCode, hyper::HeaderMap, Bytes), RegistryHttpError> {
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(connect_addr))
            .await
            .map_err(|_| RegistryHttpError::Transport(format!("timed out connecting to registry {connect_addr}")))?
            .map_err(|e| RegistryHttpError::Transport(format!("cannot connect to registry {connect_addr}: {e}")))?;
        let _ = stream.set_nodelay(true);
        let (mut sender, conn) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| RegistryHttpError::Transport(e.to_string()))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder()
            .method(method)
            .uri(path_and_query)
            .header(header::HOST, host_header);
        if !body.is_empty() {
            builder = builder.header(header::CONTENT_LENGTH, body.len().to_string());
        }
        for (k, v) in headers {
            builder = builder.header(*k, *v);
        }
        let req = builder
            .body(Full::new(body).map_err(|never| match never {}).boxed())
            .map_err(|e| RegistryHttpError::Invalid(e.to_string()))?;

        let response = tokio::time::timeout(REQUEST_TIMEOUT, sender.send_request(req))
            .await
            .map_err(|_| RegistryHttpError::Transport("registry request timed out".into()))?
            .map_err(|e| RegistryHttpError::Transport(e.to_string()))?;

        let status = response.status();
        let resp_headers = response.headers().clone();
        let bytes = tokio::time::timeout(
            REQUEST_TIMEOUT,
            Limited::new(response.into_body(), max_response_bytes).collect(),
        )
        .await
        .map_err(|_| RegistryHttpError::Transport("registry response body timed out".into()))?
        .map_err(|e| RegistryHttpError::Transport(format!("registry response read failed: {e}")))?
        .to_bytes();
        Ok((status, resp_headers, bytes))
    }

    async fn get_following_redirects(
        &self,
        path: &str,
        accept: Option<&str>,
        max_bytes: usize,
    ) -> Result<(hyper::HeaderMap, Bytes), RegistryHttpError> {
        let mut current_addr = self.connect_addr.clone();
        let mut current_host = self.host_header.clone();
        let mut current_path = path.to_string();

        for _ in 0..=MAX_REDIRECTS {
            let hdrs: Vec<(&str, &str)> = accept.map(|a| vec![("accept", a)]).unwrap_or_default();
            let (status, resp_headers, bytes) = Self::send_once(
                &current_addr,
                &current_host,
                Method::GET,
                &current_path,
                &hdrs,
                Bytes::new(),
                max_bytes,
            )
            .await?;

            if status == StatusCode::OK {
                return Ok((resp_headers, bytes));
            }
            if status == StatusCode::NOT_FOUND {
                return Err(RegistryHttpError::NotFound(current_path));
            }
            if matches!(
                status,
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) {
                let Some(loc) = resp_headers.get(header::LOCATION).and_then(|v| v.to_str().ok()) else {
                    return Err(RegistryHttpError::Http {
                        status: status.as_u16(),
                        message: "redirect missing Location".into(),
                    });
                };
                if loc.starts_with('/') {
                    current_path = loc.to_string();
                } else {
                    let target = RegistryHttpClient::new(loc)?;
                    let uri: Uri = loc.parse().map_err(|_| RegistryHttpError::Invalid("invalid redirect".into()))?;
                    current_addr = target.connect_addr;
                    current_host = target.host_header;
                    current_path = uri.path_and_query().map(|pq| pq.as_str().to_string()).unwrap_or_else(|| "/".into());
                }
                continue;
            }
            let snippet = String::from_utf8_lossy(&bytes);
            return Err(RegistryHttpError::Http {
                status: status.as_u16(),
                message: snippet.chars().take(256).collect(),
            });
        }
        Err(RegistryHttpError::Transport("too many registry redirects".into()))
    }

    /// `RegistryClient.manifest_document(repository, reference)`.
    pub async fn manifest_document(
        &self,
        repository: &str,
        reference: &str,
    ) -> Result<(Value, String), RegistryHttpError> {
        let path = format!("/v2/{repository}/manifests/{reference}");
        let (headers, bytes) = self
            .get_following_redirects(&path, Some(MANIFEST_ACCEPT), MAX_MANIFEST_BYTES)
            .await?;
        let digest = headers
            .get("docker-content-digest")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let doc: Value = serde_json::from_slice(&bytes)
            .map_err(|e| RegistryHttpError::Invalid(format!("invalid manifest JSON: {e}")))?;
        Ok((doc, digest))
    }

    /// `RegistryClient.blob_bytes(repository, digest, max_bytes=...)`.
    pub async fn blob_bytes(
        &self,
        repository: &str,
        digest: &str,
        max_bytes: usize,
    ) -> Result<Bytes, RegistryHttpError> {
        let path = format!("/v2/{repository}/blobs/{digest}");
        let (_, bytes) = self.get_following_redirects(&path, None, max_bytes).await?;
        Ok(bytes)
    }

    /// Upload one blob monotonically (`POST /v2/{repo}/blobs/uploads/` then `PUT`).
    pub async fn put_blob(&self, repository: &str, digest: &str, payload: Bytes) -> Result<(), RegistryHttpError> {
        // Skip upload if blob already exists (`HEAD`).
        let head_path = format!("/v2/{repository}/blobs/{digest}");
        let (status, _, _) = Self::send_once(
            &self.connect_addr,
            &self.host_header,
            Method::HEAD,
            &head_path,
            &[],
            Bytes::new(),
            4096,
        )
        .await?;
        if status == StatusCode::OK {
            return Ok(());
        }
        let start_path = format!("/v2/{repository}/blobs/uploads/");
        let (status, headers, body) = Self::send_once(
            &self.connect_addr,
            &self.host_header,
            Method::POST,
            &start_path,
            &[],
            Bytes::new(),
            64 * 1024,
        )
        .await?;
        if status != StatusCode::ACCEPTED {
            return Err(RegistryHttpError::Http {
                status: status.as_u16(),
                message: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        let location = headers
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| RegistryHttpError::Transport("registry upload start missing Location".into()))?;
        let sep = if location.contains('?') { '&' } else { '?' };
        let put_url = format!("{location}{sep}digest={digest}");
        let (addr, host, path) = if put_url.starts_with('/') {
            (self.connect_addr.clone(), self.host_header.clone(), put_url)
        } else {
            let parsed = RegistryHttpClient::new(&put_url)?;
            let uri: Uri = put_url.parse().map_err(|_| RegistryHttpError::Invalid("invalid upload location".into()))?;
            (
                parsed.connect_addr,
                parsed.host_header,
                uri.path_and_query().map(|pq| pq.as_str().to_string()).unwrap_or_else(|| "/".into()),
            )
        };
        let (status, _, body) = Self::send_once(
            &addr,
            &host,
            Method::PUT,
            &path,
            &[("content-type", "application/octet-stream")],
            payload,
            64 * 1024,
        )
        .await?;
        if status != StatusCode::CREATED && status != StatusCode::OK {
            return Err(RegistryHttpError::Http {
                status: status.as_u16(),
                message: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(())
    }

    /// `RegistryClient.put_manifest(repository, reference, payload, media_type=...)`.
    pub async fn put_manifest(
        &self,
        repository: &str,
        reference: &str,
        payload: Bytes,
        media_type: &str,
    ) -> Result<String, RegistryHttpError> {
        let path = format!("/v2/{repository}/manifests/{reference}");
        let (status, headers, body) = Self::send_once(
            &self.connect_addr,
            &self.host_header,
            Method::PUT,
            &path,
            &[("content-type", media_type)],
            payload,
            64 * 1024,
        )
        .await?;
        if status != StatusCode::CREATED && status != StatusCode::OK {
            return Err(RegistryHttpError::Http {
                status: status.as_u16(),
                message: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        let digest = headers
            .get("docker-content-digest")
            .and_then(|v| HeaderValue::to_str(v).ok())
            .unwrap_or("")
            .to_string();
        Ok(digest)
    }
}
