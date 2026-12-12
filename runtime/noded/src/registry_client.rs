//! Pooled HTTP/HTTPS client for the deployment's private OCI registry
//! (`sandboxes/managed_registry.py::RegistryClient`), backed by `reqwest`.

use std::time::Duration;

use bytes::Bytes;
use hyper::header::{self, HeaderValue};
use hyper::{Method, StatusCode, Uri};
use serde_json::Value;

use crate::http_util::{build_http_client, read_bounded};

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
    client_get: reqwest::Client,
    client_no_redirect: reqwest::Client,
}

impl RegistryHttpClient {
    pub fn new(base_url: &str) -> Result<Self, RegistryHttpError> {
        let trimmed = base_url.trim().trim_end_matches('/');
        let uri: Uri = trimmed
            .parse()
            .map_err(|_| RegistryHttpError::Invalid(format!("invalid registry url: {base_url}")))?;
        let scheme = uri.scheme_str().unwrap_or("");
        if scheme != "http" && scheme != "https" {
            return Err(RegistryHttpError::Invalid(format!(
                "rust registry client supports http(s):// registry origins (got {base_url})"
            )));
        }
        let authority = uri
            .authority()
            .ok_or_else(|| RegistryHttpError::Invalid(format!("registry url missing authority: {base_url}")))?;
        let client_get = build_http_client(reqwest::redirect::Policy::limited(MAX_REDIRECTS), CONNECT_TIMEOUT)
            .map_err(RegistryHttpError::Transport)?;
        let client_no_redirect = build_http_client(reqwest::redirect::Policy::none(), CONNECT_TIMEOUT)
            .map_err(RegistryHttpError::Transport)?;
        Ok(RegistryHttpClient {
            base_url: trimmed.to_string(),
            host_header: authority.as_str().to_string(),
            client_get,
            client_no_redirect,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn netloc(&self) -> &str {
        &self.host_header
    }

    fn resolve_url(&self, path_or_url: &str) -> String {
        if path_or_url.starts_with("http://") || path_or_url.starts_with("https://") {
            path_or_url.to_string()
        } else {
            format!("{}{}", self.base_url, path_or_url)
        }
    }

    async fn send(
        client: &reqwest::Client,
        method: Method,
        url: &str,
        headers: &[(&str, &str)],
        body: Bytes,
        max_response_bytes: usize,
    ) -> Result<(StatusCode, hyper::HeaderMap, Bytes), RegistryHttpError> {
        let mut req = client.request(method.clone(), url).timeout(REQUEST_TIMEOUT);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let resp = req.send().await.map_err(|e| RegistryHttpError::Transport(e.to_string()))?;
        let status = resp.status();
        let resp_headers = resp.headers().clone();
        if method == Method::HEAD {
            return Ok((status, resp_headers, Bytes::new()));
        }
        let bytes = read_bounded(resp, max_response_bytes)
            .await
            .map_err(RegistryHttpError::Transport)?;
        Ok((status, resp_headers, bytes))
    }

    async fn get_following_redirects(
        &self,
        path: &str,
        accept: Option<&str>,
        max_bytes: usize,
    ) -> Result<(hyper::HeaderMap, Bytes), RegistryHttpError> {
        let url = self.resolve_url(path);
        let hdrs: Vec<(&str, &str)> = accept.map(|a| vec![("accept", a)]).unwrap_or_default();
        let (status, resp_headers, bytes) =
            Self::send(&self.client_get, Method::GET, &url, &hdrs, Bytes::new(), max_bytes).await?;
        if status == StatusCode::OK {
            return Ok((resp_headers, bytes));
        }
        if status == StatusCode::NOT_FOUND {
            return Err(RegistryHttpError::NotFound(path.to_string()));
        }
        let snippet = String::from_utf8_lossy(&bytes);
        Err(RegistryHttpError::Http {
            status: status.as_u16(),
            message: snippet.chars().take(256).collect(),
        })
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
        let head_url = self.resolve_url(&format!("/v2/{repository}/blobs/{digest}"));
        let (status, _, _) =
            Self::send(&self.client_no_redirect, Method::HEAD, &head_url, &[], Bytes::new(), 4096).await?;
        if status == StatusCode::OK {
            return Ok(());
        }
        let start_url = self.resolve_url(&format!("/v2/{repository}/blobs/uploads/"));
        let (status, headers, body) =
            Self::send(&self.client_no_redirect, Method::POST, &start_url, &[], Bytes::new(), 64 * 1024).await?;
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
        let put_url = self.resolve_url(&format!("{location}{sep}digest={digest}"));
        let (status, _, body) = Self::send(
            &self.client_no_redirect,
            Method::PUT,
            &put_url,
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
        let url = self.resolve_url(&format!("/v2/{repository}/manifests/{reference}"));
        let (status, headers, body) = Self::send(
            &self.client_no_redirect,
            Method::PUT,
            &url,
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
