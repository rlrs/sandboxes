//! Shared HTTP response, Bearer-auth, and pooled `reqwest` client helpers for `ucloud-noded`.

use std::sync::Once;
use std::time::Duration;

use axum::extract::State;
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::{Request, Response, StatusCode};
use axum::middleware::Next;
use axum::response::IntoResponse;
use bytes::Bytes;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;

use crate::Body;

static RUSTLS_INIT: Once = Once::new();

pub fn build_http_client(
    redirect: reqwest::redirect::Policy,
    connect_timeout: Duration,
) -> Result<reqwest::Client, String> {
    RUSTLS_INIT.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
    reqwest::Client::builder()
        .use_rustls_tls()
        .no_proxy()
        .tcp_nodelay(true)
        .redirect(redirect)
        .connect_timeout(connect_timeout)
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))
}

pub async fn read_bounded(mut resp: reqwest::Response, max_bytes: usize) -> Result<Bytes, String> {
    let mut out = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| format!("read response body: {e}"))? {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!("response body exceeds {max_bytes} byte limit"));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(out))
}

pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && bool::from(left.ct_eq(right))
}

pub fn has_bearer_headers(headers: &HeaderMap, token: &[u8]) -> bool {
    let supplied = headers
        .get(header::AUTHORIZATION)
        .map(|v| v.as_bytes())
        .and_then(|v| v.strip_prefix(b"Bearer "));
    supplied.is_some_and(|s| !s.is_empty() && constant_time_eq(s, token))
}

pub fn has_bearer<B>(request: &Request<B>, token: &[u8]) -> bool {
    has_bearer_headers(request.headers(), token)
}

pub fn full(bytes: impl Into<Bytes>) -> Body {
    Body::from(bytes.into())
}

pub fn json_response(status: StatusCode, payload: Value, extra_headers: &[(&str, &str)]) -> Response<Body> {
    let body = serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(full(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    for (name, value) in extra_headers {
        if let (Ok(name), Ok(value)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value)) {
            headers.insert(name, value);
        }
    }
    response
}

pub fn not_found() -> Response<Body> {
    json_response(StatusCode::NOT_FOUND, json!({"error": "not found"}), &[])
}

pub fn unauthorized() -> Response<Body> {
    json_response(
        StatusCode::UNAUTHORIZED,
        json!({"error": "unauthorized"}),
        &[("WWW-Authenticate", "Bearer")],
    )
}

pub async fn require_bearer(
    State(token): State<Bytes>,
    request: Request<Body>,
    next: Next,
) -> Response<Body> {
    if has_bearer(&request, &token) {
        next.run(request).await
    } else {
        unauthorized()
    }
}

pub type HttpResult<T = Reply> = Result<T, Reply>;

#[derive(Clone, Debug, PartialEq)]
pub struct Reply {
    pub status: u16,
    pub body: Value,
    pub headers: Vec<(&'static str, &'static str)>,
}

impl Reply {
    pub fn new(status: u16, body: Value) -> Self {
        Reply { status, body, headers: Vec::new() }
    }

    pub fn ok(body: Value) -> Self {
        Reply::new(200, body)
    }

    pub fn error(status: u16, message: impl ToString) -> Self {
        Self::new(status, json!({"error": message.to_string()}))
    }

    pub fn not_found() -> Self {
        Self::error(404, "not found")
    }

    pub fn retryable(message: &str, code: &str) -> Self {
        Self {
            status: 503,
            body: json!({"error": message, "error_code": code, "retryable": true}),
            headers: vec![("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
        }
    }

    /// Compact JSON in insertion order, matching the original wire format.
    pub fn body_bytes(&self) -> Vec<u8> {
        crate::pyjson::dumps_ordered(&self.body).into_bytes()
    }
}

impl IntoResponse for Reply {
    fn into_response(self) -> Response<Body> {
        let mut response = Response::new(full(self.body_bytes()));
        *response.status_mut() = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        for (name, value) in self.headers {
            headers.insert(name, HeaderValue::from_static(value));
        }
        response
    }
}

/// Guest routes accept fixed-length requests only.
pub async fn require_fixed_body(request: Request<Body>, next: Next) -> Response<Body> {
    if request.headers().contains_key(header::TRANSFER_ENCODING) {
        return not_found();
    }
    next.run(request).await
}

pub async fn read_guest_body(body: Body) -> Result<Bytes, &'static str> {
    use http_body_util::{BodyExt, Limited};
    Limited::new(body, 16 * 1024 * 1024).collect().await.map(|c| c.to_bytes())
        .map_err(|_| "request body ended before Content-Length bytes were read")
}
