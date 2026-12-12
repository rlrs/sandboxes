//! Shared HTTP response, Bearer-auth, and pooled `reqwest` client helpers for `ucloud-noded`.

use std::sync::Once;
use std::time::Duration;

use axum::extract::State;
use axum::http::header::{self, HeaderMap, HeaderName, HeaderValue};
use axum::http::{Request, Response, StatusCode};
use axum::middleware::Next;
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

pub fn retryable_503(message: &str, code: &str) -> Response<Body> {
    json_response(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"error": message, "error_code": code, "retryable": true}),
        &[("Retry-After", "1"), ("X-UCloud-Sandbox-Retryable", "true")],
    )
}
