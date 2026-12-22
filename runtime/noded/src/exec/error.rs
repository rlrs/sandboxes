//! Exec request and session failures.

use crate::http_util::Reply;
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecError {
    /// A `ValueError`: 400 `{"error"}`.
    BadRequest(String),
    /// 404 `{"error"}` (R2, R3 unknown sessions).
    NotFound(String),
    /// R1's `SandboxCapacityUnavailableError`/`ExecSessionCapacityError`:
    /// 503 `node_active_exec_deferred`, `Retry-After: 1` only.
    ExecDeferred(String),
    /// Any other `RuntimeError`: 503 `{"error"}`.
    Unavailable(String),
}

impl ExecError {
    pub fn message(&self) -> &str {
        match self {
            ExecError::BadRequest(message)
            | ExecError::NotFound(message)
            | ExecError::ExecDeferred(message)
            | ExecError::Unavailable(message) => message,
        }
    }

    pub fn reply(&self) -> Reply {
        match self {
            Self::BadRequest(msg) => Reply::error(400, msg),
            Self::NotFound(msg) => Reply::error(404, msg),
            Self::Unavailable(msg) => Reply::error(503, msg),
            Self::ExecDeferred(msg) => Reply {
                status: 503,
                body: json!({"error": msg, "error_code": "node_active_exec_deferred", "retryable": true}),
                headers: vec![("Retry-After", "1")],
            },
        }
    }
}

impl std::fmt::Display for ExecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for ExecError {}
