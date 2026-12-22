//! Node exec sessions, guest access and bounded helpers.
//!
//! - R1 `POST /v1/sandboxes/{id}/exec`: [`ExecRequest::parse`],
//!   [`ExecRequest::check_direct`], [`runsc_exec_argv`], [`ExecManager::start`];
//! - R2 `GET /v1/exec/{sid}`: [`ExecManager::get`];
//! - R3 `GET /v1/exec/{sid}/events`: [`ExecManager::events`];
//! - R4 `POST /v1/exec/{sid}/stdin`: [`ExecManager::stdin`];
//! - R5 `POST /v1/exec/{sid}/close-stdin`: [`ExecManager::close_stdin`];
//! - R6 `POST /v1/exec/{sid}/signal`: [`ExecManager::signal`].

pub mod access;
pub mod helper;
mod argv;
mod decode;
mod error;
mod manager;
mod request;
mod time;

pub use argv::runsc_exec_argv;
pub use decode::Utf8Decoder;
pub use error::ExecError;
pub use crate::http_util::Reply;
pub use manager::{ExecLimits, ExecManager, StartTimings, new_session_id, valid_session_prefix};
pub use request::{EventsQuery, ExecRequest, StdinRequest, parse_qs, parse_signal, py_float, py_int, query_bool};
pub use time::{format_utc_ns, isoformat};
