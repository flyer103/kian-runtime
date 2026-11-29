//! `kian-sdk` — the wire-only embedded SDK for a running `kian serve`
//! (DESIGN §7's KSDK row).
//!
//! The crate speaks the frozen wire contract and nothing else:
//! JSON-RPC 2.0 over `POST /rpc` (control plane) and `POST /ops/rpc`
//! (operational plane), plus the `GET /sessions/{id}/events` SSE stream.
//! It depends on **no kian crate** — the SDK is embeddable anywhere a
//! Rust HTTP client can run.
//!
//! # Freeze discipline (the event-kinds rule applied to the API)
//!
//! This crate's public surface **is** the wire contract. After
//! it is **additive-only**: removing or reshaping a method,
//! param, response field, or error code is a breaking change and
//! requires a new plan round — the same governance as event kinds.
//!
//! # Layout
//!
//! - [`KianClient`] — the transport (`rpc`/`ops`) and the typed surface
//!   v1 (`create_session`, `submit`, `steer`, `queue`, `interrupt`,
//!   `raise_budget`, `pending`, `projection`, `job_status`, the `events`
//!   and one-shot job-status SSE helpers, the ops wrappers, and the pure
//!   derived-event-id helper `KianClient::event_id`).
//! - [`ClientError`] — typed, matchable errors (never string-parsed).
//! - [`SseFrame`] / [`JobStatusFrame`] — parsed per-session and job-status
//!   stream frames.

// Private: the uuid-v5 mirror behind `KianClient::event_id`. Not
// part of the frozen wire surface — only the helper is public.
mod derived;
pub mod error;
pub mod sse;
pub mod transport;
pub mod typed;

pub use error::{
    CODE_INTERNAL, CODE_SESSION_BUSY, CODE_SESSION_IDLE, CODE_SESSION_TERMINAL,
    CODE_UNKNOWN_SESSION, ClientError,
};
pub use sse::{JobStatusError, JobStatusFrame, SseFrame};
pub use transport::KianClient;
pub use typed::{
    ConfirmResult, CreateSessionResult, InputAck, InterruptResult, JobStatusParams,
    JobStatusResult, MockSendReceipt, PendingAsk, PendingResult, ProjectionResult,
    ProjectionVersioned, RaiseBudgetResult, ResetReceipt, WakeOutcome,
};

/// The session/run online range is archived (`-32007`).
pub const CODE_ARCHIVED: i64 = -32007;
/// No admitted row and no valid job run names the canonical run id (`-32009`).
pub const CODE_UNKNOWN_JOB_RUN: i64 = -32009;

impl ClientError {
    /// The addressed online range is archived (`-32007`).
    #[must_use]
    pub fn is_archived(&self) -> bool {
        self.rpc_code() == Some(CODE_ARCHIVED)
    }

    /// The canonical job run is absent (`-32009`).
    #[must_use]
    pub fn is_unknown_job_run(&self) -> bool {
        self.rpc_code() == Some(CODE_UNKNOWN_JOB_RUN)
    }
}

#[cfg(test)]
mod tests {
    use super::{CODE_ARCHIVED, CODE_UNKNOWN_JOB_RUN, ClientError};

    #[test]
    fn job_status_error_codes_are_matchable() {
        let archived = ClientError::Rpc {
            code: CODE_ARCHIVED,
            message: "archived".into(),
        };
        let unknown = ClientError::Rpc {
            code: CODE_UNKNOWN_JOB_RUN,
            message: "unknown_job_run".into(),
        };
        assert_eq!(CODE_ARCHIVED, -32007);
        assert_eq!(CODE_UNKNOWN_JOB_RUN, -32009);
        assert!(archived.is_archived());
        assert!(unknown.is_unknown_job_run());
        assert!(!archived.is_unknown_job_run());
    }
}
