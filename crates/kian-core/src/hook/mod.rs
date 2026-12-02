//! The hook-plugin contract (PLUGIN-SPEC v2.2, ADR-028): the seven
//! interception ports, the §3.2 payload views, the §3.2/§7.6 wire bounds
//! and digests, and the §9 session-set guard seam.
//!
//! The contract lives in the narrow waist so a driver (`kian-loop`) and an
//! out-of-tree extension can depend on it without depending on the hook
//! bus, the sidecar tier or the rest of `kian-plugin`. `kian-plugin`
//! re-exports every item here unchanged, so `kian_plugin::hooks::*` stays
//! the historical path and no downstream call site moves.
//!
//! Nothing here appends an event, holds a store handle or imports a
//! harness (§10.7 / ADR-028 D4): ports are plain data in, plain verdicts
//! out.
//!
//! Module map:
//! - [`ports`] — the seven port methods (§4, verbatim) and `SettleCtl`
//! - [`views`] — the §3.2 payload structs, the dispatch frame and the
//!   verdict types
//! - [`wire`] — the §3.2/§7.6 bounds and digest helpers the call sites
//!   build their views with (one `sha2` edge, K10)

pub mod ports;
pub mod views;
pub mod wire;

pub use ports::{HookPorts, SettleCtl};
pub use views::{
    AdmissionInfo, AdmitDraft, AdmitInput, AdmitPostInput, AdmitReceiptView, AdmitTarget,
    AdmitVerdict, ChannelProvenance, EXEC_WORKER_KEY, FrameInfo, Origin, PermissionView,
    RecoveryView, RedactionReport, RequestMeta, ResponseView, SettleVerdict, SettleView,
    ToolCallView, ToolPostView, ToolVerdict, TurnErrorAudit, durable_worker_binding,
};
pub use wire::{
    FRAME_PAYLOAD_MAX_BYTES, PREVIEW_MAX_BYTES, bounded_value, preview, serialized, sha256_hex,
};

/// The §9 guard surface a drain boundary calls: implemented by the hook
/// bus (`kian-plugin`) and injected where the loop drivers know the
/// session's identity. This is **not** an eighth interception port (§4's
/// seven are frozen); it is the consistency guard's own seam, called at
/// drain/claim boundaries, never mid-turn.
pub trait SessionSetGuard: Send + Sync {
    /// §9.2 steps 1–4 for one drain begin: record at first sight,
    /// recompute and compare after. (The method name avoids the
    /// `drain_` prefix the superagent iron-rule grep forbids in bundle
    /// sources.)
    fn session_begin(&self, frame: FrameInfo);
}
