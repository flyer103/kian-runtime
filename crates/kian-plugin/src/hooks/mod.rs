//! `kian-plugin::hooks` — the hook-plugin core (PLUGIN-SPEC v2.2,
//! ADR-028): the hook-scoped tier-0 registry, the grant model, the
//! dispatch bus and the sidecar tier. The *contract* — the seven ports,
//! the §3.2 payload views and the §3.2/§7.6 wire bounds — lives in
//! [`kian_core::hook`] (the narrow waist) and is re-exported here, so a
//! driver or an extension depends on the contract without depending on
//! this crate.
//!
//! The bus never writes events, never touches projections and never
//! imports a harness (§10.7 / ADR-028 D4): it is called from control
//! flow and returns verdicts. Nothing in this module can append an event.
//!
//! Module map (K1 — later phases grow `sidecar/`, `resolve.rs`,
//! `digest.rs` without moving these):
//! - [`ids`] — the closed §3.1 catalog (`HookId`, `HookMode`,
//!   `HookClass`), the empty harness registry (§3.6)
//! - [`grants`] — the closed §5.1 grant set and the reply → required
//!   grant map (§3.3)
//! - [`registry`] — hook-scoped tier-0 registration (§5.3) over the
//!   existing `Disposer`
//! - [`failure`] — failure classification and the grant-keyed class
//!   defaults (§11.1); [`failure::resolve_outcome`] is the only place a
//!   reply becomes a verdict (K6)
//! - [`bus`] — the `HookBus` façade: §8.3 dispatch order, the §4.1
//!   admission grid, `admit_post`, the §4.6 settle decisioning, the
//!   §10.6 audit lines and the K7 veto marker; [`port_impl`] holds the
//!   `HookPorts` forwarding impl
//! - [`session`] — the §9 session-set guard's bus-side state (the guard
//!   trait itself is `kian_core::hook::SessionSetGuard`)
//! - [`sidecar`] — the P3a sidecar tier: §6 manifest, §7 stdio ABI,
//!   the spawn-hardened runner with §6.4/§6.5 counters and quarantine

pub mod bus;
pub mod digest;
pub mod failure;
pub mod grants;
pub mod ids;
pub mod registry;
pub mod resolve;
pub mod session;
pub mod sidecar;

mod port_impl;

pub use bus::{
    DEFAULT_MAX_SETTLE_VETOS, HookBus, VETO_MARKER_PREFIX, is_veto_marker, veto_marker,
    veto_marker_prefix,
};
pub use digest::{process_sha256, set_digest};
pub use failure::{Cause, ClassDefault, FailureClass, Outcome, SpeechCode, resolve_outcome};
pub use grants::{
    Grant, GrantError, GrantSet, ReplyShape, observe_grant_for_class, reply_required_grant,
    veto_grant_for_class,
};
pub use ids::{
    HARNESS_REGISTRY, HarnessPoint, HookClass, HookId, HookMode, PayloadKind, catalog,
    harness_declared,
};
pub use registry::{
    HandlerId, HookFn, HookPayload, HookReply, Registry, ReplyErrCode, SessionScope,
    global_registry, register, register_scoped,
};
pub use resolve::{
    EffectivePlugin, InstanceDecl, LimitOverrides, Resolution, ResolveError, ResolveErrorCode,
    ScopesConfig, SidecarConfig, WorkerScope, resolve, validate, validate_shape,
};
pub use session::SidecarRuntime;

// The contract surface (ports, payload views, wire bounds, the §9 guard
// trait) is the narrow-waist seam defined in `kian_core::hook`; re-exported
// verbatim so every historical `kian_plugin::hooks::*` path keeps
// resolving.
pub use kian_core::hook::*;
