//! kian-abi — the stable extension contract.
//!
//! An out-of-tree extension (channels, schedulers, read models, job
//! conductors, hook plugins) depends on this crate and on **no other**
//! workspace crate. It re-exports the two contract surfaces:
//!
//! - the narrow-waist concept model and seam traits from kian-core
//!   (seams, events, model, hook, …) — the same traits the runtime itself
//!   is built on, so an extension implements a seam rather than a
//!   runtime-internal type;
//! - the frozen wire client from kian-sdk (wire) — JSON-RPC + SSE, the only
//!   way an extension talks to a running runtime.
//!
//! Nothing here is a new contract: the definitions stay in their owning
//! crate (kian-core, kian-sdk) and this crate is a facade whose major
//! version follows the workspace. A break in either surface is the only
//! thing that can break an extension.
//!
//! Dependency direction (AGENTS.md constraint 10): kian-abi -> kian-core,
//! kian-sdk; the runtime never depends on this crate and never on an
//! extension.

pub use kian_core;
pub use kian_sdk;

/// The frozen wire surface: the JSON-RPC control/ops client and its types.
pub use kian_sdk as wire;

// The narrow-waist contract, re-exported module-for-module so an extension
// writes kian_abi::seams::LoopDriver (the path shape the workspace crates
// use) rather than reaching through the kian_core re-export.
pub use kian_core::{
    budget, confirmation, context, control, events, fs, hook, invariants, memory, model, repair,
    seams, secrets, state, worker,
};
