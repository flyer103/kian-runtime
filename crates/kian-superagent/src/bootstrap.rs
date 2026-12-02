//! The session-bootstrap seam (ADR-038).
//!
//! The trait itself lives in `kian_core::seams` (ADR-106): the kernel
//! implements it for the memory plane, the bundle creators call it, so the
//! definition belongs to the narrow waist. This module keeps the historical
//! import path (`kian_superagent::bootstrap::SessionBootstrap`) working for
//! bundle call sites and tests.

pub use kian_core::seams::SessionBootstrap;
