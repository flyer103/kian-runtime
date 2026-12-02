//! The reference bundle's wall-clock scheduling policy (ADR-115).
//!
//! CRON-MODEL semantics are kernel-owned: the durable schedule cursor and the
//! firing ledger stay in kian-store, and the config surface (superagent.cron
//! lowering, worktree plans) stays in kian-cli. What lives here is the policy
//! loop: the tick decision, the resident dispatcher that admits a firing as an
//! ordinary turn, the worktree arm and the kian cron operator verbs.

pub mod cli;
pub mod engine;
pub mod tick;
pub mod worktree;
