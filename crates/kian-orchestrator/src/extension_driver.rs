//! The drain-access shim for out-of-tree loop drivers (ADR-105).
//!
//! [`ExtensionLoopDriver`] is defined in the narrow waist
//! (`kian_core::seams`) against the store-free [`DrainAccess`] port. This
//! module adapts the concrete [`DrainCtx`] onto that port, so an extension
//! loop runs as an ordinary `LoopDriver<Ctx = DrainCtx>` without ever seeing
//! the store, the inbox or the engine.
//!
//! Fencing and the expected-sequence CAS stay inside the engine: every
//! proxied append goes through [`DrainCtx::append`], which builds the
//! `AppendGuard` from the drain's own epoch. The port cannot express an epoch
//! or a sequence number, so a driver cannot write past a stolen claim
//! (constraint 5). The end write is not proxied at all — the engine alone ends
//! the session (constraint 4).

use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_core::events::{Event, EventKind};
use kian_core::model::{Epoch, InputRow, SessionId};
use kian_core::seams::{
    DrainAccess, DrainAccessError, ExtensionLoopDriver, LoopDriver, LoopOutcome,
};
use kian_store::StoreError;
use serde_json::Value;

use crate::engine::{DrainCtx, EngineError};

/// An out-of-tree [`ExtensionLoopDriver`] adapted to the drain.
///
/// Non-generic on purpose: [`crate::engine::Engine`] requires `D: Sized`, so
/// the adapter holds the `dyn` driver and acts as the type-erased slot (the
/// same shape as the memory router).
pub struct ExtensionLoop {
    inner: Arc<dyn ExtensionLoopDriver>,
}

impl ExtensionLoop {
    #[must_use]
    pub fn new(inner: Arc<dyn ExtensionLoopDriver>) -> Self {
        Self { inner }
    }
}

impl LoopDriver for ExtensionLoop {
    type Ctx = DrainCtx;

    fn drive(&self, ctx: Self::Ctx) -> BoxStream<'static, LoopOutcome> {
        self.inner.drive(Arc::new(CtxDrainAccess(ctx)))
    }
}

/// The [`DrainAccess`] view over one drain's context.
struct CtxDrainAccess(DrainCtx);

impl DrainAccess for CtxDrainAccess {
    fn session(&self) -> SessionId {
        self.0.session()
    }

    fn epoch(&self) -> Epoch {
        self.0.epoch()
    }

    fn in_turn(&self) -> bool {
        self.0.in_turn()
    }

    fn interrupt_requested(&self) -> bool {
        self.0.interrupt_requested()
    }

    fn events(&self) -> BoxFuture<'static, Result<Arc<Vec<Event>>, DrainAccessError>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.events().await.map_err(map_engine_error) })
    }

    fn append(
        &self,
        kind: EventKind,
        bytes: Value,
    ) -> BoxFuture<'static, Result<Event, DrainAccessError>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.append(kind, bytes).await.map_err(map_engine_error) })
    }

    fn begin_turn(&self, bytes: Value) -> BoxFuture<'static, Result<Event, DrainAccessError>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.begin_turn_with(bytes).await.map_err(map_engine_error) })
    }

    fn end_turn(&self, bytes: Value) -> BoxFuture<'static, Result<Event, DrainAccessError>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.end_turn_with(bytes).await.map_err(map_engine_error) })
    }

    fn take_eligible_inputs(&self) -> BoxFuture<'static, Result<Vec<InputRow>, DrainAccessError>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.take_eligible_inputs().await.map_err(map_engine_error) })
    }

    fn has_eligible_inputs(&self) -> BoxFuture<'static, Result<bool, DrainAccessError>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.has_eligible_inputs().await.map_err(map_engine_error) })
    }

    fn artifact_bytes(&self, artifact_id: String) -> BoxFuture<'static, Option<Vec<u8>>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.artifact_bytes(&artifact_id).await })
    }
}

/// Project an engine failure onto the port's vocabulary. A stale epoch or a
/// sequence mismatch means the claim moved on: `Fenced` is terminal for the
/// driver. Everything else it cannot act on is a stream failure — the drain's
/// supervised settle decides the outcome (constraint 7), the port never
/// invents a verdict.
fn map_engine_error(e: EngineError) -> DrainAccessError {
    match e {
        EngineError::NotAtSafeBoundary { session } => {
            DrainAccessError::NotAtSafeBoundary { session }
        }
        EngineError::AppendRetryExhausted { session } => {
            DrainAccessError::AppendRetryExhausted { session }
        }
        EngineError::SessionTerminal { session } => DrainAccessError::SessionTerminal { session },
        EngineError::Store(StoreError::StaleEpoch { session, .. })
        | EngineError::Store(StoreError::SeqMismatch { session, .. }) => {
            DrainAccessError::Fenced { session }
        }
        other => DrainAccessError::Stream {
            reason: other.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::{DrainAccessError, StoreError, map_engine_error};
    use crate::engine::EngineError;
    use kian_core::model::{Epoch, SessionId};

    fn session() -> SessionId {
        SessionId(Uuid::nil())
    }

    #[test]
    fn a_stale_epoch_or_seq_mismatch_is_a_terminal_fence() {
        let s = session();
        let stale = EngineError::Store(StoreError::StaleEpoch {
            session: s,
            event_epoch: Epoch(3),
            current_epoch: Epoch(4),
        });
        assert_eq!(
            map_engine_error(stale),
            DrainAccessError::Fenced { session: s }
        );
        let mismatch = EngineError::Store(StoreError::SeqMismatch {
            session: s,
            expected_seq: 7,
            actual_next: 9,
        });
        assert_eq!(
            map_engine_error(mismatch),
            DrainAccessError::Fenced { session: s }
        );
    }

    #[test]
    fn boundary_append_budget_and_terminal_errors_keep_their_variant() {
        let s = session();
        assert_eq!(
            map_engine_error(EngineError::NotAtSafeBoundary { session: s }),
            DrainAccessError::NotAtSafeBoundary { session: s }
        );
        assert_eq!(
            map_engine_error(EngineError::AppendRetryExhausted { session: s }),
            DrainAccessError::AppendRetryExhausted { session: s }
        );
        assert_eq!(
            map_engine_error(EngineError::SessionTerminal { session: s }),
            DrainAccessError::SessionTerminal { session: s }
        );
    }

    #[test]
    fn anything_else_is_an_opaque_stream_failure() {
        let mapped = map_engine_error(EngineError::ReleaseQueueGate("gate closed".into()));
        match mapped {
            DrainAccessError::Stream { reason } => assert!(reason.contains("gate closed")),
            other => panic!("expected Stream, got {other:?}"),
        }
    }
}
