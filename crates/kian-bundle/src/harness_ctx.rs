//! The drain-context ports the in-tree harness adapters drive against.
//!
//! The bridge skeleton ([kian_harness::BridgeCtx]) and the dsh driver
//! ([kian_dsh::DshCtx]) each own a narrow drain port. This module adapts both
//! onto the object-safe out-of-tree port ([kian_core::seams::DrainAccess]) and
//! erases every concrete driver behind
//! [kian_core::seams::ExtensionLoopDriver], so the kernel holds one table of
//! handles and names no adapter type (ADR-119). Fencing and the end write stay
//! in the engine: these ports never reach the store.

use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_core::events::{Event, EventKind};
use kian_core::model::{Epoch, InputRow, SessionId};
use kian_core::seams::{
    DrainAccess, DrainAccessError, ExtensionLoopDriver, LoopDriver, LoopOutcome,
};
use serde_json::Value;

/// The bridge skeleton's port over the engine's drain handle.
struct BridgeCtxAdapter(Arc<dyn DrainAccess>);

impl kian_harness::BridgeCtx for BridgeCtxAdapter {
    fn session(&self) -> SessionId {
        self.0.session()
    }

    fn epoch(&self) -> Epoch {
        self.0.epoch()
    }

    fn in_turn(&self) -> bool {
        self.0.in_turn()
    }

    fn events(&self) -> BoxFuture<'_, Result<Vec<Event>, kian_harness::BridgeCtxError>> {
        let fut = self.0.events();
        Box::pin(async move {
            fut.await
                .map(|events| (*events).clone())
                .map_err(bridge_ctx_error)
        })
    }

    fn append(
        &self,
        kind: EventKind,
        bytes: Value,
    ) -> BoxFuture<'_, Result<Event, kian_harness::BridgeCtxError>> {
        let fut = self.0.append(kind, bytes);
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn begin_turn(
        &self,
        bytes: Value,
    ) -> BoxFuture<'_, Result<Event, kian_harness::BridgeCtxError>> {
        let fut = self.0.begin_turn(bytes);
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn end_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, kian_harness::BridgeCtxError>> {
        let fut = self.0.end_turn(bytes);
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn take_eligible_inputs(
        &self,
    ) -> BoxFuture<'_, Result<Vec<InputRow>, kian_harness::BridgeCtxError>> {
        let fut = self.0.take_eligible_inputs();
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn has_eligible_inputs(&self) -> BoxFuture<'_, Result<bool, kian_harness::BridgeCtxError>> {
        let fut = self.0.has_eligible_inputs();
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    // v1 keeps the historical false: the mounted bridge does not forward an
    // interrupt control frame mid-episode; the engine honors its own flag at
    // outcome boundaries.
}

fn bridge_ctx_error(err: DrainAccessError) -> kian_harness::BridgeCtxError {
    match err {
        DrainAccessError::NotAtSafeBoundary { .. } => {
            kian_harness::BridgeCtxError::NotAtSafeBoundary
        }
        other => kian_harness::BridgeCtxError::Failure(other.to_string()),
    }
}

/// The dsh driver's port over the engine's drain handle.
struct DshCtxAdapter(Arc<dyn DrainAccess>);

impl kian_dsh::DshCtx for DshCtxAdapter {
    fn session(&self) -> SessionId {
        self.0.session()
    }

    fn epoch(&self) -> Epoch {
        self.0.epoch()
    }

    fn in_turn(&self) -> bool {
        self.0.in_turn()
    }

    fn events(&self) -> BoxFuture<'_, Result<Vec<Event>, kian_dsh::DshCtxError>> {
        let fut = self.0.events();
        Box::pin(async move {
            fut.await
                .map(|events| (*events).clone())
                .map_err(dsh_ctx_error)
        })
    }

    fn append(
        &self,
        kind: EventKind,
        bytes: Value,
    ) -> BoxFuture<'_, Result<Event, kian_dsh::DshCtxError>> {
        let fut = self.0.append(kind, bytes);
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn begin_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, kian_dsh::DshCtxError>> {
        let fut = self.0.begin_turn(bytes);
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn end_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, kian_dsh::DshCtxError>> {
        let fut = self.0.end_turn(bytes);
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn take_eligible_inputs(&self) -> BoxFuture<'_, Result<Vec<InputRow>, kian_dsh::DshCtxError>> {
        let fut = self.0.take_eligible_inputs();
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn has_eligible_inputs(&self) -> BoxFuture<'_, Result<bool, kian_dsh::DshCtxError>> {
        let fut = self.0.has_eligible_inputs();
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }
}

fn dsh_ctx_error(err: DrainAccessError) -> kian_dsh::DshCtxError {
    match err {
        DrainAccessError::NotAtSafeBoundary { .. } => kian_dsh::DshCtxError::NotAtSafeBoundary,
        other => kian_dsh::DshCtxError::Failure(other.to_string()),
    }
}

/// The shared bridge driver erased behind the out-of-tree loop port.
pub(crate) struct ErasedBridgeDriver(Arc<kian_harness::BridgeDriver>);

impl ErasedBridgeDriver {
    pub(crate) fn new(driver: Arc<kian_harness::BridgeDriver>) -> Self {
        Self(driver)
    }
}

impl ExtensionLoopDriver for ErasedBridgeDriver {
    fn drive(&self, drain: Arc<dyn DrainAccess>) -> BoxStream<'static, LoopOutcome> {
        self.0
            .drive(Arc::new(BridgeCtxAdapter(drain)) as Arc<dyn kian_harness::BridgeCtx>)
    }
}

/// The dsh driver erased behind the out-of-tree loop port.
pub(crate) struct ErasedDshDriver(Arc<kian_dsh::DshDriver>);

impl ErasedDshDriver {
    pub(crate) fn new(driver: Arc<kian_dsh::DshDriver>) -> Self {
        Self(driver)
    }
}

impl ExtensionLoopDriver for ErasedDshDriver {
    fn drive(&self, drain: Arc<dyn DrainAccess>) -> BoxStream<'static, LoopOutcome> {
        self.0
            .drive(Arc::new(DshCtxAdapter(drain)) as Arc<dyn kian_dsh::DshCtx>)
    }
}
