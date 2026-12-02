//! `HookPorts` for the concrete hook bus (PLUGIN-SPEC §4): the trait lives
//! in `kian_core::hook` so a driver (`kian-loop`) and an extension depend on
//! the contract, not on this crate; the bus keeps its forwarding impl here.

use std::sync::Arc;

use futures::future::BoxFuture;

use kian_core::hook::views::{
    AdmitDraft, AdmitVerdict, RecoveryView, RequestMeta, ResponseView, SettleVerdict, SettleView,
    ToolCallView, ToolPostView, ToolVerdict,
};
use kian_core::hook::{HookPorts, SettleCtl};

use super::bus::HookBus;

impl HookPorts for HookBus {
    fn admit(&self, draft: &AdmitDraft) -> BoxFuture<'static, AdmitVerdict> {
        let bus = self.clone();
        let draft = draft.clone();
        Box::pin(async move { bus.admit(&draft).await })
    }

    fn request(&self, meta: &RequestMeta) -> BoxFuture<'static, ()> {
        let bus = self.clone();
        let meta = meta.clone();
        Box::pin(async move { bus.request(&meta).await })
    }

    fn response(&self, view: &ResponseView) -> BoxFuture<'static, ()> {
        let bus = self.clone();
        let view = view.clone();
        Box::pin(async move { bus.response(&view).await })
    }

    fn tool_pre(&self, call: &ToolCallView) -> BoxFuture<'static, ToolVerdict> {
        let bus = self.clone();
        let call = call.clone();
        Box::pin(async move { bus.tool_pre(&call).await })
    }

    fn tool_post(&self, view: &ToolPostView) -> BoxFuture<'static, ()> {
        let bus = self.clone();
        let view = view.clone();
        Box::pin(async move { bus.tool_post(&view).await })
    }

    fn recover(&self, view: &RecoveryView) -> BoxFuture<'static, ()> {
        let bus = self.clone();
        let view = view.clone();
        Box::pin(async move { bus.recover(&view).await })
    }

    fn settle(
        &self,
        view: &SettleView,
        ctl: Arc<dyn SettleCtl>,
    ) -> BoxFuture<'static, SettleVerdict> {
        let bus = self.clone();
        let view = view.clone();
        Box::pin(async move { bus.settle(&view, ctl.as_ref()).await })
    }
}
