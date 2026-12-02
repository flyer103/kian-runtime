//! The reference bundle's job policy (ADR-117).
//!
//! JOB-MODEL 5.3, 9.2 and 13 make the conductor, its ports and the trigger
//! coordinator policy, not kernel semantics: a run is an ordinary session and
//! every port here is an adapter over a kernel seam. The kernel assembly used
//! to construct them inline; it now asks this policy for the conductor and
//! only mounts the result, so a host that contributes no policy contributes no
//! conductor either (a job-marked stream then settles honestly).

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::job_runtime::{
    JobAlertPort, JobChildCancelPort, JobClock, JobTriggerAssembly, StoreRunLookupPort,
    deliver_port, run_port_for_ctx,
};
use crate::selfdev_publish::GitPublishPort;
use futures::future::BoxFuture;
use kian_cli::bundle::{JobBundlePolicy, JobWiring, JobWiringInput};
use kian_cli::config::{ChannelConfig, SelfdevPublishSection};
use kian_cli::job_config::JobCatalog;
use kian_cli::superagent::{EmptyDirectory, EngineInbox, StoreWorkerStreams};
use kian_orchestrator::SystemClock;
use kian_store::{ArtifactStore, EventStore};
use kian_superagent::job::conduct::{
    AlertPort, JobDeps, JobLoopDriver, PublishPort, UnconfiguredPublish,
};
use kian_superagent::{ChannelEventObserver, InboxWriter, WorkerDirectoryPort};

/// The conductor, its ports and the trigger coordinator, as the reference
/// bundle wires them over kernel seams.
pub struct BundleJobPolicy {
    store: EventStore,
    inbox: Arc<EngineInbox>,
    publish: Arc<dyn PublishPort>,
    artifact_store: Option<Arc<ArtifactStore>>,
    alerts: Arc<JobAlertPort>,
    triggers: Arc<JobTriggerAssembly>,
    selfdev: Option<SelfdevPublishSection>,
}

impl BundleJobPolicy {
    #[must_use]
    pub fn new(
        store: EventStore,
        inbox: Arc<EngineInbox>,
        job_channels: BTreeMap<String, ChannelConfig>,
        publish_section: Option<SelfdevPublishSection>,
        artifact_store: Option<Arc<ArtifactStore>>,
    ) -> Self {
        let wake: Arc<dyn InboxWriter> = Arc::clone(&inbox) as Arc<dyn InboxWriter>;
        let alerts = JobAlertPort::new(Arc::clone(&wake));
        let triggers = JobTriggerAssembly::new(store.clone(), wake, job_channels);
        let publish: Arc<dyn PublishPort> = match publish_section.as_ref() {
            Some(section) => Arc::new(GitPublishPort::from_config(section)),
            None => Arc::new(UnconfiguredPublish),
        };
        Self {
            store,
            inbox,
            publish,
            artifact_store,
            alerts,
            triggers,
            selfdev: publish_section,
        }
    }
}

impl JobBundlePolicy for BundleJobPolicy {
    fn wire(&self, input: JobWiringInput<'_>) -> JobWiring {
        let directory: Arc<dyn WorkerDirectoryPort> = match input.directory {
            Some(directory) => directory,
            None => Arc::new(EmptyDirectory),
        };
        let child_cancel = JobChildCancelPort::new(
            Arc::clone(&self.inbox) as Arc<dyn kian_superagent::job::inbox::InboxWriter>,
            Arc::clone(&self.inbox) as Arc<dyn InboxWriter>,
            StoreWorkerStreams::new(self.store.clone()),
        );
        let mut deps = JobDeps::new(
            StoreWorkerStreams::new(self.store.clone()),
            Arc::clone(input.spawner),
            directory,
            deliver_port(input.channels),
            Arc::clone(&self.alerts) as Arc<dyn AlertPort>,
            Arc::new(JobClock::new(Arc::new(SystemClock))),
        )
        .with_publish(Arc::clone(&self.publish))
        .with_child_cancel(child_cancel)
        .with_run_lookup(Arc::new(StoreRunLookupPort::new(self.store.clone())));
        if let Some(store) = self.artifact_store.as_ref() {
            deps = deps.with_artifact_blobs(Arc::new(
                kian_cli::artifacts::StoreArtifactBlobPort::new(Arc::clone(store)),
            ));
        }
        JobWiring {
            job_side: Some(JobLoopDriver::new(run_port_for_ctx(), Arc::new(deps))),
        }
    }

    fn install_catalog(&self, catalog: Arc<JobCatalog>) {
        self.alerts.install(Arc::clone(&catalog));
        self.triggers.install(catalog);
    }

    fn channel_observer(&self) -> Option<Arc<dyn ChannelEventObserver>> {
        Some(Arc::clone(self.triggers.coordinator()) as Arc<dyn ChannelEventObserver>)
    }

    fn initialize<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if !self.triggers.coordinator().mounted() {
                return Ok(());
            }
            self.triggers.coordinator().initialize().await.map(|_| ())?;
            // JOB-MODEL 7.4: the ticker starts only after the startup inbox
            // rebuild has reconciled the cursors; the kernel arms no job
            // ticker.
            let coordinator = Arc::clone(self.triggers.coordinator());
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(
                    kian_superagent::job::trigger::JOB_TRIGGER_TICK_MS,
                ));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    let report = coordinator.pass().await;
                    tracing::debug!(
                        audits = report.audits.len(),
                        "job trigger coordinator pass complete"
                    );
                }
            });
            Ok(())
        })
    }

    fn tool_scope(
        &self,
        worker_provider: Arc<dyn kian_core::seams::ToolProvider>,
    ) -> Option<Arc<dyn kian_loop::react::ToolScope>> {
        let section = self.selfdev.as_ref()?;
        Some(Arc::new(crate::selfdev_tool::SelfdevToolScope::new(
            worker_provider,
            self.store.clone(),
            section.clone(),
        )))
    }
}
