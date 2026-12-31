//! The components of the worker of a namespace, on the workflow runtime of this project
//! (`PerNSWorkerComponent` in Go).

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    headers::{CallerInfo, SERVER_VERSION, caller_type, client_name},
    metrics::Handler,
    quotas::{RateLimiter, SimpleRateLimiter},
};
use temporal_dynamicconfig::{Collection, Subscription, keys};
use temporal_namespace::Namespace;
use temporal_proto::temporal::{
    api::workflowservice::v1::workflow_service_server::WorkflowService,
    server::api::{
        adminservice::v1::admin_service_server::AdminService,
        historyservice::v1::history_service_server::HistoryService,
        matchingservice::v1::matching_service_server::MatchingService,
    },
};
use temporal_schedule::SpecBuilder;
use temporal_workflow::{
    Registry,
    worker::{self, Frontend, WorkerConfig, WorkflowCache},
};
use tokio_util::sync::CancellationToken;

use crate::{
    batcher::{self, Batcher},
    dummy,
    per_namespace::{Allocation, WorkerPlan},
    runtime::{NamespaceRuntime, RuntimeError},
    scheduler,
};

mod controller;
pub use controller::CleanupController;
mod deployment;
pub use deployment::MockDeploymentStarts;
const DEPLOYMENT: &str = "deployment-startup-probe";
const REGISTRATION: &str = "deployment-registration";

enum Deployment {
    Probe(Arc<dyn MockDeploymentStarts>),
    Registration(Arc<dyn MatchingService>),
}

const SCHEDULER: &str = "scheduler";
const BATCHER: &str = "batcher";
const DUMMY: &str = "dummy";

/// The sticky cache of the Go SDK, if the setting is 0.
const DEFAULT_CACHE_SIZE: usize = 10_000;
/// The Go SDK has the same limit if there is none in the options.
const UNLIMITED: f64 = 100_000.0;
const STICKY_TIMEOUT: temporal_common::go::Duration = temporal_common::go::Duration::from_secs(5);

/// What the components get from the server process.
pub struct Dependencies {
    /// The only namespace with a worker. Shared deployment polling remains disabled.
    pub namespace: String,
    pub config: Arc<Collection>,
    pub metrics: Handler,
    /// For polls and for the scheduler.
    pub local_frontend: Frontend,
    pub frontend: Arc<dyn WorkflowService>,
    pub admin: Arc<dyn AdminService>,
    pub history: Arc<dyn HistoryService>,
    pub migration: Arc<dyn scheduler::MigrationTarget>,
    pub admin_batch_limiter: Arc<dyn RateLimiter>,
    /// [`batcher::PAGE_SIZE`], except in tests.
    pub batch_page_size: i32,
}

pub struct Components {
    deployment: Option<Deployment>,
    deployment_deletion: bool,
    dependencies: Dependencies,
    specs: Arc<SpecBuilder>,
    cache: Arc<WorkflowCache>,
}

impl Components {
    pub fn new(dependencies: Dependencies) -> Self {
        let config = &dependencies.config;
        let warn = keys::SCHEDULER_SPEC_WARN_ITERATIONS.get(config);
        let max = keys::SCHEDULER_SPEC_MAX_ITERATIONS.get(config);
        let cache_size = match keys::WORKER_STICKY_CACHE_SIZE.get(config).get() {
            0 => DEFAULT_CACHE_SIZE,
            size => usize::try_from(size).unwrap_or(0),
        };
        Self {
            deployment: None,
            deployment_deletion: false,
            specs: Arc::new(SpecBuilder::new(move || warn.get(), move || max.get())),
            cache: WorkflowCache::new(cache_size),
            dependencies,
        }
    }

    /// Allow version cleanup only alongside live registration in the same disposable namespace.
    pub fn with_deployment_deletion(mut self, namespace: &str) -> Result<Self, String> {
        deployment::validate(namespace)?;
        if namespace != self.dependencies.namespace
            || !matches!(self.deployment, Some(Deployment::Registration(_)))
        {
            return Err("deployment deletion requires matching deployment registration".into());
        }
        self.deployment_deletion = true;
        Ok(self)
    }

    /// Opt into the two startup workflows only on an isolated namespace.
    pub fn with_mock_deployment_starts(
        mut self,
        providers: Arc<dyn MockDeploymentStarts>,
    ) -> Result<Self, String> {
        deployment::validate(&self.dependencies.namespace)?;
        self.bind_deployment(Deployment::Probe(providers))?;
        Ok(self)
    }

    fn bind_deployment(&mut self, provider: Deployment) -> Result<(), String> {
        if self.deployment.is_some() {
            return Err("deployment provider already selected".into());
        }
        self.deployment = Some(provider);
        Ok(())
    }

    /// Real registration and propagation for a dedicated evaluation namespace.
    pub fn with_deployment_registration(
        mut self,
        matching: Arc<dyn MatchingService>,
    ) -> Result<Self, String> {
        let Dependencies {
            namespace, config, ..
        } = &self.dependencies;
        deployment::validate(namespace)?;
        if keys::MATCHING_DEPLOYMENT_WORKFLOW_VERSION
            .get(config)
            .value(namespace)
            != 2
            || !(1..=100).contains(
                &keys::MATCHING_MAX_VERSIONS_IN_DEPLOYMENT
                    .get(config)
                    .value(namespace),
            )
        {
            return Err("deployment registration requires revision 2 and 1-100 versions".into());
        }
        self.bind_deployment(Deployment::Registration(matching))?;
        Ok(self)
    }

    /// Returns what keeps the limit for starts up to date.
    fn register_scheduler(
        &self,
        registry: &mut Registry,
        namespace: &Namespace,
        allocation: Allocation,
    ) -> Subscription {
        let dependencies = &self.dependencies;
        let config = &dependencies.config;
        let settings = scheduler::Settings::new(config.clone(), namespace.name());
        scheduler::register_workflow(
            registry,
            settings.clone(),
            self.specs.clone(),
            &dependencies.metrics,
        );

        let limiter = Arc::new(SimpleRateLimiter::new(1.0, 1));
        let update = {
            let limiter = limiter.clone();
            move |rps| {
                let (rate, burst) = start_limit(rps, allocation);
                limiter.set_rate_burst(rate, burst);
            }
        };
        let rps = keys::SCHEDULER_NAMESPACE_START_WORKFLOW_RPS.get(config);
        let (initial, subscription) = rps.subscribe(namespace.name(), update.clone());
        update(initial);

        let activities = scheduler::Activities {
            namespace_id: namespace.id().to_owned(),
            settings,
            start_limiter: limiter,
            frontend: dependencies.local_frontend.clone(),
            history: dependencies.history.clone(),
            migration: dependencies.migration.clone(),
        };
        scheduler::register_activities(registry, Arc::new(activities));
        subscription
    }

    fn register_batcher(&self, registry: &mut Registry, namespace: &Namespace) {
        let dependencies = &self.dependencies;
        let batcher = Batcher {
            namespace: namespace.name().to_owned(),
            namespace_id: namespace.id().to_owned(),
            config: dependencies.config.clone(),
            metrics: dependencies.metrics.clone(),
            frontend: dependencies.frontend.clone(),
            admin: dependencies.admin.clone(),
            history: dependencies.history.clone(),
            admin_limiter: dependencies.admin_batch_limiter.clone(),
            page_size: dependencies.batch_page_size,
        };
        batcher::register(registry, Arc::new(batcher));
    }

    fn worker_config(&self, plan: &WorkerPlan) -> WorkerConfig {
        let options = &plan.options;
        let or_unlimited = |rate: f64| if rate == 0.0 { UNLIMITED } else { rate };
        let sticky_timeout = if options.sticky_schedule_to_start_timeout.is_zero() {
            STICKY_TIMEOUT
        } else {
            options.sticky_schedule_to_start_timeout
        };
        WorkerConfig {
            client_name: client_name::SERVER,
            client_version: SERVER_VERSION,
            worker_heartbeats: true,
            cache: self.cache.clone(),
            workflow_pollers: count(options.max_concurrent_workflow_task_pollers),
            activity_pollers: count(options.max_concurrent_activity_task_pollers),
            concurrent_workflow_tasks: count(options.max_concurrent_workflow_task_execution_size),
            concurrent_activities: count(options.max_concurrent_activity_execution_size),
            concurrent_local_activities: count(
                options.max_concurrent_local_activity_execution_size,
            ),
            activities_per_second: or_unlimited(options.worker_activities_per_second),
            local_activities_per_second: or_unlimited(options.worker_local_activities_per_second),
            sticky_timeout,
            ..WorkerConfig::new(&plan.namespace, plan.task_queue, &options.identity)
        }
    }
}

/// The share of this worker in the starts of a namespace, and the burst.
fn start_limit(rps: f64, allocation: Allocation) -> (f64, i64) {
    let rate = rps * allocation.local as f64 / allocation.total as f64;
    (rate, (rate.ceil() as i64).max(1))
}

/// A number of slots, within what a semaphore can have.
fn count(value: i64) -> usize {
    usize::try_from(value.clamp(1, i64::from(i32::MAX))).unwrap_or(1)
}

pub(crate) fn runtime_error(error: &ServiceError) -> RuntimeError {
    let message = error.to_string();
    match error.kind() {
        ErrorKind::NamespaceNotFound(_) => RuntimeError::NamespaceNotFound(message),
        ErrorKind::InvalidArgument | ErrorKind::ClientVersionNotSupported(_) => {
            RuntimeError::Fatal(message)
        }
        _ => RuntimeError::Start(message),
    }
}

#[async_trait]
impl NamespaceRuntime for Components {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        let (name, config) = (namespace.name(), &self.dependencies.config);
        if name != self.dependencies.namespace {
            return Vec::new();
        }
        let mut components = Vec::new();
        if keys::WORKER_ENABLE_SCHEDULER.get(config).value(name) {
            components.push(SCHEDULER);
        }
        if keys::ENABLE_BATCHER_NAMESPACE.get(config).value(name) {
            components.push(BATCHER);
        }
        if let Some(provider) = &self.deployment {
            components.push(match provider {
                Deployment::Probe(_) => DEPLOYMENT,
                Deployment::Registration(_) => REGISTRATION,
            });
        }
        components.push(DUMMY);
        components
    }

    async fn run(
        &self,
        namespace: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        let mut registry = Registry::new();
        let caller = CallerInfo::background(namespace.name(), caller_type::BACKGROUND_HIGH);
        registry.run_activities_as(caller);
        let mut subscriptions = Vec::new();
        for component in components {
            match component {
                SCHEDULER => subscriptions.push(self.register_scheduler(
                    &mut registry,
                    &namespace,
                    plan.allocation,
                )),
                BATCHER => self.register_batcher(&mut registry, &namespace),
                DEPLOYMENT | REGISTRATION => {
                    if namespace.name() != self.dependencies.namespace
                        || plan.namespace != namespace.name()
                        || plan.task_queue != temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE
                    {
                        return Err(RuntimeError::Fatal(
                            "deployment worker scope mismatch".into(),
                        ));
                    }
                    use crate::deployment::workflow;
                    match &self.deployment {
                        Some(Deployment::Registration(matching)) if component == REGISTRATION => {
                            let demotion =
                                keys::MATCHING_ENABLE_WORKER_DEPLOYMENT_VERSION_DEMOTION_SIGNAL
                                    .get(&self.dependencies.config);
                            if demotion.get() && !self.deployment_deletion {
                                return Err(RuntimeError::Fatal(
                                    "signal demotion requires scoped deployment drainage".into(),
                                ));
                            }
                            let limit = keys::MATCHING_MAX_VERSIONS_IN_DEPLOYMENT
                                .get(&self.dependencies.config);
                            let scope = namespace.name().to_owned();
                            workflow::register_scoped(
                                &mut registry,
                                workflow::ScopedSettings {
                                    limit: Arc::new(move || limit.value(&scope)),
                                    signal_demotion: Arc::new(move || demotion.get()),
                                    eviction: self.deployment_deletion,
                                },
                            );
                            workflow::reads::register_discovery(
                                &mut registry,
                                workflow::reads::VersionDiscovery::new(
                                    self.dependencies.history.clone(),
                                    &namespace,
                                    self.dependencies.config.clone(),
                                ),
                                matching.clone(),
                            );
                            workflow::register_controller_status(
                                &mut registry,
                                self.dependencies.frontend.clone(),
                            );
                            workflow::register_routing(
                                &mut registry,
                                self.dependencies.history.clone(),
                                namespace.id().to_owned(),
                                keys::MAX_ID_LENGTH_LIMIT
                                    .get(&self.dependencies.config)
                                    .get(),
                                self.deployment_deletion
                                    .then(|| namespace.name().to_owned()),
                            );
                            if self.deployment_deletion {
                                deployment::register_drainage(
                                    &mut registry,
                                    self.dependencies.frontend.clone(),
                                    namespace.name().to_owned(),
                                );
                                workflow::pollers::register(
                                    &mut registry,
                                    matching.clone(),
                                    namespace.id().to_owned(),
                                );
                            }
                            workflow::register_matching(
                                &mut registry,
                                matching.clone(),
                                namespace.id().to_owned(),
                            );
                        }
                        Some(Deployment::Probe(provider)) if component == DEPLOYMENT => {
                            let discovery =
                                crate::deployment::workflow::reads::VersionDiscovery::new(
                                    self.dependencies.history.clone(),
                                    &namespace,
                                    self.dependencies.config.clone(),
                                );
                            deployment::register(&mut registry, provider.clone(), discovery);
                        }
                        _ => {
                            return Err(RuntimeError::Fatal("deployment provider mismatch".into()));
                        }
                    }
                }
                DUMMY => dummy::register(&mut registry),
                other => {
                    let message = format!("unknown component of a namespace worker: {other}");
                    return Err(RuntimeError::Fatal(message));
                }
            }
        }
        let frontend = self.dependencies.local_frontend.clone();
        let config = self.worker_config(&plan);
        let result = worker::run(frontend, config, Arc::new(registry), stop).await;
        drop(subscriptions);
        result.map_err(|error| runtime_error(&error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_starts_its_share_of_the_workflows() {
        let of = |rps, local, total| start_limit(rps, Allocation { total, local });
        assert_eq!(of(30.0, 1, 1), (30.0, 30));
        assert_eq!(of(30.0, 1, 4), (7.5, 8));
        assert_eq!(of(0.5, 1, 2), (0.25, 1));
        assert_eq!(of(0.0, 1, 1), (0.0, 1));
    }

    #[test]
    fn slots_stay_within_the_limits_of_a_semaphore() {
        assert_eq!(count(2000), 2000);
        assert_eq!(count(-1), 1);
        assert_eq!(count(i64::MAX), i32::MAX as usize);
    }

    #[test]
    fn only_some_errors_end_a_worker_for_good() {
        let of = |error: ServiceError| runtime_error(&error);
        let unavailable = ServiceError::unavailable("x");
        assert!(matches!(of(unavailable), RuntimeError::Start(_)));
        let invalid = ServiceError::invalid_argument("x");
        assert!(matches!(of(invalid), RuntimeError::Fatal(_)));
    }
}
