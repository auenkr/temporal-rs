//! Isolated deployment controller queue, managed independently of parent activities.
use super::*;
use crate::deployment::workflow::cleanup;

pub struct CleanupController {
    namespace: String,
    frontend: Frontend,
    config: Arc<Collection>,
}

impl CleanupController {
    pub fn new(
        namespace: String,
        frontend: Frontend,
        config: Arc<Collection>,
    ) -> Result<Self, String> {
        if !namespace
            .strip_prefix("evals-deployment-")
            .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
        {
            return Err("expected an isolated controller namespace".into());
        }
        Ok(Self {
            namespace,
            frontend,
            config,
        })
    }
}

#[async_trait]
impl NamespaceRuntime for CleanupController {
    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        if namespace.name() == self.namespace {
            vec![cleanup::QUEUE]
        } else {
            Vec::new()
        }
    }

    async fn run(
        &self,
        namespace: Arc<Namespace>,
        components: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        if namespace.name() != self.namespace
            || plan.namespace != self.namespace
            || components != [cleanup::QUEUE]
            || plan.task_queue != temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE
        {
            return Err(RuntimeError::Fatal(
                "unexpected controller worker scope".into(),
            ));
        }
        let identity = format!("{}-controller", plan.options.identity);
        let config = WorkerConfig::new(&self.namespace, cleanup::QUEUE, &identity);
        let mut registry = Registry::new();
        cleanup::register(
            &mut registry,
            self.namespace.clone(),
            namespace.id().to_owned(),
        );
        use keys::worker_controller as settings;
        let version = settings::WORKER_CONTROLLER_VALIDATE_WORKFLOW_VERSION.get(&self.config);
        let enabled = settings::WORKER_CONTROLLER_ENABLED.get(&self.config);
        let providers = settings::WORKER_CONTROLLER_ENABLED_COMPUTE_PROVIDERS.get(&self.config);
        let require_role =
            settings::WORKER_CONTROLLER_AWS_REQUIRE_ROLE_AND_EXTERNAL_ID.get(&self.config);
        let scope = namespace.clone();
        let target = namespace.clone();
        crate::deployment::workflow::validation::register(
            &mut registry,
            self.namespace.clone(),
            move || version.value(scope.name()),
            move || enabled.value(target.name()),
            move || providers.value(namespace.name()),
            move || require_role.get(),
        );
        // The invocation owns its registry, sticky cache and polling client.
        worker::run(self.frontend.clone(), config, Arc::new(registry), stop)
            .await
            .map_err(|error| runtime_error(&error))
    }
}
