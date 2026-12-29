//! Dedicated processor registration. Construction never starts polling.
use super::{
    Arc, Collection, Handler, Registry, RuntimeError, SERVER_VERSION, WorkerConfig, client_name,
    keys, parent_close,
};
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;

pub fn registry(
    history: Arc<dyn HistoryService>,
    metrics: Handler,
    forwarding: parent_close::Forwarding,
) -> Registry {
    let mut registry = Registry::new();
    parent_close::register_workflow(&mut registry);
    parent_close::register_activity_with_forwarding(&mut registry, history, metrics, forwarding);
    registry
}

pub fn options(namespace: &str, identity: &str, config: &Arc<Collection>) -> WorkerConfig {
    let mut options = WorkerConfig::new(namespace, parent_close::TASK_QUEUE, identity);
    options.client_name = client_name::SERVER;
    options.client_version = SERVER_VERSION;
    let positive = |v: i64| v.max(1) as usize;
    options.workflow_pollers = positive(
        keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS
            .get(config)
            .get(),
    );
    options.activity_pollers = positive(
        keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS
            .get(config)
            .get(),
    );
    options.concurrent_workflow_tasks = positive(
        keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE
            .get(config)
            .get(),
    );
    options.concurrent_activities = positive(
        keys::WORKER_PARENT_CLOSE_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE
            .get(config)
            .get(),
    );
    options
}

/// Check the complete group before starting any poller or scanner RPC.
pub fn validate(queues: &[(&str, Registry)], enabled: bool) -> Result<(), RuntimeError> {
    let mut found = false;
    let reserved = |name: &str| matches!(name, parent_close::WORKFLOW | parent_close::ACTIVITY);
    for &(queue, ref registry) in queues {
        if queue == parent_close::TASK_QUEUE {
            if found || !enabled {
                return Err(RuntimeError::Fatal("unexpected parent-close queue".into()));
            }
            found = true;
            if !registry.workflow_names().eq([parent_close::WORKFLOW])
                || !registry.activity_names().eq([parent_close::ACTIVITY])
            {
                return Err(RuntimeError::Fatal(
                    "invalid parent-close workflow or activity registration".into(),
                ));
            }
        } else if registry.workflow_names().any(reserved) || registry.activity_names().any(reserved)
        {
            return Err(RuntimeError::Fatal(format!(
                "parent-close handler registered on {queue}"
            )));
        }
    }
    if enabled && !found {
        return Err(RuntimeError::Fatal("missing parent-close queue".into()));
    }
    Ok(())
}
