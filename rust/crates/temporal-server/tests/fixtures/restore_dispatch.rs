// Injected only into the disposable Actions binary.
use std::sync::Arc;
use temporal_worker::restore_namespace::{Job, RestoreActivities, Stats};
use temporal_workflow::{ActivityContext, Error};

struct Mock;

// The same disposable binary serves two separate, single-namespace probes.
// Production still checks both providers' namespace and queue constraints.
pub(super) fn provider() -> Result<Option<Arc<dyn RestoreActivities>>, String> {
    let global = std::env::var_os(super::GLOBAL_NAMESPACE);
    let batch = std::env::var_os(super::BATCH_NAMESPACE);
    match (global.as_deref(), batch.as_deref()) {
        (Some(name), None) if !name.is_empty() => Ok(Some(Arc::new(Mock))),
        (None, Some(name)) if !name.is_empty() => Ok(None),
        _ => Err("dispatch fixture requires exactly one namespace".into()),
    }
}

fn validate(job: &Job) -> Result<(), Error> {
    if job.namespace_id != "mock-only" || job.restore_version != 9007199254740993 {
        return Err(Error::application(
            "unexpected input",
            "InvalidArgument",
            true,
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl RestoreActivities for Mock {
    async fn refresh(&self, _: ActivityContext, job: Job) -> Result<Stats, Error> {
        validate(&job)?;
        if job.restore_id == "early" {
            return Err(Error::application(
                "early stop",
                "NamespaceRestoreStopped",
                true,
            ));
        }
        Ok(Stats {
            total_estimate: 12,
            processed_count: 11,
            skipped_count: 2,
            refresh_start_time: "2026-01-01T00:00:00Z".into(),
        })
    }

    async fn complete(&self, _: ActivityContext, job: Job) -> Result<(), Error> {
        validate(&job)?;
        match job.restore_id.as_str() {
            "late" => Err(Error::application(
                "late stop",
                "NamespaceRestoreStopped",
                true,
            )),
            "success" => Ok(()),
            _ => Err(Error::application(
                "unexpected completion",
                "InvalidArgument",
                true,
            )),
        }
    }
}
