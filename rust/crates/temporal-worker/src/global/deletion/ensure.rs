//! Pinned Go reclaimresources.Activities on the dedicated activity queue.
use super::{ReclaimVisibility, invalid_scope};
use temporal_common::{
    headers::{CallerInfo, caller_type, scope},
    primitives::DELETE_NAMESPACE_ACTIVITY_TASK_QUEUE as QUEUE,
};
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::{ActivityContext, Error, Registry, value};

const ENSURE: &str = "EnsureNoExecutionsAdvVisibilityActivity";

impl ReclaimVisibility {
    /// Only the count check is available. Do not poll the mixed queue with this registry.
    pub fn ensure_registry(&self) -> (&'static str, Registry) {
        let mut registry = Registry::new();
        let reader = self.clone();
        registry.activity(ENSURE, move |ctx, input| {
            let reader = reader.clone();
            async move { reader.ensure(ctx, input).await }
        });
        (QUEUE, registry)
    }

    async fn ensure(
        &self,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let info = &ctx.info;
        if info.is_local
            || info.namespace != self.namespace
            || info.task_queue != QUEUE
            || info.activity_type != ENSURE
        {
            return Err(invalid_scope());
        }
        let [id, name, remaining] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice())
        else {
            return Err(invalid_scope());
        };
        let id: String = value::from_json(Some(id)).map_err(|_| invalid_scope())?;
        let name: String = value::from_json(Some(name)).map_err(|_| invalid_scope())?;
        let remaining: i64 = value::from_json(Some(remaining)).map_err(|_| invalid_scope())?;
        if id != self.id || name != self.namespace {
            return Err(invalid_scope());
        }
        let query = temporal_searchattribute::sadefs::query_with_any_namespace_division("");
        let count = scope::with_caller(
            CallerInfo::background(&name, caller_type::PREEMPTABLE),
            self.counter.count_workflows(&id, &name, &query),
        )
        .await
        .map_err(|err| crate::service_error(&err))?;
        let details = || value::single(value::json(&count));
        if count > remaining {
            if info.attempt > 7
                && let Some(previous) = value::first(info.heartbeat_details.as_ref())
            {
                let previous: i64 = value::from_json(Some(previous))
                    .map_err(|err| Error::application(err.to_string(), "", false))?;
                if count == previous {
                    return Err(Error::application(
                        format!("no progress was made: {count} executions are still exist"),
                        "NoProgress",
                        true,
                    )
                    .with_details(details()));
                }
            }
            // The next attempt compares its count with this heartbeat.
            ctx.heartbeat_with_details_and_wait(Some(details())).await;
            return Err(Error::application(
                format!("{count} executions are still exist"),
                "ExecutionsStillExist",
                false,
            )
            .with_details(details()));
        }
        if remaining > 0 {
            return Err(Error::application(
                format!("{remaining} not deleted executions are still exist"),
                "NotDeletedExecutionsStillExist",
                true,
            )
            .with_details(value::single(value::json(&remaining))));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
