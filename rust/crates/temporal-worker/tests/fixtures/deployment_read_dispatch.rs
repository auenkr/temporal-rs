use temporal_workflow::{ActivityOptions, Duration, Registry};

pub(super) fn register(registry: &mut Registry) {
    for activity in [
        "DescribeVersionFromWorkerDeployment",
        "IsVersionMissingTaskQueues",
    ] {
        registry.workflow(&format!("probe-{activity}"), move |ctx, input| async move {
            let options = ActivityOptions {
                start_to_close: Duration::from_secs(10),
                schedule_to_close: Duration::from_secs(20),
                disable_eager_execution: true,
                ..Default::default()
            };
            Ok(ctx
                .execute_activity(options, activity, input.unwrap_or_default().payloads)
                .get()
                .await?)
        });
    }
}
