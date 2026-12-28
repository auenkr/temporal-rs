use temporal_workflow::{ActivityOptions, Duration, Registry};

pub(super) fn register(registry: &mut Registry) {
    registry.workflow("probe-version-state", |ctx, input| async move {
        ctx.set_query_handler("describe-version", move |_| {
            input.clone().ok_or_else(|| "no version state".to_owned())
        });
        ctx.sleep(Duration::from_secs(180)).await?;
        Ok(None)
    });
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
