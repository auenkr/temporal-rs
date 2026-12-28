use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_workflow::{ActivityOptions, Duration, Registry, value};

pub(super) fn register(registry: &mut Registry) {
    registry.workflow("probe-controller", |ctx, _| async move {
        ctx.set_query_handler("describe-wci", |_| {
            let group = serde_json::json!({
                "task_types": [1, 2], "region_ids": ["fixture"],
                "compute": {
                    "provider_type": "fixture-provider",
                    "config": {"metadata": {"tag": "AQID"}, "data": "/wCA"}
                },
                "scaling": {
                    "scaling_algorithm": "fixture-scaler",
                    "config": {"metadata": {"tag": "/wCA"}, "data": "AQID"}
                }
            });
            let spec = serde_json::json!({"scaling_group_specs": {"primary": group}});
            Ok(value::single(value::json(
                &serde_json::json!({"spec": spec}),
            )))
        });
        ctx.sleep(Duration::from_secs(180)).await?;
        Ok(None)
    });
    registry.workflow("probe-controller-error", |ctx, _| async move {
        ctx.set_query_handler("describe-wci", |_| Err("controller probe failure".into()));
        ctx.sleep(Duration::from_secs(180)).await?;
        Ok(None)
    });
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
                retry_policy: Some(RetryPolicy {
                    maximum_attempts: 1,
                    ..Default::default()
                }),
                ..Default::default()
            };
            Ok(ctx
                .execute_activity(options, activity, input.unwrap_or_default().payloads)
                .get()
                .await?)
        });
    }
}
