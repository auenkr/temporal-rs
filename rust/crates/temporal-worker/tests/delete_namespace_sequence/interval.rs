use super::{Command, Completion, Offline, Registry, Run, first_task, value};
use std::sync::Arc;
use temporal_common::go::Duration as GoDuration;
use temporal_dynamicconfig::{Collection, MemoryClient, keys};
use temporal_worker::global::register_cache_refresh_interval;
use temporal_workflow::{Duration, LocalActivityOptions};

const NAME: &str = "GetNamespaceCacheRefreshInterval";

#[tokio::test]
async fn registered_interval() {
    let client = MemoryClient::new();
    let mut registry = Registry::new();
    register_cache_refresh_interval(&mut registry, &Collection::new(client.clone()));
    registry.workflow("ValidatedSequence", |ctx, _| async move {
        let options = LocalActivityOptions {
            start_to_close: Duration::from_secs(30),
            ..Default::default()
        };
        Ok(ctx.execute_local_activity(options, NAME, []).get().await?)
    });
    let registry = Arc::new(registry);
    let mut rows = Vec::new();
    for nanos in [
        None,
        Some(1),
        Some(0),
        Some(-17),
        Some(3_123_456_789),
        Some(i64::MAX),
        Some(i64::MIN),
        None,
    ] {
        let _guard = nanos.map(|n| {
            client.override_setting(
                &keys::NAMESPACE_CACHE_REFRESH_INTERVAL,
                GoDuration::from_nanos(n),
            )
        });
        let (mut task, _, _) = first_task();
        let mut run = Run::new(registry.clone(), Default::default());
        let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("missing completion")
        };
        assert_eq!(request.commands.len(), 2);
        let Some(Command::RecordMarkerCommandAttributes(marker)) = &request.commands[0].attributes
        else {
            panic!("missing marker")
        };
        assert_eq!(marker.marker_name, "LocalActivity");
        assert!(marker.failure.is_none());
        let data: serde_json::Value =
            value::from_json(value::first(marker.details.get("data"))).unwrap();
        assert_eq!(data["ActivityType"], NAME);
        let Some(Command::CompleteWorkflowExecutionCommandAttributes(end)) =
            &request.commands[1].attributes
        else {
            panic!("missing workflow result")
        };
        let result = &marker.details["result"];
        assert_eq!(end.result.as_ref(), Some(result));
        assert_eq!(result.payloads.len(), 1);
        let payload = &result.payloads[0];
        assert_eq!(&payload.metadata["encoding"][..], b"json/plain");
        let raw = std::str::from_utf8(&payload.data).unwrap();
        assert_eq!(raw, nanos.unwrap_or(2_000_000_000).to_string());
        rows.push([NAME.to_string(), raw.to_string()]);
    }
    if let Some(dir) = std::env::var_os("INTERVAL_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}
