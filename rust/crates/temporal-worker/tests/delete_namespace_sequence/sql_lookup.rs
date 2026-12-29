use super::{Command, Offline, first_task};
use serde_json::{Value, json};
use std::sync::Arc;
use temporal_config::Sql;
use temporal_persistence::manager::{Calls, MetadataManager};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::store::DataStoreFactory;
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_worker::delete_namespace::validation::GET_INFO;
use temporal_worker::global::register_namespace_lookup;
use temporal_workflow::{Completion, Duration, LocalActivityOptions, Registry, Run, value};

#[tokio::test]
#[ignore = "disposable Actions PostgreSQL with pinned Go lookup trace"]
async fn postgres_lookup() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let sql = Sql {
        plugin_name: "postgres12".into(),
        database_name: "worker_lookup".into(),
        connect_addr: "127.0.0.1:5432".into(),
        connect_protocol: "tcp".into(),
        user: "temporal".into(),
        password: "temporal".into(),
        max_conns: 3,
        max_idle_conns: 1,
        ..Default::default()
    };
    let path = std::env::var("LOOKUP_TRACE").unwrap();
    let cases: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
        let cluster = case["cluster"].as_str().unwrap();
        let factory = SqlFactory::new(&sql, cluster).await.unwrap();
        let store = factory.new_metadata_store().unwrap();
        let manager = MetadataManager::new(store, Calls::default(), cluster.into());
        let mut registry = Registry::new();
        register_namespace_lookup(&mut registry, manager, cluster.into());
        let args = [value::json(&case["id"]), value::json(&case["name"])];
        registry.workflow("ValidatedSequence", move |ctx, _| {
            let args = args.clone();
            async move {
                let options = LocalActivityOptions {
                    start_to_close: Duration::from_secs(10),
                    ..Default::default()
                };
                let result = ctx.execute_local_activity(options, GET_INFO, args);
                Ok(result.get().await?)
            }
        });
        let (mut task, _, _) = first_task();
        let mut run = Run::new(Arc::new(registry), Default::default());
        let Some(Completion::Task(response)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("lookup did not finish");
        };
        assert_eq!(response.commands.len(), 2);
        let Some(Command::RecordMarkerCommandAttributes(marker)) =
            response.commands[0].attributes.as_ref()
        else {
            panic!("missing local marker");
        };
        assert_eq!(marker.marker_name, "LocalActivity");
        let data: Value = value::from_json(value::first(marker.details.get("data"))).unwrap();
        assert_eq!(data["ActivityType"], GET_INFO);
        let end = response.commands[1].attributes.as_ref().unwrap();
        let actual = if let Some(error) = &marker.failure {
            assert!(matches!(
                end,
                Command::FailWorkflowExecutionCommandAttributes(_)
            ));
            let Some(FailureInfo::ApplicationFailureInfo(app)) = &error.failure_info else {
                panic!("missing application failure");
            };
            json!({
                "type": app.r#type,
                "message": error.message,
                "permanent": app.non_retryable,
                "cause": error.cause.as_ref().unwrap().message,
            })
        } else {
            assert!(matches!(
                end,
                Command::CompleteWorkflowExecutionCommandAttributes(_)
            ));
            let result = &marker.details["result"];
            assert_eq!(result.payloads.len(), 1);
            value::from_json(result.payloads.first()).unwrap()
        };
        assert_eq!(actual, case["expected"], "{case}");
        println!("verified {case}");
    }
}
