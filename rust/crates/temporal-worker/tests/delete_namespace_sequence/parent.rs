use super::{Command, Offline};
use prost::Message;
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use temporal_proto::temporal::api::{
    history::v1::History, workflowservice::v1::PollWorkflowTaskQueueResponse,
};
use temporal_worker::delete_namespace::{
    GENERATE_DELETED_NAMESPACE_NAME, MARK_NAMESPACE_DELETED, RENAME_NAMESPACE,
    parent::{DeleteNamespaceParams, delete_namespace},
    validation::{CHECK_NEXUS, CHECK_PROTECTED, GET_INFO, NamespaceInfo},
};
use temporal_workflow::{
    Completion, Error, Registry, Run, WorkerOptions, WorkflowTask, replay, value,
};

const CASES: [&str; 4] = ["defaults", "pages", "cap", "rename-error"];
const NAME: &str = "temporal-sys-delete-namespace-workflow";
const DELETED: &str = "resolved-deleted-abcde";

fn directory() -> PathBuf {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    PathBuf::from(std::env::var_os("PARENT_DIR").unwrap())
}

fn task(case: &str) -> PollWorkflowTaskQueueResponse {
    let bytes = fs::read(directory().join(format!("{case}.task"))).unwrap();
    PollWorkflowTaskQueueResponse::decode(bytes.as_slice()).unwrap()
}

fn parent(observed: Arc<Mutex<Vec<&'static str>>>) -> Registry {
    let mut registry = Registry::new();
    registry.workflow(NAME, move |ctx, input| {
        let observed = observed.clone();
        async move {
            let params: DeleteNamespaceParams =
                value::from_json(value::first(input.as_ref())).unwrap();
            match delete_namespace(&ctx, params).await {
                Ok(result) => {
                    assert_eq!(result.deleted_namespace_id, "abcde123");
                    assert_eq!(result.deleted_namespace, DELETED);
                    observed.lock().unwrap().push("started");
                    Ok(Some(value::single(value::json(&result))))
                }
                Err(err) => {
                    let outcome = if err.failure().message == "rename denied" {
                        "rename"
                    } else {
                        assert!(err.failure().cause.is_some(), "{err:?}");
                        "rejected"
                    };
                    observed.lock().unwrap().push(outcome);
                    Err(err.into())
                }
            }
        }
    });
    registry
}

#[tokio::test]
#[ignore = "requires pinned Go mock workflow tasks"]
async fn capture() {
    for case in CASES {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut registry = parent(observed.clone());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let order = [
            GET_INFO,
            CHECK_PROTECTED,
            CHECK_NEXUS,
            MARK_NAMESPACE_DELETED,
            GENERATE_DELETED_NAMESPACE_NAME,
            RENAME_NAMESPACE,
        ];
        for activity in order {
            let calls = calls.clone();
            registry.activity(activity, move |ctx, input| {
                let calls = calls.clone();
                async move {
                    assert!(ctx.info.is_local);
                    calls.lock().unwrap().push(activity);
                    let args: Vec<String> = input
                        .unwrap()
                        .payloads
                        .iter()
                        .map(|arg| value::from_json(Some(arg)).unwrap())
                        .collect();
                    match activity {
                        GET_INFO => {
                            let selector = if case == "pages" {
                                ["abcde123", ""]
                            } else {
                                ["", "original"]
                            };
                            assert_eq!(args, selector);
                            let info = NamespaceInfo {
                                namespace_id: "abcde123".into(),
                                namespace: "resolved".into(),
                                active_cluster: "west".into(),
                                current_cluster: "west".into(),
                                clusters: Some(vec!["west".into()]),
                                can_delete_from_current_cluster: true,
                            };
                            return Ok(Some(value::single(value::json(&info))));
                        }
                        CHECK_NEXUS => assert_eq!(args, ["abcde123", "resolved"]),
                        GENERATE_DELETED_NAMESPACE_NAME => {
                            assert_eq!(args, ["abcde123", "resolved"]);
                            return Ok(Some(value::single(value::json(DELETED))));
                        }
                        RENAME_NAMESPACE => {
                            assert_eq!(args, ["abcde123", "resolved", DELETED]);
                            if case == "rename-error" {
                                return Err(Error::application("rename denied", "Fixture", true));
                            }
                        }
                        _ => assert_eq!(args, ["resolved"]),
                    }
                    Ok(None)
                }
            });
        }
        let mut options = WorkerOptions::default();
        options.namespace = "fixture".into();
        options.supports_sdk_metadata = true;
        let mut run = Run::new(Arc::new(registry), Arc::new(options));
        let mut poll = WorkflowTask {
            response: task(case),
            pages: Box::new(Offline),
        };
        let Some(Completion::Task(reply)) = run.process(&mut poll, &Offline).await.unwrap() else {
            panic!("missing completion");
        };
        assert_eq!(*calls.lock().unwrap(), order);
        let last = reply.commands.last().unwrap().attributes.as_ref().unwrap();
        if case == "rename-error" {
            assert!(matches!(
                last,
                Command::FailWorkflowExecutionCommandAttributes(_)
            ));
            assert_eq!(*observed.lock().unwrap(), ["rename"]);
        } else {
            assert!(matches!(
                last,
                Command::StartChildWorkflowExecutionCommandAttributes(_)
            ));
            assert!(observed.lock().unwrap().is_empty());
        }
        fs::write(
            directory().join(format!("{case}.rust")),
            reply.encode_to_vec(),
        )
        .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires both command captures and synthetic histories"]
async fn replay_both() {
    for case in CASES {
        for owner in ["go", "rust"] {
            for outcome in ["started", "rejected", "rename"] {
                if (case == "rename-error") != (outcome == "rename") {
                    continue;
                }
                let name = format!("{case}.{owner}.{outcome}");
                let bytes = fs::read(directory().join(format!("{name}.pb"))).unwrap();
                let history = History::decode(bytes.as_slice()).unwrap();
                let observed = Arc::new(Mutex::new(Vec::new()));
                let registry = Arc::new(parent(observed.clone()));
                let execution = task(case).workflow_execution.unwrap();
                replay(registry, "fixture", execution, history)
                    .await
                    .unwrap();
                assert_eq!(*observed.lock().unwrap(), [outcome]);
                println!("verified Rust replay {name}");
            }
        }
    }
}
