use super::{Fixture, first_task};
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::error::ServiceError;
use temporal_common::headers::{CallerInfo, scope};
use temporal_persistence::Stored;
use temporal_persistence::manager::metadata::{SYSTEM_LOCAL_NAMESPACE, SYSTEM_NAMESPACE_ID};
use temporal_persistence::manager::nexus_endpoint::{
    ListNexusEndpointsResponse, NexusEndpointEntry,
};
use temporal_persistence::types::{GetNamespaceRequest, ListNexusEndpointsRequest};
use temporal_proto::temporal::api::command::v1::command::Attributes as Command;
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceDetail, NamespaceInfo as StoredInfo, NamespaceReplicationConfig, NexusEndpoint,
    NexusEndpointSpec, NexusEndpointTarget,
    nexus_endpoint_target::{Variant, Worker},
};
use temporal_worker::delete_namespace::{
    MARK_NAMESPACE_DELETED,
    resolution::{NamespaceReader, get_namespace_info},
    validation::*,
};
use temporal_workflow::{Completion, Error, Registry, Run, value};

#[async_trait]
impl NamespaceReader for Fixture {
    async fn read(
        &self,
        req: &GetNamespaceRequest,
    ) -> Result<Option<NamespaceDetail>, ServiceError> {
        self.record(&["read", &scope::current_caller().name, &req.id, &req.name]);
        let mut info = StoredInfo {
            id: "abcde123".into(),
            name: "test".into(),
            ..Default::default()
        };
        let mut replication = NamespaceReplicationConfig {
            active_cluster_name: "west".into(),
            clusters: vec!["west".into(), "east".into()],
            ..Default::default()
        };
        match self.case {
            "system-name" => info.name = SYSTEM_LOCAL_NAMESPACE.into(),
            "system-id" => info.id = SYSTEM_NAMESPACE_ID.into(),
            "passive" | "resolver-allows" => replication.active_cluster_name = "east".into(),
            "removed" => {
                replication.active_cluster_name = "east".into();
                replication.clusters = vec!["east".into()];
            }
            "renamed" => info.name = "renamed".into(),
            "lookup-missing-name" => return Err(ServiceError::namespace_not_found(&req.name)),
            "lookup-missing-id" => return Err(ServiceError::namespace_not_found(&req.id)),
            "lookup-generic" => return Err(ServiceError::not_found("generic")),
            "lookup-unavailable" => return Err(ServiceError::unavailable("offline")),
            "lookup-nil-detail" => return Ok(None),
            "lookup-nil-info" => return Ok(Some(NamespaceDetail::default())),
            "lookup-empty-id" => info.id.clear(),
            _ => {}
        }
        Ok(Some(NamespaceDetail {
            info: Some(info),
            replication_config: (!self.case.ends_with("no-config")).then_some(replication),
            failover_version: if matches!(self.case, "local-no-config" | "resolver-allows") {
                0
            } else {
                1
            },
            ..Default::default()
        }))
    }
}

#[async_trait]
impl EndpointPages for Fixture {
    async fn list(
        &self,
        req: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, ServiceError> {
        assert_eq!(req.last_known_table_version, 0);
        assert_eq!(req.page_size, 1);
        let token = std::str::from_utf8(&req.next_page_token).unwrap();
        self.record(&["page", token]);
        let target = match (self.case, token) {
            ("nexus-first", _) | ("nexus-second", "second") => "abcde123",
            _ => "other",
        };
        let endpoint = NexusEndpoint {
            spec: Some(NexusEndpointSpec {
                name: "endpoint".into(),
                target: Some(NexusEndpointTarget {
                    variant: Some(Variant::Worker(Worker {
                        namespace_id: target.into(),
                        task_queue: "queue".into(),
                    })),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        Ok(ListNexusEndpointsResponse {
            entries: vec![NexusEndpointEntry {
                id: "fixture".into(),
                version: 1,
                endpoint: Stored::new(endpoint),
            }],
            next_page_token: if token.is_empty() {
                b"second".to_vec()
            } else {
                vec![]
            },
            ..Default::default()
        })
    }
}

fn validation_registry(fixture: Arc<Fixture>, id: &'static str, name: &'static str) -> Registry {
    let mut registry = Registry::new();
    registry.workflow("ValidatedSequence", move |ctx, _| async move {
        validate_and_mark(&ctx, id, name).await?;
        panic!("unexpected mutation sequence completion")
    });
    for (activity, label) in [
        (GET_INFO, "info"),
        (CHECK_PROTECTED, "protected"),
        (CHECK_NEXUS, "nexus"),
        (MARK_NAMESPACE_DELETED, "mark"),
    ] {
        let f = fixture.clone();
        registry.activity(activity, move |_, input| {
            let f = f.clone();
            async move {
                let args: Vec<String> = input
                    .unwrap()
                    .payloads
                    .iter()
                    .map(|p| value::from_json(Some(p)).unwrap())
                    .collect();
                let mut call = vec![label];
                call.extend(args.iter().map(String::as_str));
                f.record(&call);
                match activity {
                    GET_INFO => {
                        let lookup = get_namespace_info(&*f, "west", &args[0], &args[1]);
                        let mut info =
                            scope::with_caller(CallerInfo::new("inherited", "", ""), lookup)
                                .await
                                .map_err(|err| {
                                    let app = err.application_info().unwrap();
                                    let cause = err
                                        .failure()
                                        .cause
                                        .as_ref()
                                        .map(|c| c.message.as_str())
                                        .unwrap_or_default();
                                    f.record(&[
                                        "lookup-error",
                                        &app.r#type,
                                        &err.failure().message,
                                        &app.non_retryable.to_string(),
                                        cause,
                                    ]);
                                    if app.non_retryable {
                                        err
                                    } else {
                                        Error::application("stop", "LookupStop", true)
                                    }
                                })?;
                        f.record(&[
                            "resolved",
                            &info.namespace_id,
                            &info.namespace,
                            &serde_json::to_string(&info.clusters).unwrap(),
                            &info.current_cluster,
                            &info.active_cluster,
                            &info.can_delete_from_current_cluster.to_string(),
                        ]);
                        if f.case == "resolver-denies" {
                            info.can_delete_from_current_cluster = false;
                        }
                        return Ok(Some(value::single(value::json(&info))));
                    }
                    CHECK_PROTECTED => {
                        let protected = if f.case == "protected" {
                            vec!["test".into()]
                        } else {
                            vec![]
                        };
                        validate_protected(&args[0], &protected)?;
                    }
                    CHECK_NEXUS => {
                        validate_nexus(&*f, &args[0], &args[1], f.case == "bypass", || 1).await?
                    }
                    _ => return Err(Error::application("stop", "Boundary", true)),
                }
                Ok(None)
            }
        });
    }
    registry
}

#[tokio::test]
async fn parent_validation() {
    let cases: Vec<(&str, &str, &str, bool)> = serde_json::from_str(include_str!(
        "../../../../../evals/scripts/delete-namespace-validation.json"
    ))
    .unwrap();
    let mut output = String::new();
    for (case, id, name, allowed) in cases {
        let fixture = Arc::new(Fixture {
            case,
            trace: Default::default(),
        });
        let registry = validation_registry(fixture.clone(), id, name);
        let (mut task, _, _) = first_task();
        let mut run = Run::new(Arc::new(registry), Default::default());
        let Some(Completion::Task(request)) =
            run.process(&mut task, &super::Offline).await.unwrap()
        else {
            panic!("no completion")
        };
        let Some(Command::FailWorkflowExecutionCommandAttributes(end)) =
            request.commands.last().unwrap().attributes.as_ref()
        else {
            panic!("expected terminal rejection or mark sentinel")
        };
        let mut recorded = Vec::new();
        let mut versions = 0;
        for command in &request.commands {
            if let Some(Command::RecordMarkerCommandAttributes(marker)) = &command.attributes {
                match marker.marker_name.as_str() {
                    "Version" => versions += 1,
                    "LocalActivity" => {
                        let data: serde_json::Value =
                            value::from_json(value::first(marker.details.get("data"))).unwrap();
                        recorded.push(data["ActivityType"].as_str().unwrap().to_owned());
                    }
                    other => panic!("unexpected marker {other}"),
                }
            }
        }
        let count = match case {
            "empty" | "both" => 0,
            "system-name" | "system-id" | "passive" | "resolver-denies" | "global-no-config" => 1,
            _ if case.starts_with("lookup-") => 1,
            "protected" => 2,
            "nexus-first" | "nexus-second" => 3,
            _ if allowed => 4,
            _ => panic!("unknown rejection {case}"),
        };
        let order = [
            GET_INFO,
            CHECK_PROTECTED,
            CHECK_NEXUS,
            MARK_NAMESPACE_DELETED,
        ];
        assert_eq!(recorded, order[..count], "{case}");
        let checked_cluster =
            count > 0 && !case.starts_with("system-") && !case.starts_with("lookup-");
        assert_eq!(versions, i32::from(checked_cluster), "{case}");
        let mut failure = end.failure.as_ref().unwrap();
        while !matches!(
            &failure.failure_info,
            Some(FailureInfo::ApplicationFailureInfo(_))
        ) {
            failure = failure.cause.as_deref().unwrap();
        }
        let Some(FailureInfo::ApplicationFailureInfo(app)) = &failure.failure_info else {
            unreachable!()
        };
        assert!(app.non_retryable);
        assert_eq!(app.r#type == "Boundary", allowed, "{case}");
        fixture.record(&["error", &app.r#type, &failure.message]);
        let trace = fixture.trace.lock().unwrap();
        let reads = trace.iter().filter(|call| call[0] == "read").count();
        assert_eq!(reads, usize::from(count > 0), "{case}");
        if case.starts_with("lookup-") {
            assert_eq!(trace[2][0], "lookup-error");
            assert_eq!(trace.len(), 4, "{case}");
        }
        assert_eq!(
            trace.iter().filter(|call| call[0] == "mark").count(),
            usize::from(allowed),
            "{case}"
        );
        let row = serde_json::to_string(&*trace).unwrap();
        println!("{case}: {row}");
        output.push_str(&row);
        output.push('\n');
    }
    if let Ok(path) = std::env::var("VALIDATION_TRACE") {
        assert_eq!(output, std::fs::read_to_string(path).unwrap());
    }
}
