//! Disposable Actions driver. Scaling mode also routes the version to the private queue.
use std::{env, sync::Arc};
use temporal_proto::temporal::server::api::historyservice::v1::{
    ExecuteMultiOperationRequest, ExecuteMultiOperationResponse, StartWorkflowExecutionRequest,
    StartWorkflowExecutionResponse, UpdateWorkflowExecutionRequest,
    UpdateWorkflowExecutionResponse, history_service_client::HistoryServiceClient,
    history_service_server::HistoryService,
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_workflow::{Registry, worker};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Channel};

struct History(HistoryServiceClient<Channel>);

#[tonic::async_trait]
impl HistoryService for History {
    async fn execute_multi_operation(
        &self,
        mut request: Request<ExecuteMultiOperationRequest>,
    ) -> Result<Response<ExecuteMultiOperationResponse>, Status> {
        if env::var("PROVISION_RUST_CONTROLLER").as_deref() == Ok("1") {
            use temporal_proto::temporal::server::api::historyservice::v1::execute_multi_operation_request::operation::Operation;
            let Some(Operation::StartWorkflow(start)) = request
                .get_mut()
                .operations
                .first_mut()
                .and_then(|op| op.operation.as_mut())
            else {
                return Err(Status::invalid_argument("expected controller start"));
            };
            let start = start
                .start_request
                .as_mut()
                .filter(|s| {
                    s.workflow_id
                        == "temporal-sys-worker-controller-instance:eval-rust-created:created"
                        && s.workflow_type.as_ref().is_some_and(|ty| {
                            ty.name == "temporal-sys-worker-controller-instance-workflow"
                        })
                })
                .ok_or_else(|| Status::invalid_argument("unexpected controller"))?;
            start
                .task_queue
                .as_mut()
                .ok_or_else(|| Status::invalid_argument("missing controller queue"))?
                .name = if env::var("CONTROLLER_SWITCH").as_deref() == Ok("1") {
                "eval-controller-switch"
            } else {
                "eval-provision-parent"
            }
            .into();
        }
        self.0.clone().execute_multi_operation(request).await
    }
    async fn update_workflow_execution(
        &self,
        request: Request<UpdateWorkflowExecutionRequest>,
    ) -> Result<Response<UpdateWorkflowExecutionResponse>, Status> {
        self.0.clone().update_workflow_execution(request).await
    }
    async fn start_workflow_execution(
        &self,
        mut request: Request<StartWorkflowExecutionRequest>,
    ) -> Result<Response<StartWorkflowExecutionResponse>, Status> {
        if request
            .get_ref()
            .start_request
            .as_ref()
            .is_some_and(|r| r.workflow_id.ends_with(":rollback"))
        {
            return Err(Status::invalid_argument("fixture version start refused"));
        }
        if env::var("PROVISION_SCALING").as_deref() == Ok("1") {
            let queue = request
                .get_mut()
                .start_request
                .as_mut()
                .and_then(|r| r.task_queue.as_mut())
                .ok_or_else(|| Status::invalid_argument("missing version queue"))?;
            queue.name = "eval-provision-parent".into();
        }
        self.0.clone().start_workflow_execution(request).await
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    anyhow::ensure!(
        env::var("GITHUB_ACTIONS")? == "true"
            && env::var("DBNAME")? == "temporal_provision_eval"
            && env::var("SQL_HOST")? == "127.0.0.1"
    );
    let namespace = env::var("PROVISION_NAMESPACE")?;
    let mut registry = Registry::new();
    let switching = env::var("CONTROLLER_SWITCH").as_deref() == Ok("1");
    let controller = env::var("SWITCH_WORKER").ok();
    if controller.is_some() {
        anyhow::ensure!(switching && env::var("PROVISION_RUST_CONTROLLER")? == "1");
    }
    if env::var("PROVISION_RUST_CONTROLLER").as_deref() == Ok("1")
        && (!switching || controller.is_some())
    {
        anyhow::ensure!(env::var("PROVISION_SCALING")? == "1");
        let register = if env::var("CONTROLLER_TIMERS").as_deref() == Ok("1") {
            anyhow::ensure!(switching && env::var("CONTROLLER_INTERRUPT").as_deref() != Ok("1"));
            if env::var("CONTROLLER_RESIZE").as_deref() == Ok("1") {
                anyhow::ensure!(env::var("CONTROLLER_ACTIONS").as_deref() != Ok("1"));
                if env::var("RESIZE_BOUNDS").as_deref() == Ok("1") {
                    anyhow::ensure!(env::var("GITHUB_ACTIONS")? == "true");
                    register_bounds
                } else {
                    temporal_worker::deployment::workflow::register_test_controller_resize
                }
            } else if env::var("CONTROLLER_ACTIONS").as_deref() == Ok("1") {
                temporal_worker::deployment::workflow::register_test_controller_actions
            } else {
                temporal_worker::deployment::workflow::register_test_controller_timers
            }
        } else {
            temporal_worker::deployment::workflow::register_test_controller
        };
        register(&mut registry, namespace.clone(), env::var("PROVISION_ID")?)
            .map_err(anyhow::Error::msg)?;
    }
    if let Some(identity) = controller {
        if identity == "replay" {
            use prost::Message;
            use std::io::Read;
            use temporal_proto::temporal::api::{
                common::v1::WorkflowExecution, history::v1::History,
            };
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes)?;
            let history = History::decode(bytes.as_slice())?;
            let execution = WorkflowExecution {
                workflow_id: "temporal-sys-worker-controller-instance:eval-rust-created:created"
                    .into(),
                run_id: env::var("SWITCH_RUN")?,
            };
            temporal_workflow::replay(Arc::new(registry), &namespace, execution, history)
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            return Ok(());
        }
        anyhow::ensure!(identity.starts_with("rust-switch-"));
        if env::var("CONTROLLER_RESIZE").as_deref() == Ok("1") {
            let scope = namespace.clone();
            let lost = env::var("RESIZE_INTERRUPT").as_deref() == Ok("1")
                && identity != "rust-switch-recovery";
            registry.activity("UpdateWorkerSetSize", move |ctx, input| {
                let allowed = ctx.info.namespace == scope
                    && ctx.info.task_queue == "eval-controller-switch"
                    && ctx.info.workflow_type == "temporal-sys-worker-controller-instance-workflow"
                    && ctx.info.workflow_execution.workflow_id
                        == "temporal-sys-worker-controller-instance:eval-rust-created:created"
                    && (ctx.info.attempt == 1 || lost && ctx.info.attempt == 2);
                async move {
                    use std::io::Write;
                    use temporal_workflow::{Error, value};
                    let invalid =
                        || Error::application("invalid simulated resize", "ProviderFixture", true);
                    let req: serde_json::Value =
                        value::from_json(value::first(input.as_ref())).map_err(|_| invalid())?;
                    let size = req["updated_size"]
                        .as_u64()
                        .filter(|v| (1..=4).contains(v))
                        .ok_or_else(invalid)?;
                    if !allowed
                        || req["compute_config"]
                            != serde_json::json!({"provider_type":"test-worker-set"})
                    {
                        return Err(invalid());
                    }
                    let root =
                        std::path::PathBuf::from(env::var_os("RESULTS").ok_or_else(invalid)?);
                    let run = uuid::Uuid::parse_str(&ctx.info.workflow_execution.run_id)
                        .map_err(|_| invalid())?;
                    let observed =
                        std::fs::read_to_string(root.join("capacity")).map_err(|_| invalid())?;
                    if ctx.info.attempt == 2 {
                        let receipt = std::fs::read_to_string(root.join(format!("{run}.resize")))
                            .map_err(|_| invalid())?;
                        let pending =
                            std::fs::read_to_string(root.join(format!("{run}.resize.pending")))
                                .map_err(|_| invalid())?;
                        if pending != ctx.info.activity_id
                            || !receipt.ends_with(&format!("->{size}"))
                        {
                            return Err(invalid());
                        }
                        if observed != size.to_string() {
                            let mut stale =
                                std::fs::File::create_new(root.join(format!("{run}.resize.stale")))
                                    .map_err(|_| invalid())?;
                            stale.write_all(pending.as_bytes()).map_err(|_| invalid())?;
                            return Err(Error::application(
                                "observed capacity changed",
                                "StaleResize",
                                true,
                            ));
                        }
                        let mut ack = std::fs::File::create_new(
                            root.join(format!("{run}.resize.reconciled")),
                        )
                        .map_err(|_| invalid())?;
                        ack.write_all(pending.as_bytes()).map_err(|_| invalid())?;
                        return Ok(None);
                    }
                    let mut effect = std::fs::File::create_new(root.join(format!("{run}.resize")))
                        .map_err(|_| invalid())?;
                    write!(effect, "{observed}->{size}").map_err(|_| invalid())?;
                    std::fs::write(root.join("capacity"), size.to_string())
                        .map_err(|_| invalid())?;
                    if lost {
                        effect.sync_all().map_err(|_| invalid())?;
                        std::fs::write(
                            root.join(format!("{run}.resize.pending")),
                            ctx.info.activity_id.as_bytes(),
                        )
                        .map_err(|_| invalid())?;
                        std::future::pending::<()>().await;
                    }
                    Ok(None)
                }
            });
        }
        if env::var("CONTROLLER_ACTIONS").as_deref() == Ok("1") {
            anyhow::ensure!(env::var("CONTROLLER_TIMERS")? == "1");
            let scope = namespace.clone();
            registry.activity("InvokeWorker", move |ctx, input| {
                let allowed = ctx.info.namespace == scope
                    && ctx.info.task_queue == "eval-controller-switch"
                    && ctx.info.workflow_type == "temporal-sys-worker-controller-instance-workflow"
                    && ctx.info.workflow_execution.workflow_id
                        == "temporal-sys-worker-controller-instance:eval-rust-created:created"
                    && ctx.info.attempt == 1;
                async move {
                    use base64::{Engine, engine::general_purpose::STANDARD};
                    use std::io::Write;
                    use temporal_workflow::{Error, value};
                    let invalid = || {
                        Error::application("invalid simulated invocation", "ProviderFixture", true)
                    };
                    let req: serde_json::Value =
                        value::from_json(value::first(input.as_ref())).map_err(|_| invalid())?;
                    let compute = &req["compute_config"];
                    if !allowed
                        || compute["provider_type"] != "test-invoke"
                        || !compute["nexus_endpoint"].is_null()
                    {
                        return Err(invalid());
                    }
                    let bytes = STANDARD
                        .decode(compute["config"]["data"].as_str().ok_or_else(invalid)?)
                        .map_err(|_| invalid())?;
                    let payload: serde_json::Value =
                        serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                    let file = match payload["note"].as_str() {
                        Some("eval-local") => "eval-local.invoke",
                        Some("scaling-add") => "scaling-add.invoke",
                        _ => return Err(invalid()),
                    };
                    let path =
                        std::path::PathBuf::from(env::var_os("RESULTS").ok_or_else(invalid)?)
                            .join(file);
                    let mut effect = std::fs::File::create_new(path).map_err(|_| invalid())?;
                    effect
                        .write_all(ctx.info.workflow_execution.run_id.as_bytes())
                        .map_err(|_| invalid())?;
                    Ok(None)
                }
            });
        }
        if env::var("CONTROLLER_INTERRUPT").as_deref() == Ok("1") {
            let mut inner = Registry::new();
            temporal_worker::deployment::workflow::register_test_controller(
                &mut inner,
                namespace.clone(),
                env::var("PROVISION_ID")?,
            )
            .map_err(anyhow::Error::msg)?;
            let inner = Arc::new(inner);
            let sender = identity.clone();
            registry.activity("InvokeWorkersToRegisterTaskQueues", move |ctx, input| {
                let inner = inner.clone();
                let sender = sender.clone();
                async move {
                    use base64::{Engine, engine::general_purpose::STANDARD};
                    use temporal_workflow::{Error, value};
                    let invalid = |s: &str| Error::application(s, "ProviderFixture", true);
                    let run = ctx.info.workflow_execution.run_id.clone();
                    let groups: serde_json::Value = value::from_json(value::first(input.as_ref()))
                        .map_err(|_| invalid("invalid groups"))?;
                    let receipt = inner
                        .dispatch_for_test(ctx, input)
                        .await
                        .map_err(|_| invalid("missing registration"))??;
                    if let Some(group) = groups.get("secondary") {
                        let data = group["compute"]["config"]["data"]
                            .as_str()
                            .ok_or_else(|| invalid("missing provider details"))?;
                        let raw = STANDARD
                            .decode(data)
                            .map_err(|_| invalid("invalid provider details"))?;
                        let note: serde_json::Value = serde_json::from_slice(&raw)
                            .map_err(|_| invalid("invalid provider payload"))?;
                        let message =
                            serde_json::json!({"identity":sender,"run":run,"note":note["note"]});
                        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                            use std::io::{Read, Write};
                            let path = std::path::PathBuf::from(env::var_os("RESULTS").unwrap())
                                .join("provider.sock");
                            let mut conn = std::os::unix::net::UnixStream::connect(path)?;
                            conn.set_read_timeout(Some(std::time::Duration::from_secs(25)))?;
                            writeln!(conn, "{message}")?;
                            let mut ack = [0];
                            conn.read_exact(&mut ack)?;
                            if ack != [1] {
                                return Err(std::io::Error::other("bad receipt"));
                            }
                            Ok(())
                        })
                        .await
                        .map_err(|_| invalid("provider task failed"))?
                        .map_err(|_| invalid("provider receipt failed"))?;
                    }
                    Ok(receipt)
                }
            });
        }
        let conn = Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default())
            .map_err(anyhow::Error::msg)?;
        let config = worker::WorkerConfig::new(&namespace, "eval-controller-switch", &identity);
        worker::run(
            worker::Frontend::new(conn),
            config,
            Arc::new(registry),
            CancellationToken::new(),
        )
        .await?;
        return Ok(());
    }
    let history = History(HistoryServiceClient::connect("http://127.0.0.1:7234").await?);
    if env::var("PROVISION_SCALING").as_deref() == Ok("1") {
        let options = temporalio_client::ConnectionOptions::new(temporalio_client::Url::parse(
            "http://127.0.0.1:7233",
        )?)
        .identity("rust-provision".to_string())
        .build();
        let client = temporalio_client::Client::new(
            temporalio_client::Connection::connect(options).await?,
            temporalio_client::ClientOptions::new(namespace.clone()).build(),
        )?;
        temporal_worker::deployment::workflow::register_test_scaling(
            &mut registry,
            Arc::new(history),
            namespace.clone(),
            env::var("PROVISION_ID")?,
            client,
        )
        .map_err(anyhow::Error::msg)?;
    } else {
        temporal_worker::deployment::workflow::register_test_provisioning(
            &mut registry,
            Arc::new(history),
            namespace.clone(),
            env::var("PROVISION_ID")?,
        )
        .map_err(anyhow::Error::msg)?;
    }
    let conn = Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default())
        .map_err(anyhow::Error::msg)?;
    let config = worker::WorkerConfig::new(&namespace, "eval-provision-parent", "rust-provision");
    worker::run(
        worker::Frontend::new(conn),
        config,
        Arc::new(registry),
        CancellationToken::new(),
    )
    .await?;
    Ok(())
}

fn register_bounds(registry: &mut Registry, namespace: String, id: String) -> Result<(), String> {
    temporal_worker::deployment::workflow::register_test_controller_bounds(
        registry,
        namespace,
        id,
        record_bounds,
    )
}
fn record_bounds(run: &str, count: i64) -> Result<(), temporal_workflow::Error> {
    use std::io::Write;
    let invalid = || {
        temporal_workflow::Error::application(
            "invalid registration resize",
            "ProviderFixture",
            true,
        )
    };
    let root = std::path::PathBuf::from(env::var_os("RESULTS").ok_or_else(invalid)?);
    let run = uuid::Uuid::parse_str(run).map_err(|_| invalid())?;
    let observed = std::fs::read_to_string(root.join("capacity")).map_err(|_| invalid())?;
    let mut receipt =
        std::fs::File::create_new(root.join(format!("{run}.bound"))).map_err(|_| invalid())?;
    write!(receipt, "{observed}->{count}").map_err(|_| invalid())?;
    std::fs::write(root.join("capacity"), count.to_string()).map_err(|_| invalid())
}
