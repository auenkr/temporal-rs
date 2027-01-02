//! Child processes have no shared worker state. Only the SQL fixture survives.
use super::*;
use prost::Message;
use std::{env, fs, path::PathBuf, process::Command, time::Instant};
use temporal_proto::temporal::server::api::common::v1::HistoryDlqKey;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_client::HistoryServiceClient;
use temporal_rpc::client::{Connection, Options, Target};

fn env_var(name: &str) -> String {
    env::var(name).unwrap()
}
struct Destination(CancellationToken, Option<Connection>);
fn rpc(op: &str, args: Vec<String>) -> String {
    let reply = Command::new("python3")
        .arg(env_var("DLQ_DEST"))
        .args([
            env_var("DLQ_ENGINE"),
            env::var("DLQ_OWNER").unwrap_or_else(|_| "rust".into()),
            env_var("DLQ_MODE"),
            op.into(),
            env_var("DLQ_ATTEMPT"),
            std::process::id().to_string(),
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        reply.status.success(),
        "{}",
        String::from_utf8_lossy(&reply.stderr)
    );
    String::from_utf8(reply.stdout).unwrap().trim().to_owned()
}
fn history_args(k: HistoryDlqKey, n: i64) -> Vec<String> {
    vec![
        k.task_category.to_string(),
        k.source_cluster,
        k.target_cluster,
        n.to_string(),
    ]
}
#[tonic::async_trait]
impl HistoryService for Destination {
    async fn get_dlq_tasks(
        &self,
        req: Request<GetDlqTasksRequest>,
    ) -> Result<Response<HistoryPage>, Status> {
        self.0.cancel();
        if let Some(conn) = &self.1 {
            let page = HistoryServiceClient::new(conn.clone())
                .get_dlq_tasks(req)
                .await?;
            rpc("read", vec![page.get_ref().dlq_tasks.len().to_string()]);
            return Ok(page);
        }
        let r = req.into_inner();
        let mut args = history_args(r.dlq_key.unwrap(), i64::from(r.page_size));
        args.push(hex(&r.next_page_token));
        let ids = rpc("read", args);
        Ok(Response::new(HistoryPage {
            dlq_tasks: ids
                .split_whitespace()
                .map(|s| {
                    let id = s.parse::<i64>().unwrap();
                    HistoryDlqTask {
                        metadata: Some(HistoryDlqTaskMetadata { message_id: id }),
                        payload: Some(HistoryTask {
                            shard_id: 1 + (id % 2) as i32,
                            blob: Some(DataBlob {
                                encoding_type: 1,
                                data: vec![id as u8, 255].into(),
                            }),
                        }),
                    }
                })
                .collect(),
            next_page_token: if env::var_os("DLQ_OWNER").is_some() && r.next_page_token.is_empty() {
                vec![0, 255, 128].into()
            } else {
                Default::default()
            },
        }))
    }
    async fn delete_dlq_tasks(
        &self,
        req: Request<DeleteDlqTasksRequest>,
    ) -> Result<Response<DeleteDlqTasksResponse>, Status> {
        self.0.cancel();
        if let Some(conn) = &self.1 {
            let result = HistoryServiceClient::new(conn.clone())
                .delete_dlq_tasks(req)
                .await?;
            if rpc(
                "delete",
                vec![result.get_ref().messages_deleted.to_string()],
            ) == "lost"
            {
                return Err(Status::unavailable("lost delete reply"));
            }
            return Ok(result);
        }
        let r = req.into_inner();
        let reply = rpc(
            "delete",
            history_args(
                r.dlq_key.unwrap(),
                r.inclusive_max_task_metadata.unwrap().message_id,
            ),
        );
        if reply == "lost" {
            return Err(Status::unavailable("lost delete reply"));
        }
        Ok(Response::new(DeleteDlqTasksResponse {
            messages_deleted: reply.parse().unwrap(),
        }))
    }
}
struct Source(String, CancellationToken);
#[tonic::async_trait]
impl AdminService for Source {
    async fn add_tasks(
        &self,
        req: Request<AddTasksRequest>,
    ) -> Result<Response<AddTasksResponse>, Status> {
        self.1.cancel();
        let r = req.into_inner();
        let mut args = vec![self.0.clone(), r.shard_id.to_string()];
        for t in r.tasks {
            let b = t.blob.unwrap();
            args.push(format!(
                "{}/{}/{}",
                t.category_id,
                b.encoding_type,
                hex(&b.data)
            ));
        }
        if rpc("add", args) == "lost" {
            return Err(Status::unavailable("lost add reply"));
        }
        Ok(Response::new(AddTasksResponse::default()))
    }
}
fn dedicated(stop: CancellationToken, history: Option<Connection>) -> Registry {
    let mut k = key();
    k.task_category_id = 3;
    if history.is_some() {
        k.source_cluster = format!("from-{}-{}", env_var("DLQ_OWNER"), env_var("DLQ_MODE"));
    }
    let cluster = k.source_cluster.clone();
    let admin_stop = stop.clone();
    let source: Dial =
        Arc::new(move |cluster| Ok(Arc::new(Source(cluster.into(), admin_stop.clone()))));
    let (queue, reg) = register_routed(
        &mut Registry::new(),
        k,
        "to",
        Arc::new(Destination(stop, history)),
        &std::collections::BTreeMap::from([(cluster, source)]),
    )
    .unwrap();
    assert_eq!(queue, DLQ_ACTIVITY_TASK_QUEUE);
    assert_eq!(reg.workflow_names().count(), 0);
    assert_eq!(reg.activity_names().count(), 3);
    reg
}
#[tokio::test]
#[ignore = "invoked once per isolated SQL activity attempt"]
async fn sql_child() {
    let mut ctx = context();
    ctx.info.activity_type = env_var("DLQ_ACTIVITY");
    ctx.info.attempt = env_var("DLQ_ATTEMPT").parse().unwrap();
    let reg = dedicated(CancellationToken::new(), None);
    let bytes = STANDARD.decode(env_var("DLQ_INPUT")).unwrap();
    let input = Payloads::decode(&bytes[..]).unwrap();
    let reply = match reg.dispatch_for_test(ctx, Some(input)).await.unwrap() {
        Ok(p) => p.unwrap_or_default().encode_to_vec(),
        Err(e) => {
            assert!(e.is_retryable(&[]), "{e:?}");
            b"lost".to_vec()
        }
    };
    fs::write(env_var("DLQ_REPLY"), reply).unwrap();
}
fn results() -> PathBuf {
    PathBuf::from(env_var("QUEUE_RESULTS"))
}
type Entry = (String, i32, u128, String, i64, i64, bool);
pub(super) struct Journal {
    history: VecDeque<Entry>,
    output: Option<(String, i32, u128, String)>,
}
impl Journal {
    pub(super) fn load() -> Option<Self> {
        env::var("DLQ_HISTORY").ok().map(|data| Self {
            history: serde_json::from_str(&data).unwrap(),
            output: None,
        })
    }
    pub(super) fn finish(self, p: &Progress, done: bool) {
        assert!(self.history.is_empty());
        let (op, attempt, delay, result) = self
            .output
            .unwrap_or_else(|| ("replay".into(), 0, 0, String::new()));
        fs::write(
            env_var("DLQ_CHECKPOINT"),
            serde_json::to_vec(&(
                op,
                attempt,
                delay,
                result,
                p.last_processed_message_id,
                p.number_of_messages_processed,
                done,
            ))
            .unwrap(),
        )
        .unwrap();
    }
}
pub(super) fn dispatch(
    mode: &str,
    ctx: &mut ActivityContext,
    input: &Payloads,
    policy: &RetryPolicy,
    lines: &mut Vec<String>,
    journal: &mut Option<Journal>,
) -> Option<Option<Payloads>> {
    let op = match ctx.info.activity_type.as_str() {
        READ_TASKS => "read",
        DELETE_TASKS => "delete",
        RE_ENQUEUE_TASKS => "add",
        _ => panic!(),
    };
    let initial = std::time::Duration::try_from(policy.initial_interval.unwrap()).unwrap();
    loop {
        let n = ctx.info.attempt;
        if let Some(j) = journal {
            if let Some((kind, attempt, delay, encoded, _, _, _)) = j.history.pop_front() {
                assert_eq!(kind, op);
                assert_eq!(n, attempt);
                if encoded == "lost" {
                    assert_eq!(
                        delay,
                        initial
                            .mul_f64(policy.backoff_coefficient.powi(n - 1))
                            .as_millis()
                    );
                    assert!(n < policy.maximum_attempts);
                    ctx.info.attempt += 1;
                    continue;
                }
                return Some(
                    (!encoded.is_empty())
                        .then(|| Payloads::decode(&STANDARD.decode(encoded).unwrap()[..]).unwrap()),
                );
            }
            if j.output.is_some() {
                return None;
            }
        }
        let path = results().join(format!("{}-{mode}-{op}-{n}.reply", env_var("DLQ_ENGINE")));
        let status = Command::new(env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "dlq::tests::comparison::replacement::sql_child",
            ])
            .env("DLQ_MODE", mode)
            .env("DLQ_ATTEMPT", n.to_string())
            .env("DLQ_ACTIVITY", &ctx.info.activity_type)
            .env("DLQ_INPUT", STANDARD.encode(input.encode_to_vec()))
            .env("DLQ_REPLY", &path)
            .status()
            .unwrap();
        assert!(status.success());
        let data = fs::read(&path).unwrap();
        fs::remove_file(path).unwrap();
        if let Some(j) = journal {
            let (delay, encoded) = if data == b"lost" {
                assert!(n < policy.maximum_attempts);
                (
                    initial
                        .mul_f64(policy.backoff_coefficient.powi(n - 1))
                        .as_millis(),
                    "lost".into(),
                )
            } else {
                (0, STANDARD.encode(&data))
            };
            j.output = Some((op.into(), n, delay, encoded));
            if delay > 0 {
                return None;
            }
        }
        if data != b"lost" {
            return Some((!data.is_empty()).then(|| Payloads::decode(&data[..]).unwrap()));
        }
        assert!(n < policy.maximum_attempts);
        let delay = initial.mul_f64(policy.backoff_coefficient.powi(n - 1));
        let start = Instant::now();
        std::thread::sleep(delay);
        let elapsed = start.elapsed();
        assert!(elapsed >= delay);
        ctx.info.attempt += 1;
        println!(
            "{mode} {op} attempt={} delay={delay:?} actual={elapsed:?}",
            ctx.info.attempt
        );
        lines.push(format!(
            "{mode} {op} {} {}",
            ctx.info.attempt,
            delay.as_millis()
        ));
    }
}
#[tokio::test]
async fn sql_replacement() {
    let Ok(engine) = env::var("DLQ_ENGINE") else {
        return;
    };
    let mut lines = vec![];
    if let Ok(mode) = env::var("DLQ_CASE") {
        compare(false, false, true, Some(&mode)).await;
        return;
    }
    fs::write(
        results().join("rust-driver"),
        env::current_exe().unwrap().to_str().unwrap(),
    )
    .unwrap();
    for mode in ["merge", "purge"] {
        lines.extend(compare(false, false, true, Some(mode)).await);
    }
    fs::write(
        results().join(format!("rust-{engine}.txt")),
        lines.join("\n") + "\n",
    )
    .unwrap();
}

/// The supervisor waits for each process to drain before starting its successor.
/// No task, token, command or activity result crosses the boundary via files.
#[tokio::test]
#[ignore = "isolated Actions workflow or activity poller"]
async fn server_poll() {
    use temporal_proto::temporal::api::{
        common::v1::WorkflowExecution,
        enums::v1::WorkflowExecutionStatus,
        workflowservice::v1::{DescribeWorkflowExecutionRequest, QueryWorkflowRequest},
    };
    use temporal_workflow::worker::{self, Frontend, WorkerConfig, WorkflowCache};
    use tokio::time::{Duration as WallTime, sleep, timeout};

    assert_eq!(env_var("GITHUB_ACTIONS"), "true");
    assert!(env::var_os("DLQ_TASK").is_none());
    let addr = env_var("DLQ_ADDR")
        .parse::<std::net::SocketAddrV4>()
        .unwrap();
    assert_eq!(*addr.ip(), std::net::Ipv4Addr::LOCALHOST);
    assert_ne!(addr.port(), 0);
    let ns = env_var("DLQ_NS");
    assert!(
        ns.strip_prefix("temporaltest-")
            .unwrap()
            .parse::<u32>()
            .unwrap()
            < 1_000_000
    );
    let queue = env_var("DLQ_QUEUE");
    let engine = env_var("DLQ_ENGINE");
    let mode = env_var("DLQ_MODE");
    let owner = env_var("DLQ_OWNER");
    assert!(matches!(engine.as_str(), "postgres" | "mysql"));
    assert!(matches!(mode.as_str(), "merge" | "purge"));
    assert!(matches!(owner.as_str(), "sgr" | "srg"));
    assert_eq!(queue, format!("evals-dlq-{engine}-{}-{mode}", &owner[1..]));
    let execution = WorkflowExecution {
        workflow_id: env_var("DLQ_ID"),
        run_id: env_var("DLQ_RUN"),
    };
    assert_eq!(execution.workflow_id, queue);
    uuid::Uuid::parse_str(&execution.run_id).unwrap();
    let mut frontend =
        Frontend::new(Connection::new(Target::Host(addr.to_string()), Options::default()).unwrap());
    let describe = DescribeWorkflowExecutionRequest {
        namespace: ns.clone(),
        execution: Some(execution.clone()),
        ..Default::default()
    };
    let before = timeout(
        WallTime::from_secs(10),
        frontend.describe_workflow_execution(describe.clone()),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let info = before.workflow_execution_info.unwrap();
    assert_eq!(info.execution.as_ref(), Some(&execution));
    assert_eq!(info.r#type.unwrap().name, WORKFLOW_TYPE);
    assert_eq!(info.task_queue, queue);
    if let Ok(name) = env::var("DLQ_ACTIVITY") {
        assert_eq!(before.pending_activities.len(), 1);
        let pending = &before.pending_activities[0];
        assert_eq!(pending.activity_type.as_ref().unwrap().name, name);
        assert_eq!(pending.activity_id, env_var("DLQ_ACTIVITY_ID"));
        assert_eq!(pending.attempt.to_string(), env_var("DLQ_ATTEMPT"));
        // The first destination call stops polling while the only slot is
        // held. Allow remaining shards and the normal response RPC to drain.
        let stop = CancellationToken::new();
        let history = env_var("DLQ_HISTORY_ADDR")
            .parse::<std::net::SocketAddrV4>()
            .unwrap();
        assert_eq!(*history.ip(), std::net::Ipv4Addr::LOCALHOST);
        assert_ne!(history.port(), 0);
        let conn = Connection::new(Target::Host(history.to_string()), Options::default()).unwrap();
        let reg = dedicated(stop.clone(), Some(conn));
        let mut config = WorkerConfig::new(&ns, DLQ_ACTIVITY_TASK_QUEUE, "dlq-activity-r");
        config.workflow_pollers = 0;
        config.activity_pollers = 1;
        config.concurrent_activities = 1;
        config.stop_timeout = temporal_common::go::Duration::from_secs(10);
        timeout(
            WallTime::from_secs(35),
            worker::run(frontend, config, Arc::new(reg), stop),
        )
        .await
        .unwrap()
        .unwrap();
        return;
    }
    let mut config = WorkerConfig::new(&ns, &queue, "dlq-rust");
    config.cache = WorkflowCache::new(0);
    config.workflow_pollers = 1;
    config.concurrent_workflow_tasks = 1;
    config.activity_pollers = 0;
    let mut reg = Registry::new();
    register_workflow(&mut reg);
    assert_eq!(reg.activity_names().count(), 0);
    let stop = CancellationToken::new();
    let running = worker::run(frontend.clone(), config, Arc::new(reg), stop.clone());
    tokio::pin!(running);
    let observe = async {
        loop {
            let d = frontend
                .describe_workflow_execution(describe.clone())
                .await
                .unwrap()
                .into_inner();
            let status = d.workflow_execution_info.unwrap().status();
            if status == WorkflowExecutionStatus::Completed || !d.pending_activities.is_empty() {
                break;
            }
            assert_eq!(status, WorkflowExecutionStatus::Running);
            sleep(WallTime::from_millis(25)).await;
        }
        let response = frontend
            .query_workflow(QueryWorkflowRequest {
                namespace: ns,
                execution: Some(execution),
                query: Some(WorkflowQuery {
                    query_type: PROGRESS_QUERY.into(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        value::from_json::<Progress>(value::first(response.query_result.as_ref())).unwrap()
    };
    let progress = tokio::select! {
        ended = &mut running => panic!("poller stopped before query: {ended:?}"),
        progress = timeout(WallTime::from_secs(30), observe) => progress.unwrap(),
    };
    stop.cancel();
    timeout(WallTime::from_secs(15), running)
        .await
        .unwrap()
        .unwrap();
    fs::write(env_var("DLQ_REPLY"), serde_json::to_vec(&progress).unwrap()).unwrap();
}
