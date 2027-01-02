//! Child processes have no shared worker state. Only the SQL fixture survives.
use super::*;
use prost::Message;
use std::{env, fs, path::PathBuf, process::Command, time::Instant};
use temporal_proto::temporal::server::api::common::v1::HistoryDlqKey;

fn env_var(name: &str) -> String {
    env::var(name).unwrap()
}
struct Destination;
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
struct Source(String);
#[tonic::async_trait]
impl AdminService for Source {
    async fn add_tasks(
        &self,
        req: Request<AddTasksRequest>,
    ) -> Result<Response<AddTasksResponse>, Status> {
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
#[tokio::test]
#[ignore = "invoked once per isolated SQL activity attempt"]
async fn sql_child() {
    let mut ctx = context();
    ctx.info.activity_type = env_var("DLQ_ACTIVITY");
    ctx.info.attempt = env_var("DLQ_ATTEMPT").parse().unwrap();
    let mut k = key();
    k.task_category_id = 3;
    let source: Dial = Arc::new(|cluster| Ok(Arc::new(Source(cluster.into()))));
    let (_, reg) = register_routed(
        &mut Registry::new(),
        k,
        "to",
        Arc::new(Destination),
        &std::collections::BTreeMap::from([("from".into(), source)]),
    )
    .unwrap();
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

/// Cold workflow task from the isolated server. The supervisor removes the
/// local progress probe before relaying the actual completion to Frontend.
#[tokio::test]
#[ignore = "one process per server workflow task"]
async fn server_task() {
    let bytes = fs::read(env_var("DLQ_TASK")).unwrap();
    let mut response = PollWorkflowTaskQueueResponse::decode(&bytes[..]).unwrap();
    assert!(response.next_page_token.is_empty());
    assert_eq!(response.history.as_ref().unwrap().events[0].event_id, 1);
    assert!(response.queries.is_empty());
    response.queries.insert(
        "probe".into(),
        WorkflowQuery {
            query_type: PROGRESS_QUERY.into(),
            ..Default::default()
        },
    );
    let mut task = WorkflowTask {
        response,
        pages: Box::new(Offline),
    };
    let mut reg = Registry::new();
    register_workflow(&mut reg);
    let mut opts = temporal_workflow::WorkerOptions::default();
    opts.namespace = env_var("DLQ_NS");
    opts.identity = "dlq-rust".into();
    opts.supports_sdk_metadata = true;
    let mut run = Run::new(Arc::new(reg), Arc::new(opts));
    let Some(Completion::Task(reply)) = run.process(&mut task, &Offline).await.unwrap() else {
        panic!("missing workflow completion")
    };
    assert_eq!(reply.commands.len(), 1);
    assert!(!reply.force_create_new_workflow_task);
    fs::write(env_var("DLQ_REPLY"), reply.encode_to_vec()).unwrap();
}
