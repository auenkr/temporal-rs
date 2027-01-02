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
            "rust".into(),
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
        assert!(r.next_page_token.is_empty());
        let ids = rpc(
            "read",
            history_args(r.dlq_key.unwrap(), i64::from(r.page_size)),
        );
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
            ..Default::default()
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
pub(super) fn dispatch(
    mode: &str,
    ctx: &mut ActivityContext,
    input: &Payloads,
    policy: &RetryPolicy,
    lines: &mut Vec<String>,
) -> Option<Payloads> {
    let op = match ctx.info.activity_type.as_str() {
        READ_TASKS => "read",
        DELETE_TASKS => "delete",
        RE_ENQUEUE_TASKS => "add",
        _ => panic!(),
    };
    let initial = std::time::Duration::try_from(policy.initial_interval.unwrap()).unwrap();
    loop {
        let n = ctx.info.attempt;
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
        if data != b"lost" {
            return (!data.is_empty()).then(|| Payloads::decode(&data[..]).unwrap());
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
    for mode in ["merge", "purge"] {
        lines.extend(compare(false, false, true, Some(mode)).await);
    }
    fs::write(
        results().join(format!("rust-{engine}.txt")),
        lines.join("\n") + "\n",
    )
    .unwrap();
}
