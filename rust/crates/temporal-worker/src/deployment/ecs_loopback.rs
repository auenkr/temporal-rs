//! Explicit, unsigned loopback-only UpdateService activity for isolated evals.
//! Claims use a shared directory or an explicitly selected loopback PostgreSQL store.
pub mod supervisor;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sqlx::{
    Connection, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    net::SocketAddr,
    path::PathBuf,
    time::Duration,
};
use temporal_workflow::{Error, Registry, value};

fn failed(message: &str) -> Error {
    Error::application(message, "UpdateWorkerSetSizeFailed", true)
}

#[derive(Clone)]
enum Backend {
    Files(PathBuf),
    Postgres(SocketAddr),
}

enum Claim {
    File(PathBuf, File),
    Postgres(SocketAddr, String, String),
}
fn unavailable() -> Error {
    failed("claim storage unavailable")
}
async fn connect(addr: SocketAddr) -> Result<PgConnection, sqlx::Error> {
    let options = PgConnectOptions::new()
        .host(&addr.ip().to_string())
        .port(addr.port())
        .username("postgres")
        .database("postgres")
        .ssl_mode(PgSslMode::Disable);
    PgConnection::connect_with(&options).await
}
impl Backend {
    async fn acquire(&self, service: &str, operation: Value) -> Result<Claim, Error> {
        match self {
            Self::Files(root) => {
                let path = root.join(format!("fixture-{service}.pending"));
                let storage = |_: std::io::Error| unavailable();
                let directory = File::open(root).map_err(storage)?;
                let mut claim = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .map_err(|e| {
                        if e.kind() == std::io::ErrorKind::AlreadyExists {
                            failed("dispatch blocked")
                        } else {
                            storage(e)
                        }
                    })?;
                writeln!(claim, "{operation}").map_err(storage)?;
                claim.sync_all().map_err(storage)?;
                directory.sync_all().map_err(storage)?;
                Ok(Claim::File(path, directory))
            }
            Self::Postgres(addr) => {
                let target = format!("us-east-1/fixture/{service}");
                let owner = uuid::Uuid::new_v4().to_string();
                // A completed autocommit must precede HTTP. A lost commit response leaves
                // the row in place and never authorizes an external write.
                let rows = tokio::time::timeout(Duration::from_secs(3), async {
                    let mut db = connect(*addr).await?;
                    sqlx::query(
                        "INSERT INTO eval_ecs_claims(target,owner,operation) VALUES ($1,$2,$3)
                         ON CONFLICT(target) DO NOTHING",
                    )
                    .bind(&target)
                    .bind(&owner)
                    .bind(operation.to_string())
                    .execute(&mut db)
                    .await
                })
                .await
                .map_err(|_| unavailable())?
                .map_err(|_| unavailable())?
                .rows_affected();
                if rows != 1 {
                    return Err(failed("dispatch blocked"));
                }
                Ok(Claim::Postgres(*addr, target, owner))
            }
        }
    }
}
impl Claim {
    async fn acknowledge(self) -> Result<(), Error> {
        match self {
            Self::File(path, directory) => {
                std::fs::remove_file(path).map_err(|_| unavailable())?;
                directory.sync_all().map_err(|_| unavailable())?;
            }
            Self::Postgres(addr, target, owner) => {
                let rows = tokio::time::timeout(Duration::from_secs(3), async {
                    let mut db = connect(addr).await?;
                    sqlx::query("DELETE FROM eval_ecs_claims WHERE target=$1 AND owner=$2")
                        .bind(target)
                        .bind(owner)
                        .execute(&mut db)
                        .await
                })
                .await
                .map_err(|_| unavailable())?
                .map_err(|_| unavailable())?
                .rows_affected();
                if rows != 1 {
                    return Err(unavailable());
                }
            }
        }
        Ok(())
    }
}

/// Explicit alternative to directory claims. The fixture database is private
/// to the loopback network namespace and must already contain eval_ecs_claims.
pub fn register_postgres(
    registry: &mut Registry,
    endpoint: SocketAddr,
    store: SocketAddr,
) -> Result<(), Error> {
    if !store.ip().is_loopback() {
        return Err(failed("invalid loopback configuration"));
    }
    register_backend(registry, endpoint, Backend::Postgres(store))
}

/// No shared queue registration. Only the fixed fixture cluster and services
/// are accepted. An unresolved claim is never cleared by a read or a timeout.
pub fn register(registry: &mut Registry, endpoint: SocketAddr, root: PathBuf) -> Result<(), Error> {
    if !root.is_dir() {
        return Err(failed("invalid loopback configuration"));
    }
    register_backend(registry, endpoint, Backend::Files(root))
}
fn register_backend(
    registry: &mut Registry,
    endpoint: SocketAddr,
    backend: Backend,
) -> Result<(), Error> {
    if !endpoint.ip().is_loopback() {
        return Err(failed("invalid loopback configuration"));
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(3))
        .build()
        .map_err(|_| failed("client setup"))?;
    registry.activity("UpdateWorkerSetSize", move |ctx, input| {
        let backend = backend.clone();
        let client = client.clone();
        async move {
            let bad = || failed("invalid loopback activity");
            let req: Value = value::from_json(value::first(input.as_ref())).map_err(|_| bad())?;
            let spec = &req["compute_config"];
            if ctx.info.task_queue != "eval-ecs"
                || ctx.info.workflow_type != "EvalECS"
                || req["deployment_name"] != "demo"
                || spec["provider_type"] != "aws-ecs"
                || spec["config"]["metadata"]["encoding"] != STANDARD.encode("json/plain")
            {
                return Err(bad());
            }
            let bytes = STANDARD
                .decode(spec["config"]["data"].as_str().ok_or_else(bad)?)
                .map_err(|_| bad())?;
            let cfg: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
            let service = cfg["service"].as_str().ok_or_else(bad)?;
            if !matches!(service, "example" | "independent")
                || cfg != json!({"cluster":"fixture","service":service,"region":"us-east-1"})
            {
                return Err(bad());
            }
            let size = req["updated_size"]
                .as_u64()
                .filter(|n| *n <= i32::MAX as u64)
                .ok_or_else(bad)?;
            let info = &ctx.info;
            let claim = backend
                .acquire(
                    service,
                    json!([
                        info.namespace,
                        info.workflow_execution.workflow_id,
                        info.workflow_execution.run_id,
                        info.activity_id,
                        size
                    ]),
                )
                .await?;
            let unknown = || failed("unknown outcome");
            let response = client
                .post(format!("http://{endpoint}/"))
                .header("content-type", "application/x-amz-json-1.1")
                .header(
                    "x-amz-target",
                    "AmazonEC2ContainerServiceV20141113.UpdateService",
                )
                .body(
                    json!({"cluster":"fixture","service":service,"desiredCount":size}).to_string(),
                )
                .send()
                .await
                .map_err(|_| {
                    #[cfg(test)]
                    if std::env::var("IDENTITY").as_deref() == Ok("ecs-first") {
                        std::process::exit(86);
                    }
                    unknown()
                })?;
            if response.status() != reqwest::StatusCode::OK {
                return Err(unknown());
            }
            let data = response.bytes().await.map_err(|_| unknown())?;
            let ack: Value = serde_json::from_slice(&data).map_err(|_| unknown())?;
            if ack["service"]["serviceName"] != service || ack["service"]["desiredCount"] != size {
                return Err(unknown());
            }
            claim.acknowledge().await?;
            Ok(None)
        }
    });
    Ok(())
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires the Go loopback service"]
async fn deliver() {
    use temporal_workflow::{ActivityContext, ActivityInfo};
    let env = |key| std::env::var(key).unwrap();
    let mut registry = Registry::new();
    let endpoint = env("ENDPOINT").parse().unwrap();
    if let Ok(store) = std::env::var("PG_CLAIMS") {
        register_postgres(&mut registry, endpoint, store.parse().unwrap()).unwrap();
    } else {
        register(&mut registry, endpoint, env("CLAIMS").into()).unwrap();
    }
    let now = chrono::Utc::now();
    let context = ActivityContext {
        info: ActivityInfo {
            activity_type: "UpdateWorkerSetSize".into(),
            activity_id: env("ACTIVITY"),
            attempt: env("ATTEMPT").parse().unwrap(),
            namespace: "fixture".into(),
            task_queue: "eval-ecs".into(),
            workflow_type: "EvalECS".into(),
            workflow_execution: temporal_proto::temporal::api::common::v1::WorkflowExecution {
                workflow_id: "ecs".into(),
                run_id: "run".into(),
            },
            scheduled_time: now,
            started_time: now,
            deadline: now + chrono::TimeDelta::seconds(10),
            heartbeat_timeout: temporal_workflow::Duration::from_secs(0),
            is_local: false,
            heartbeat_details: None,
        },
        cancel: tokio_util::sync::CancellationToken::new(),
        heartbeat: None,
    };
    let config = json!({"cluster":"fixture","service":env("SERVICE"),"region":"us-east-1"});
    let request = json!({"deployment_name":"demo","updated_size":env("SIZE").parse::<u32>().unwrap(),"compute_config":{"provider_type":"aws-ecs","config":{"metadata":{"encoding":STANDARD.encode("json/plain")},"data":STANDARD.encode(config.to_string())}}});
    if env("EXPECTED") == "race" {
        use std::io::Read;
        println!("race ready");
        std::io::stdout().flush().unwrap();
        std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
    }
    let result = registry
        .dispatch_for_test(context, Some(value::single(value::json(&request))))
        .await
        .unwrap();
    let expected = env("EXPECTED");
    if expected == "race" {
        let err = result.unwrap_err();
        if err == failed("unknown outcome") {
            println!("race winner");
        } else {
            assert_eq!(err, failed("dispatch blocked"));
            println!("race blocked");
        }
    } else if expected == "ok" {
        assert_eq!(result, Ok(None));
    } else {
        assert_eq!(result, Err(failed(&expected)));
    }
    println!("delivery pid={} result={expected}", std::process::id());
}

#[cfg(test)]
include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../evals/ecs_private.rs"
));
#[cfg(test)]
include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../evals/ecs_supervisor.rs"
));
#[cfg(test)]
mod legacy {
    use super::*;
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../evals/ecs_supervisor_878bd5ea9.rs"
    ));
}
