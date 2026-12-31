//! Explicit, unsigned loopback-only UpdateService activity for isolated evals.
//! The operator supplies one existing private directory shared across restarts.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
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

/// No shared queue registration. Only the fixed fixture cluster and services
/// are accepted. An unresolved claim is never cleared by a read or a timeout.
pub fn register(registry: &mut Registry, endpoint: SocketAddr, root: PathBuf) -> Result<(), Error> {
    if !endpoint.ip().is_loopback() || !root.is_dir() {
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
        let root = root.clone();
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
            let path = root.join(format!("fixture-{service}.pending"));
            let storage = |_: std::io::Error| failed("claim storage unavailable");
            let directory = File::open(&root).map_err(storage)?;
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
            let info = &ctx.info;
            writeln!(
                claim,
                "{}",
                json!([
                    info.namespace,
                    info.workflow_execution.workflow_id,
                    info.workflow_execution.run_id,
                    info.activity_id,
                    size
                ])
            )
            .map_err(storage)?;
            claim.sync_all().map_err(storage)?;
            directory.sync_all().map_err(storage)?;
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
                .map_err(|_| unknown())?;
            if response.status() != reqwest::StatusCode::OK {
                return Err(unknown());
            }
            let data = response.bytes().await.map_err(|_| unknown())?;
            let ack: Value = serde_json::from_slice(&data).map_err(|_| unknown())?;
            if ack["service"]["serviceName"] != service || ack["service"]["desiredCount"] != size {
                return Err(unknown());
            }
            std::fs::remove_file(path).map_err(storage)?;
            directory.sync_all().map_err(storage)?;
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
    register(
        &mut registry,
        env("ENDPOINT").parse().unwrap(),
        env("CLAIMS").into(),
    )
    .unwrap();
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
    let result = registry
        .dispatch_for_test(context, Some(value::single(value::json(&request))))
        .await
        .unwrap();
    let expected = env("EXPECTED");
    if expected == "ok" {
        assert_eq!(result, Ok(None));
    } else {
        assert_eq!(result, Err(failed(&expected)));
    }
    println!("delivery pid={} result={expected}", std::process::id());
}
