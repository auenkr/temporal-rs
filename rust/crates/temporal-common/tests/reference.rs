//! Compares with the Go server. `.github/workflows/common-compat.yml` creates the cases.

#[path = "reference/authorization.rs"]
mod authorization;
#[path = "reference/cases.rs"]
mod cases;
#[path = "reference/limiters.rs"]
mod limiters;
#[path = "reference/messages.rs"]
mod messages;
#[path = "reference/numbers.rs"]
mod numbers;
#[path = "reference/output.rs"]
mod output;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use serde::de::DeserializeOwned;
use serde_json::{Value as Json, json};
use temporal_common::error::ServiceError;
use temporal_common::tqid::{self, Partition, TaskQueueFamily};
use temporal_common::{farm, shard};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue as TaskQueueProto;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueuePartition;
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;

fn parse<T: DeserializeOwned>(input: &Json) -> T {
    serde_json::from_value(input.clone()).unwrap()
}

#[test]
#[ignore = "needs cases from the Go server"]
fn routing_matches_go() {
    let expected = [
        ("farm", 87_000),
        ("workflow_shard", 20_000),
        ("map_shard", 5_000),
        ("verify_shard", 5_000),
        ("partition", 20_000),
        ("numbered_partition", 5_000),
        ("task_queue_name", 10_000),
    ];
    cases::check("ROUTING_CASES", &expected, |kind, input| match kind {
        "farm" => {
            let bytes = BASE64_STANDARD.decode(input.as_str().unwrap()).unwrap();
            json!([
                farm::fingerprint32(&bytes),
                farm::fingerprint64(&bytes).to_string(),
                farm::hash32(&bytes),
            ])
        }
        "workflow_shard" => {
            let (namespace, workflow, count): (String, String, i32) = parse(input);
            json!(shard::workflow_shard(&namespace, &workflow, count))
        }
        "map_shard" => {
            let (source, target, id) = parse(input);
            json!(shard::map_shard(source, target, id))
        }
        "verify_shard" => {
            let (this, that, this_shard, that_shard) = parse(input);
            error(&shard::verify_shard_mapping(
                this, that, this_shard, that_shard,
            ))
        }
        "partition" => partition(input),
        "numbered_partition" => {
            let (namespace, name, task_type, id): (String, String, i32, i32) = parse(input);
            let proto = TaskQueuePartition {
                task_queue: name,
                task_queue_type: task_type,
                partition_id: Some(PartitionId::NormalPartitionId(id)),
            };
            describe(&Partition::from_partition_proto(&proto, &namespace))
        }
        "task_queue_name" => task_queue_name(input),
        _ => panic!("unknown kind {kind}"),
    });
}

#[test]
#[ignore = "needs cases from the Go server"]
fn numbers_match_go() {
    let expected = [
        ("duration", 20_000),
        ("duration_text", 20_000),
        ("proto_duration", 20_000),
        ("proto_timestamp", 20_000),
        ("power", 20_000),
        ("retry_interval", 10_000),
        ("retry_delay", 10_000),
        ("retry_policy", 10_000),
        ("hybrid_clock", 10_000),
        ("cron", 5_004),
    ];
    cases::check("NUMBERS_CASES", &expected, numbers::run);
}

#[test]
#[ignore = "needs cases from the Go server"]
fn messages_match_go() {
    let expected = [
        ("status", 19_000),
        ("error_text", 5_000),
        ("client_version", 5_000),
        ("experiment", 5_000),
        ("propagate", 5_000),
        ("principal", 5_000),
        ("payload", 5_000),
        ("payload_merge", 5_000),
        ("json_value", 5_000),
        ("truncate", 5_000),
        ("task_token", 5_000),
        ("token_bucket", 5_000),
        ("quota", 5_000),
        ("limiter_tree", 5_000),
        ("limiter_wait", 5_000),
        ("authorize", 3_000),
        ("claims", 6_000),
        ("claims_text", 300),
    ];
    let run = |kind: &str, input: &Json| match kind {
        "authorize" => authorization::authorize(input),
        "claims" | "claims_text" => authorization::claims(input),
        "quota" => limiters::quota(input),
        "limiter_tree" => limiters::tree(input),
        "limiter_wait" => limiters::wait(input),
        _ => messages::run(kind, input),
    };
    cases::check_with("MESSAGES_CASES", &expected, messages::normalize, run);
}

#[test]
#[ignore = "needs cases from the Go server"]
fn output_matches_go() {
    let expected = [("log", 5_000), ("prometheus", 300), ("statsd", 100)];
    let normalize = |kind: &str, out: &mut Json| {
        if kind == "prometheus" {
            output::order_ties(out);
        }
    };
    cases::check_with(
        "OUTPUT_CASES",
        &expected,
        normalize,
        |kind, input| match kind {
            "log" => output::log(input),
            "prometheus" => output::prometheus(input),
            "statsd" => output::statsd(input),
            _ => panic!("unknown kind {kind}"),
        },
    );
}

fn error<T>(result: &Result<T, ServiceError>) -> Json {
    match result {
        Ok(_) => Json::Null,
        Err(error) => error.message().into(),
    }
}

fn partition(input: &Json) -> Json {
    let (name, kind, normal_name, namespace, task_type): (String, i32, String, String, i32) =
        parse(input);
    let proto = TaskQueueProto {
        name,
        kind,
        normal_name,
    };
    let unchecked = Partition::from_proto_unchecked(&proto, &namespace, task_type);
    let mut out = json!({ "unchecked": describe(&unchecked) });
    match Partition::from_proto(&proto, &namespace, task_type) {
        Ok(partition) => out["partition"] = describe(&partition),
        Err(error) => out["error"] = error.message().into(),
    }
    out
}

fn describe(p: &Partition) -> Json {
    let routing = [0, 1, 2, 3, 8, 100, 1000].map(|batch| p.routing_key(batch));
    let mut out = json!({
        "namespace": p.namespace_id(),
        "name": p.task_queue().name(),
        "type": p.task_type(),
        "kind": p.kind() as i32,
        "rpc": p.rpc_name(),
        "root": p.is_root(),
        "child": p.is_child(),
        "routing": routing,
        "gradual": p.gradual_change_key(),
        "ttl": p.persistence_ttl().0 / 1_000_000_000,
        "fairness": p.supports_fairness(),
        "versioning": p.supports_versioning(),
        "partitions": p.supports_partitions(),
        "tags": [p.metric_tag(false), p.metric_tag(true)],
        "id": p.partition_id(),
    });
    if let Some(name) = p.sticky_name() {
        out["sticky"] = name.into();
    }
    if p.is_root() || p.is_child() {
        let parents = [-1, 0, 1, 2, 3, 20].map(|degree| match p.parent(degree) {
            Ok(parent) => json!(parent.partition_id()),
            Err(error) => json!(error.to_string()),
        });
        out["parents"] = json!(parents);
    }
    out
}

fn task_queue_name(input: &Json) -> Json {
    let text = |name: &str| input[name].as_str().unwrap();
    let limit = input["limit"].as_i64().unwrap();
    let default = text("default");
    let run = |normalize: &dyn Fn(&mut TaskQueueProto) -> Result<(), ServiceError>| {
        let mut queue = TaskQueueProto {
            name: text("name").to_owned(),
            kind: parse(&input["kind"]),
            normal_name: text("normal").to_owned(),
        };
        let result = error(&normalize(&mut queue));
        json!([result, queue.name, queue.kind, queue.normal_name])
    };
    json!({
        "partition": run(&|q| tqid::normalize_and_validate_partition(Some(q), default, limit)),
        "root": run(&|q| tqid::normalize_and_validate(Some(q), default, limit)),
        "user": run(&|q| {
            tqid::normalize_and_validate_user_defined(Some(q), default, text("parent"), limit)
        }),
        "validate": error(&tqid::validate(text("name"), limit)),
        "family": error(&TaskQueueFamily::new("ns", text("name"))),
    })
}
