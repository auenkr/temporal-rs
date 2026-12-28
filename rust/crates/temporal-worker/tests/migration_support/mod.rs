use async_trait::async_trait;
use std::sync::{Arc, Mutex};
use temporal_common::primitives::{
    MIGRATION_ACTIVITY_TASK_QUEUE, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
};
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_worker::global::migration::{Activities, Bindings};
use temporal_workflow::{ActivityContext, Error, Registry, value};

pub const NS: &str = "evals-migration-fixture";
pub type Calls = Arc<Mutex<Vec<(String, &'static str, Payloads)>>>;

struct Mock {
    sharded: bool,
    enabled: bool,
    calls: Calls,
}

#[async_trait]
impl Activities for Mock {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        assert!(self.enabled, "unexpected activity during replay: {name}");
        assert_eq!(name.starts_with("Sharded"), self.sharded);
        assert_eq!(ctx.info.namespace, NS);
        assert!(ctx.info.is_local);
        assert_eq!(ctx.info.attempt, 1);
        let json = || value::from_json::<serde_json::Value>(value::first(input.as_ref())).unwrap();
        let result = match name {
            "GetMetadata" | "ShardedGetMetadata" => {
                assert_eq!(json(), serde_json::json!({"Namespace":"tenant"}));
                serde_json::json!({"ShardCount":4,"NamespaceID":"ns-id"})
            }
            "ShardedDescribeTargetCluster" => {
                assert_eq!(json(), serde_json::json!({"TargetClusterName":"west"}));
                serde_json::json!({"ShardCount":32})
            }
            "GenerateReplicationTasks" | "VerifyReplicationTasks"
                if std::env::var("MIGRATION_VERSION").as_deref() == Ok("v2") =>
            {
                let kind = if name == "GenerateReplicationTasks" {
                    "generate"
                } else {
                    "verify"
                };
                self.calls
                    .lock()
                    .unwrap()
                    .push((ctx.info.activity_id, kind, input.unwrap()));
                if kind == "generate" {
                    if ctx.info.workflow_execution.workflow_id == "failed" {
                        return Err(Error::application("denied", "Fixture", true));
                    }
                    return Ok(None);
                }
                serde_json::json!({"VerifiedWorkflowCount":1})
            }
            _ => panic!("unmocked activity {name}"),
        };
        Ok(Some(value::single(value::json(&result))))
    }
}

pub fn registry(sharded: bool, enabled: bool, calls: Calls) -> Arc<Registry> {
    let provider = |sharded| {
        Arc::new(Mock {
            sharded,
            enabled,
            calls: calls.clone(),
        })
    };
    let bindings = Bindings::new(NS, provider(false), provider(true)).unwrap();
    let mut default = Registry::new();
    let [(classic_name, _), (sharded_name, dedicated)] = bindings.bind(&mut default);
    assert_eq!(classic_name, MIGRATION_ACTIVITY_TASK_QUEUE);
    assert_eq!(sharded_name, MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE);
    Arc::new(if sharded { dedicated } else { default })
}
