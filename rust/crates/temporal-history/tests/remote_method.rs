//! Paired with evals/cmd/history-remote-method, outside the server registry.
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use temporal_history::handler::remote::{Registry, RemoteMethod};
use temporal_history::shard::{Engine, TaskMap};
use temporal_history::tasks::WorkflowKey;
use temporal_proto::temporal::server::api::historyservice::v1::InvokeStateMachineMethodRequest;
use temporal_proto::temporal::server::api::persistence::v1::StateMachineRef;
use tonic::Status;

#[derive(Default)]
struct FixtureEngine(AtomicUsize);

#[async_trait]
impl Engine for FixtureEngine {
    fn notify_new_tasks(&self, _: &TaskMap) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
    async fn stop(&self) {}
}

struct Method(bool);

#[async_trait]
impl RemoteMethod for Method {
    type Input = u8;
    type Output = u8;

    fn name(&self) -> &str {
        "fixture"
    }

    fn deserialize_input(&self, bytes: &[u8]) -> Result<u8, String> {
        match bytes {
            [value] => Ok(*value),
            _ => Err("bad input".into()),
        }
    }

    async fn execute(
        &self,
        engine: &dyn Engine,
        key: WorkflowKey,
        reference: Option<StateMachineRef>,
        input: u8,
    ) -> Result<u8, Status> {
        assert!(self.0, "duplicate replaced first registration");
        assert_eq!(key, WorkflowKey::new("ns", "workflow", "run"));
        assert_eq!(reference.unwrap().machine_transition_count, 42);
        engine.notify_new_tasks(&TaskMap::new());
        if input == 1 {
            return Err(Status::aborted("executor stopped"));
        }
        Ok(input)
    }

    fn serialize_output(&self, output: u8) -> Result<Bytes, String> {
        if output == 2 {
            return Err("bad output".into());
        }
        Ok(Bytes::from(vec![0, output, 255]))
    }
}

#[tokio::test]
async fn registry_contract() {
    let engine = FixtureEngine::default();
    let mut registry = Registry::default();
    registry.register(Method(true)).unwrap();
    assert!(registry.register(Method(false)).is_err());
    println!("remote duplicate rejected");
    for (name, input) in [
        ("Fixture", vec![]),
        ("fixture", vec![]),
        ("fixture", vec![1]),
        ("fixture", vec![2]),
        ("fixture", vec![3]),
    ] {
        let request = InvokeStateMachineMethodRequest {
            namespace_id: "ns".into(),
            workflow_id: "workflow".into(),
            run_id: "run".into(),
            r#ref: Some(StateMachineRef {
                machine_transition_count: 42,
                ..Default::default()
            }),
            method_name: name.into(),
            input: input.into(),
        };
        let (code, message, output) = match registry.execute(&engine, request).await {
            Ok(response) => (0, String::new(), response.output),
            Err(status) => (
                status.code() as i32,
                status.message().to_owned(),
                Bytes::new(),
            ),
        };
        let calls = engine.0.load(Ordering::Relaxed);
        let hex: String = output.iter().map(|byte| format!("{byte:02x}")).collect();
        println!("remote calls={calls} code={code} message={message:?} output={hex}");
    }
    assert_eq!(engine.0.load(Ordering::Relaxed), 3);
}
