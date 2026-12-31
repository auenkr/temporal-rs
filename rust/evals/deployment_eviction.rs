
#[tokio::test]
async fn replay_eviction_histories() {
    use prost::Message;
    use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};

    let root = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for owner in ["go", "rust"] {
        let count = if std::env::var("DEPLOYMENT_INTERRUPT").as_deref() == Ok("1") { 4 } else { 3 };
        for index in 0..count {
            let path = root.join(format!("{owner}-go/eviction-{index}.pb"));
            let history = History::decode(std::fs::read(&path).unwrap().as_slice()).unwrap();
            let mut registry = Registry::new();
            // Replay must use the recorded limit of three even with the default getter.
            register_scoped(&mut registry, ScopedSettings {
                limit: Arc::new(|| 100),
                eviction: true,
            });
            temporal_workflow::replay(
                Arc::new(registry),
                "evals-deployment-replay",
                WorkflowExecution {
                    workflow_id: "temporal-sys-worker-deployment:provider".into(),
                    run_id: "replay".into(),
                },
                history,
            ).await.unwrap();
            println!("replayed {}", path.display());
        }
    }
}
