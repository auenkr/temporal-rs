
#[tokio::test]
async fn replay_cleanup_controllers() {
    use prost::Message;
    use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};

    let root = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for owner in ["go", "rust"] {
        let dir = root.join(format!("{owner}-go"));
        let ns = std::fs::read_to_string(dir.join("namespace")).unwrap();
        let id = std::fs::read_to_string(dir.join("namespace-id")).unwrap();
        for phase in ["before", "after"] {
            let path = dir.join(format!("{phase}.pb"));
            let history = History::decode(std::fs::read(&path).unwrap().as_slice()).unwrap();
            let mut registry = Registry::new();
            cleanup::register(&mut registry, ns.clone(), id.clone());
            let execution = WorkflowExecution {
                workflow_id: format!("temporal-sys-worker-controller-instance:{phase}:rollback"),
                run_id: "replay".into(),
            };
            temporal_workflow::replay(Arc::new(registry), &ns, execution, history)
                .await
                .unwrap();
            println!("controller replayed {}", path.display());
        }
    }
}
