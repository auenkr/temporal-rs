
#[tokio::test]
async fn replay_cleanup_controllers() {
    use prost::Message;
    use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};

    let root = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for owner in ["go", "rust"] {
        let dir = root.join(format!("{owner}-go"));
        let ns = std::fs::read_to_string(dir.join("namespace")).unwrap();
        let id = std::fs::read_to_string(dir.join("namespace-id")).unwrap();
        if std::env::var("CONTROLLER_VALIDATION").as_deref() == Ok("1") {
            let mut count = 0;
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path.file_stem().unwrap().to_str().unwrap();
                if !name.starts_with("eval-validate-") || !path.ends_with(format!("{name}.pb")) {
                    continue;
                }
                let history = History::decode(std::fs::read(&path).unwrap().as_slice()).unwrap();
                let mut registry = Registry::new();
                let opposite = name == "eval-validate-disabled";
                validation::register(&mut registry, ns.clone(), || 1, move || opposite, Vec::new, || true);
                let execution = WorkflowExecution {
                    workflow_id: name.into(),
                    run_id: "replay".into(),
                };
                temporal_workflow::replay(Arc::new(registry), &ns, execution, history)
                    .await
                    .unwrap_or_else(|error| panic!("{}: {error:?}", path.display()));
                count += 1;
            }
            assert_eq!(count, 24);
            println!("validation replayed {owner} {count}");
        }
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
