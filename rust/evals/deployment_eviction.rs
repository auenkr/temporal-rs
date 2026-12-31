
#[tokio::test]
async fn replay_eviction_histories() {
    use prost::Message;
    use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};

    let root = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    let frontend = match std::env::var("DEPLOYMENT_LEGACY_SWITCH").as_deref() {
        Ok("drain-public-rust") => "rust",
        _ => "go",
    };
    for owner in ["go", "rust"] {
        let namespace = std::fs::read_to_string(root.join(format!("{owner}-{frontend}/namespace"))).unwrap();
        let demotion = std::env::var("DEPLOYMENT_DEMOTION").as_deref() == Ok("1");
        let schedule = std::env::var("DEPLOYMENT_ACK_SCHEDULE").unwrap_or_default();
        let legacy = std::env::var("DEPLOYMENT_LEGACY").as_deref() == Ok("1");
        let routing_ids = if std::env::var("DEPLOYMENT_LEGACY_ROUTING").as_deref() == Ok("1") {
            let ids = std::fs::read_to_string(root.join(format!("{owner}-{frontend}/routing-ids"))).unwrap();
            assert!(ids.lines().count() >= 5);
            ids
        } else {
            String::new()
        };
        let count = if !routing_ids.is_empty() {
            routing_ids.lines().count()
        } else if legacy {
            4
        } else if schedule == "serial" {
            6
        } else if schedule == "collision" {
            5
        } else if std::env::var("DEPLOYMENT_VERSIONED_CURRENT").as_deref() == Ok("1") {
            4
        } else if std::env::var("DEPLOYMENT_REPLACE_RAMP").as_deref() == Ok("1") {
            3
        } else if demotion {
            2
        } else if std::env::var("DEPLOYMENT_INTERRUPT").as_deref() == Ok("1") {
            4
        } else {
            3
        };
        for index in 0..count {
            let case = if legacy { "legacy" } else if demotion { "demotion" } else { "eviction" };
            let path = root.join(format!("{owner}-{frontend}/{case}-{index}.pb"));
            let history = History::decode(std::fs::read(&path).unwrap().as_slice()).unwrap();
            let mut registry = Registry::new();
            // Recorded limit and demotion markers must win over both default getters.
            register_scoped(&mut registry, ScopedSettings {
                limit: Arc::new(|| 100),
                signal_demotion: Arc::new(|| false),
                eviction: true,
            });
            temporal_workflow::replay(
                Arc::new(registry),
                &namespace,
                WorkflowExecution {
                    workflow_id: match (demotion, index) {
                        _ if !routing_ids.is_empty() => routing_ids.lines().nth(index).unwrap(),
                        (_, 1 | 3) if legacy => "temporal-sys-worker-deployment-version:provider:build",
                        (true, 1) => "temporal-sys-worker-deployment-version:provider:build",
                        (true, 2) => "temporal-sys-worker-deployment-version:provider:next",
                        (true, 3) => "temporal-sys-worker-deployment-version:provider:current",
                        _ => "temporal-sys-worker-deployment:provider",
                    }.into(),
                    run_id: "replay".into(),
                },
                history,
            ).await.unwrap();
            println!("replayed {}", path.display());
        }
    }
}
