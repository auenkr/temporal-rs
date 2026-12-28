//! Only the Actions harness creates this namespace and supplies its fresh ID.
use super::*;
use std::time::Duration;

#[tokio::test]
#[ignore = "requires a fresh Actions-only Go History fixture"]
async fn disposable_go_history() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    assert_eq!(
        std::env::var("DBNAME").unwrap(),
        "temporal_delete_family_eval"
    );
    let id = std::env::var("FAMILY_NAMESPACE_ID").unwrap();
    uuid::Uuid::parse_str(&id).unwrap();
    let nonce = std::env::var("FAMILY_NONCE").unwrap();
    uuid::Uuid::parse_str(&nonce).unwrap();
    let stop_file = std::path::PathBuf::from(std::env::var_os("FAMILY_STOP").unwrap());
    assert!(!stop_file.exists());
    let connection =
        Connection::new(Target::Host("127.0.0.1:7233".into()), Default::default()).unwrap();
    let mut frontend = Frontend::new(connection.clone());
    let info = frontend
        .describe_namespace(DescribeNamespaceRequest {
            namespace: EVAL_NAMESPACE.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .namespace_info
        .unwrap();
    assert_eq!(info.id, id);
    assert_eq!(info.name, EVAL_NAMESPACE);
    assert_eq!(info.description, nonce);

    let calls = Arc::new(Mutex::new(Vec::new()));
    let family = OfflineFamily::register(
        EVAL_NAMESPACE,
        Some(MockProviders {
            execution_count: 5,
            calls: calls.clone(),
        }),
    )
    .unwrap();
    let stop = CancellationToken::new();
    let mut workers = tokio::task::JoinSet::new();
    let replace = std::env::var("FAMILY_REPLACE").as_deref() == Ok("1");
    let identity = std::env::var("FAMILY_IDENTITY").unwrap();
    let successor = identity == "family-replacement";
    assert!(identity == "family-eval" || (replace && successor));
    let blocked = !successor && std::env::var("FAMILY_BLOCKED").as_deref() == Ok("1");
    for (queue, registry) in [(QUEUE, family.0), (ACTIVITIES, remote_mocks(1, blocked))] {
        let mut config = WorkerConfig::new(EVAL_NAMESPACE, queue, &identity);
        config.workflow_pollers = if queue == QUEUE { 2 } else { 0 };
        config.activity_pollers = usize::from(queue == ACTIVITIES);
        workers.spawn(worker::run(
            frontend.clone(),
            config,
            registry,
            stop.clone(),
        ));
    }
    if successor {
        std::fs::write(stop_file.with_extension("ready"), &id).unwrap();
    }
    tokio::select! {
        ended = workers.join_next() => panic!("worker stopped early: {ended:?}"),
        _ = tokio::time::sleep(Duration::from_secs(150)) => panic!("fixture timed out"),
        _ = async {
            while !stop_file.exists() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        } => {}
    }
    stop.cancel();
    while let Some(result) = workers.join_next().await {
        result.unwrap().unwrap();
    }
    connection.close();
    let mut expected = if successor {
        vec!["GetNamespaceCacheRefreshInterval"]
    } else {
        LOCAL_ACTIVITIES[..7].to_vec()
    };
    expected.extend([
        "CountExecutionsAdvVisibilityActivity",
        executions::NEXT_PAGE,
    ]);
    if blocked && !replace {
        expected.extend([
            "GetNamespaceCacheRefreshInterval",
            "CountExecutionsAdvVisibilityActivity",
            executions::NEXT_PAGE,
        ]);
    }
    if !replace || successor {
        expected.push("DeleteNamespaceActivity");
    }
    assert_eq!(*calls.lock().unwrap(), expected);
    println!("Go History verified mock-only local calls {identity} {expected:?}");
}
