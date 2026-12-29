use std::{env, fs::OpenOptions, io::Write, sync::Arc, time::Duration};
use temporal_config::Sql;
use temporal_persistence::{
    manager::{Call, Calls, Interceptor, MetadataManager},
    sql::SqlFactory,
    store::DataStoreFactory,
};
use temporal_rpc::client::{Connection, Options, Target};
use temporal_worker::{
    delete_namespace::{
        MARK_NAMESPACE_DELETED,
        validation::{CHECK_NEXUS, CHECK_PROTECTED, validate_and_mark, validate_protected},
    },
    global::register_namespace_lookup,
};
use temporal_workflow::{Error, Registry, value, worker};
use tokio_util::sync::CancellationToken;

fn record(label: &str) {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(env::var_os("LOOKUP_CALLS").unwrap())
        .unwrap();
    writeln!(file, "{label}").unwrap();
}

struct LookupOnly;

impl Interceptor for LookupOnly {
    fn admit(&self, call: &Call<'_>) -> temporal_persistence::Result<()> {
        assert_eq!(call.operation, "GetNamespace");
        record("lookup");
        Ok(())
    }
}

#[tokio::test]
#[ignore = "isolated PostgreSQL Actions worker controlled by TestLookupReplay"]
async fn produce_lookup_history() {
    assert_eq!(env::var("GITHUB_ACTIONS").unwrap(), "true");
    assert_eq!(env::var("DBNAME").unwrap(), "worker_replay");
    let namespace = env::var("LOOKUP_NAMESPACE").unwrap();
    assert!(namespace.starts_with("evals-"));
    let mode = env::var("LOOKUP_MODE").unwrap();
    assert!(matches!(mode.as_str(), "id" | "name" | "protected"));
    let queue = format!("evals-lookup-{mode}");
    let sql = Sql {
        plugin_name: "postgres12".into(),
        database_name: "worker_replay".into(),
        connect_addr: "127.0.0.1:5432".into(),
        connect_protocol: "tcp".into(),
        user: "temporal".into(),
        password: "temporal".into(),
        max_conns: 3,
        max_idle_conns: 1,
        ..Default::default()
    };
    let factory = SqlFactory::new(&sql, "active").await.unwrap();
    let calls = Calls::new(Default::default(), Some(Arc::new(LookupOnly)));
    let store = factory.new_metadata_store().unwrap();
    let manager = MetadataManager::new(store, calls, "active".into());
    let mut registry = Registry::new();
    register_namespace_lookup(&mut registry, manager, "active".into());
    registry.workflow("LookupReplayProbe", |ctx, input| async move {
        let args = input.unwrap().payloads;
        let id: String = value::from_json(args.first()).unwrap();
        let name: String = value::from_json(args.get(1)).unwrap();
        let error = validate_and_mark(&ctx, &id, &name).await.unwrap_err();
        let app = error.application_info().unwrap();
        assert!(app.non_retryable);
        Ok(Some(value::single(value::json(&app.r#type))))
    });
    for activity in [CHECK_PROTECTED, CHECK_NEXUS, MARK_NAMESPACE_DELETED] {
        let expected = namespace.clone();
        let protected = mode == "protected";
        registry.activity(activity, move |context, input| {
            let expected = expected.clone();
            async move {
                assert!(context.info.is_local);
                let args = input.unwrap().payloads;
                let name: String = value::from_json(args.last()).unwrap();
                assert_eq!(name, expected);
                if activity == CHECK_PROTECTED && env::var("LOOKUP_BLOCK").as_deref() == Ok("1") {
                    record("blocked");
                    std::future::pending::<()>().await;
                }
                record(activity);
                if activity == CHECK_NEXUS {
                    let id: String = value::from_json(args.first()).unwrap();
                    assert_eq!(id, env::var("LOOKUP_ID").unwrap());
                    return Ok(None);
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
                if activity == MARK_NAMESPACE_DELETED {
                    return Err(Error::application("stop before mutation", "Boundary", true));
                }
                if protected {
                    validate_protected(&name, &[expected])?;
                }
                Ok(None)
            }
        });
    }
    let target = Target::Host("127.0.0.1:7233".into());
    let frontend = worker::Frontend::new(Connection::new(target, Options::default()).unwrap());
    let identity = format!("rust-lookup-{}", std::process::id());
    let config = worker::WorkerConfig::new(&namespace, &queue, &identity);
    worker::run(
        frontend,
        config,
        Arc::new(registry),
        CancellationToken::new(),
    )
    .await
    .unwrap();
}
