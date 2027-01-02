//! Single-owner deletion fixture. Never poll a shared system queue.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use temporal_common::headers::{CallerInfo, SERVER_VERSION, caller_type, client_name};
use temporal_config::DataStore;
use temporal_namespace::Namespace;
use temporal_persistence::{
    PersistenceError,
    manager::{
        MetadataManager,
        metadata::{MISSING_INDEXED_NAMESPACE, SYSTEM_NAMESPACE_ID},
    },
    types::GetNamespaceRequest,
};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
    VisibilityManager,
};
use temporal_proto::temporal::{
    api::{common::v1::Payloads, enums::v1::NamespaceState},
    server::api::historyservice::v1::{
        DeleteWorkflowExecutionRequest, history_service_server::HistoryService,
    },
};
use temporal_worker::{
    delete_namespace::{
        self as deletion, GENERATE_DELETED_NAMESPACE_NAME, MARK_NAMESPACE_DELETED,
        RENAME_NAMESPACE,
        contract::{RECLAIM_WORKFLOW, ReclaimResourcesParams},
        executions::{self, DELETE_PAGE, NEXT_PAGE},
        parent,
        reclaim::{self, DELETE_EXECUTIONS},
    },
    global,
    per_namespace::WorkerPlan,
    runtime::RuntimeError,
};
use temporal_workflow::{
    ActivityContext, Error, Registry, value,
    worker::{self, WorkerConfig},
};

pub(super) const SCOPE: &str = "TEMPORAL_WORKER_RECLAIM_EVAL";
const SYSTEM: &str = "temporal-system";
const PARENT: &str = "temporal-sys-delete-namespace-workflow";
const COUNT: &str = "CountExecutionsAdvVisibilityActivity";
const ENSURE: &str = "EnsureNoExecutionsAdvVisibilityActivity";
const REMOVE: &str = "DeleteNamespaceActivity";

struct Runtime {
    frontend: Frontend,
    queue: String,
    registry: Arc<Registry>,
}

#[async_trait]
impl NamespaceRuntime for Runtime {
    fn components(&self, ns: &Namespace) -> Vec<&'static str> {
        if ns.name() == SYSTEM && ns.id() == SYSTEM_NAMESPACE_ID {
            vec!["reclaim"]
        } else {
            vec![]
        }
    }

    async fn run(
        &self,
        ns: Arc<Namespace>,
        _: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        if self.components(&ns).is_empty() || plan.namespace != SYSTEM {
            return Err(RuntimeError::Fatal("invalid system identity".into()));
        }
        let mut config = WorkerConfig::new(
            SYSTEM,
            &self.queue,
            &format!("rust-reclaim-{}", std::process::id()),
        );
        config.client_name = client_name::SERVER;
        config.client_version = SERVER_VERSION;
        worker::run(self.frontend.clone(), config, self.registry.clone(), stop)
            .await
            .map_err(|e| RuntimeError::Fatal(e.to_string()))
    }
}

struct Target {
    name: String,
    id: String,
    tombstone: String,
    metadata: MetadataManager,
    visibility: Arc<dyn VisibilityManager>,
    history: Arc<dyn HistoryService>,
}

fn denied() -> Error {
    Error::application("outside disposable reclaim scope", "InvalidArgument", true)
}

fn transient(e: impl ToString) -> Error {
    Error::application(e.to_string(), "Unavailable", false)
}

impl Target {
    async fn check(&self, name: &str, state: NamespaceState) -> Result<(), Error> {
        let row = self
            .metadata
            .get_namespace(&GetNamespaceRequest {
                id: self.id.clone(),
                ..Default::default()
            })
            .await
            .map_err(transient)?;
        let info = row.detail.info.as_ref().ok_or_else(denied)?;
        if row.is_global || info.name != name || info.id != self.id || info.state != state as i32 {
            return Err(denied());
        }
        Ok(())
    }

    /// Whether an earlier attempt removed the namespace and only its reply was lost. Cassandra removes
    /// the row before its index, so the index may still have to go.
    async fn is_removed(&self) -> Result<bool, Error> {
        let request = GetNamespaceRequest {
            id: self.id.clone(),
            ..Default::default()
        };
        match self.metadata.get_namespace(&request).await {
            Ok(_) => Ok(false),
            Err(PersistenceError::NamespaceNotFound(_)) => Ok(true),
            Err(PersistenceError::Unavailable(message)) if message == MISSING_INDEXED_NAMESPACE => {
                self.metadata
                    .delete_namespace(&self.id)
                    .await
                    .map_err(transient)?;
                Ok(true)
            }
            Err(e) => Err(transient(e)),
        }
    }

    async fn count(&self) -> Result<i64, Error> {
        self.visibility
            .count_workflow_executions(&CountWorkflowExecutionsRequest {
                namespace_id: self.id.clone(),
                namespace: self.tombstone.clone(),
                query: temporal_searchattribute::sadefs::query_with_any_namespace_division(""),
            })
            .await
            .map(|r| r.count)
            .map_err(transient)
    }

    async fn list(
        &self,
        args: &Value,
        field: &str,
    ) -> Result<ListWorkflowExecutionsResponse, Error> {
        let page_size = match args[field].as_i64() {
            Some(6) => 6,
            Some(1000) => 1000,
            _ => return Err(denied()),
        };
        let next_page_token = match &args["NextPageToken"] {
            Value::Null => vec![],
            Value::String(token) if page_size == 6 => {
                STANDARD.decode(token).map_err(|_| denied())?
            }
            _ => return Err(denied()),
        };
        self.visibility
            .list_workflow_executions(&ListWorkflowExecutionsRequest {
                namespace_id: self.id.clone(),
                namespace: self.tombstone.clone(),
                query: temporal_searchattribute::sadefs::query_with_any_namespace_division(""),
                page_size,
                next_page_token,
            })
            .await
            .map_err(transient)
    }

    async fn page(&self, ctx: &ActivityContext, args: &Value) -> Result<Value, Error> {
        if args["RPS"] != 100 {
            return Err(denied());
        }
        let page = self.list(args, "ListPageSize").await?;
        let multi = args["ListPageSize"] == 6;
        let mut expected: std::collections::HashSet<_> =
            (0..20).map(|i| format!("target-{i:02}")).collect();
        expected.insert("reused-job".into());
        let mut batch = Vec::new();
        for row in page.executions {
            let run = row.execution.ok_or_else(denied)?;
            if !expected.remove(&run.workflow_id) || run.run_id.is_empty() {
                return Err(denied());
            }
            batch.push(run);
        }
        // Go carries only successes forward. Never infer credit from absent rows.
        let mut success = match value::first(ctx.info.heartbeat_details.as_ref()) {
            None if ctx.info.attempt == 1 || multi => 0,
            Some(payload) if ctx.info.attempt > 1 => {
                let prior: Value = value::from_json(Some(payload)).map_err(|_| denied())?;
                prior["SuccessCount"].as_u64().ok_or_else(denied)?
            }
            _ => return Err(denied()),
        };
        if success > 21
            || (!multi && (success != expected.len() as u64 || !page.next_page_token.is_empty()))
        {
            return Err(denied());
        }
        for run in batch {
            self.check(&self.tombstone, NamespaceState::Deleted).await?;
            if multi {
                eprintln!("reclaim-request {} {}", run.workflow_id, run.run_id);
            }
            self.history
                .delete_workflow_execution(tonic::Request::new(DeleteWorkflowExecutionRequest {
                    namespace_id: self.id.clone(),
                    workflow_execution: Some(run),
                    ..Default::default()
                }))
                .await
                .map_err(transient)?;
            success += 1;
            if multi
                && !args["NextPageToken"].is_null()
                && std::env::var("EVAL_RECLAIM_PAUSE").as_deref() == Ok("before")
            {
                eprintln!("reclaim-before-heartbeat");
                std::future::pending::<()>().await;
            }
            ctx.heartbeat(Some(value::single(value::json(&json!({
                "SuccessCount": success, "ErrorCount": 0
            })))));
            if success == 1 && std::env::var("EVAL_RECLAIM_PAUSE").as_deref() == Ok("1") {
                // The harness reaps this process after observing the persisted heartbeat.
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok(json!({"SuccessCount":success,"ErrorCount":0}))
    }

    async fn activity(
        &self,
        kind: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let a = Value::Array(
            input
                .unwrap_or_default()
                .payloads
                .iter()
                .map(|p| value::from_json::<Value>(Some(p)).map_err(|_| denied()))
                .collect::<Result<Vec<_>, _>>()?,
        );
        let workflow = match kind {
            MARK_NAMESPACE_DELETED | GENERATE_DELETED_NAMESPACE_NAME | RENAME_NAMESPACE => {
                format!("{PARENT}/{}", self.name)
            }
            DELETE_PAGE | NEXT_PAGE => format!("{DELETE_EXECUTIONS}/{}", self.tombstone),
            _ => format!("{RECLAIM_WORKFLOW}/{}", self.tombstone),
        };
        if ctx.info.namespace != SYSTEM
            || ctx.info.workflow_execution.workflow_id != workflow
            || ctx.info.is_local == matches!(kind, DELETE_PAGE | ENSURE)
        {
            return Err(denied());
        }
        let reply = |v: Value| Ok(Some(value::single(value::json(&v))));
        match kind {
            MARK_NAMESPACE_DELETED if a == json!([self.name]) => {
                self.check(&self.name, NamespaceState::SoftDeleted).await?;
                deletion::mark_namespace_deleted(&self.metadata, &self.name)
                    .await
                    .map_err(transient)?;
            }
            GENERATE_DELETED_NAMESPACE_NAME if a == json!([self.id, self.name]) => {
                self.check(&self.name, NamespaceState::Deleted).await?;
                let name =
                    deletion::generate_deleted_namespace_name(&self.metadata, &self.id, &self.name)
                        .await
                        .map_err(transient)?;
                if name != self.tombstone {
                    return Err(denied());
                }
                return reply(json!(name));
            }
            RENAME_NAMESPACE if a == json!([self.id, self.name, self.tombstone]) => {
                self.check(&self.name, NamespaceState::Deleted).await?;
                deletion::rename_namespace(
                    &self.metadata,
                    None,
                    &self.id,
                    &self.name,
                    &self.tombstone,
                )
                .await
                .map_err(transient)?;
            }
            NEXT_PAGE | DELETE_PAGE
                if a[0]["NamespaceID"] == self.id && a[0]["Namespace"] == self.tombstone =>
            {
                self.check(&self.tombstone, NamespaceState::Deleted).await?;
                if kind == DELETE_PAGE {
                    return reply(self.page(&ctx, &a[0]).await?);
                }
                let page = self.list(&a[0], "PageSize").await?;
                if !page.next_page_token.is_empty() {
                    return Ok(Some(value::single(temporal_common::payload::from_bytes(
                        page.next_page_token,
                    ))));
                }
            }
            COUNT | ENSURE | REMOVE if a[0] == self.id && a[1] == self.tombstone => {
                if kind == REMOVE && self.is_removed().await? {
                    return Ok(None);
                }
                self.check(&self.tombstone, NamespaceState::Deleted).await?;
                let count = self.count().await?;
                if kind == COUNT {
                    if count != 21 {
                        return Err(transient("waiting for fixture visibility"));
                    }
                    return reply(json!(count));
                }
                if count != 0 {
                    return Err(transient("waiting for empty visibility"));
                }
                if kind == REMOVE {
                    self.metadata
                        .delete_namespace(&self.id)
                        .await
                        .map_err(transient)?;
                }
            }
            _ => return Err(denied()),
        }
        Ok(None)
    }
}

/// Whether this is the local PostgreSQL or Cassandra of the evals, with the given database or keyspace.
/// The startup refuses Cassandra for visibility.
fn is_disposable(store: &DataStore, database: &str) -> bool {
    if store.elasticsearch.is_some() || store.custom_data_store_config.is_some() {
        return false;
    }
    match (&store.sql, &store.cassandra) {
        (Some(sql), None) => {
            scanner_target::isolated_endpoint(sql)
                && sql.plugin_name == "postgres12"
                && sql.connect_addr == "127.0.0.1:5432"
                && sql.database_name == database
                && sql.password_command.is_none()
                && !sql.tls.as_ref().is_some_and(|tls| tls.enabled)
        }
        (None, Some(cassandra)) => {
            cassandra.hosts == "127.0.0.1"
                && cassandra.port == 9042
                && cassandra.keyspace == database
                && cassandra.user.is_empty()
                && !cassandra.tls.as_ref().is_some_and(|tls| tls.enabled)
        }
        _ => false,
    }
}

pub(super) async fn build(shared: &Shared, scope: &str) -> Result<Box<dyn Service>, String> {
    let (name, id) = scope.split_once('/').ok_or("expected namespace/id")?;
    let canonical =
        |s: &str| uuid::Uuid::parse_str(s).is_ok_and(|u| u.to_string() == s && !u.is_nil());
    let p = &shared.config.persistence;
    if !name.strip_prefix("evals-").is_some_and(canonical)
        || !canonical(id)
        || id == SYSTEM_NAMESPACE_ID
        || std::env::var("GITHUB_ACTIONS").as_deref() != Ok("true")
        || std::env::vars_os()
            .any(|(k, _)| k.to_string_lossy().starts_with("TEMPORAL_WORKER_") && k != SCOPE)
        || !p.secondary_visibility_store.is_empty()
        || shared.cluster.is_global_namespace_enabled()
    {
        return Err("invalid isolated reclamation environment".into());
    }
    for (key, db) in [
        (&p.default_store, "temporal_worker_eval"),
        (&p.visibility_store, "temporal_worker_eval_visibility"),
    ] {
        let store = p.data_stores.get(key).ok_or("missing store")?;
        if !is_disposable(store, db) {
            return Err("expected disposable worker databases".into());
        }
    }
    let target = Arc::new(Target {
        name: name.into(),
        id: id.into(),
        tombstone: format!("{name}-deleted-{}", &id[..5]),
        metadata: shared
            .persistence
            .metadata_manager()
            .map_err(|e| e.to_string())?,
        visibility: schedule_invariants::store(
            p,
            &shared.dynamic_config,
            shared.namespaces.clone(),
            shared.metrics.clone(),
        )
        .await?,
        history: shared.clients.history(),
    });
    if target
        .check(name, NamespaceState::SoftDeleted)
        .await
        .is_err()
    {
        target
            .check(&target.tombstone, NamespaceState::Deleted)
            .await
            .map_err(|_| "invalid reclaim identity")?;
    }
    let queue = format!("evals-reclaim-{name}");
    let mut registry = Registry::new();
    registry.run_activities_as(CallerInfo::new("", caller_type::BACKGROUND_HIGH, ""));
    global::register_namespace_lookup(
        &mut registry,
        target.metadata.clone(),
        shared.cluster.current_cluster_name().to_owned(),
    );
    global::register_cache_refresh_interval(&mut registry, &shared.dynamic_config);
    global::register_protected_namespaces(&mut registry, &shared.dynamic_config);
    global::register_nexus_validation(
        &mut registry,
        &shared.dynamic_config,
        Arc::new(
            shared
                .persistence
                .nexus_endpoint_manager()
                .map_err(|e| e.to_string())?,
        ),
    );
    for kind in [PARENT, RECLAIM_WORKFLOW, DELETE_EXECUTIONS] {
        let target = target.clone();
        let queue = queue.clone();
        registry.workflow(kind, move |ctx, input| {
            let target = target.clone();
            let queue = queue.clone();
            async move {
                let info = ctx.info();
                let suffix = if kind == PARENT {
                    &target.name
                } else {
                    &target.tombstone
                };
                if info.namespace != SYSTEM
                    || info.task_queue != queue
                    || info.execution.workflow_id != format!("{kind}/{suffix}")
                {
                    return Err(denied().into());
                }
                let payload = value::first(input.as_ref());
                if kind == PARENT {
                    let params: parent::DeleteNamespaceParams =
                        value::from_json(payload).map_err(|_| denied())?;
                    if params.namespace != target.name || !params.namespace_id.is_empty() {
                        return Err(denied().into());
                    }
                    let result = parent::delete_namespace(&ctx, params).await?;
                    return Ok(Some(value::single(value::json(&result))));
                }
                let params: ReclaimResourcesParams =
                    value::from_json(payload).map_err(|_| denied())?;
                if params.namespace_id != target.id || params.namespace != target.tombstone {
                    return Err(denied().into());
                }
                if kind == DELETE_EXECUTIONS {
                    return executions::run(&ctx, params).await;
                }
                let result = reclaim::run(&ctx, params).await?;
                Ok(Some(value::single(value::json(&result))))
            }
        });
    }
    for kind in [
        MARK_NAMESPACE_DELETED,
        GENERATE_DELETED_NAMESPACE_NAME,
        RENAME_NAMESPACE,
        COUNT,
        NEXT_PAGE,
        DELETE_PAGE,
        ENSURE,
        REMOVE,
    ] {
        let target = target.clone();
        registry.activity(kind, move |ctx, input| {
            let target = target.clone();
            async move { target.activity(kind, ctx, input).await }
        });
    }
    namespace_service(
        shared,
        format!("rust-reclaim-{}", std::process::id()),
        Arc::new(Runtime {
            frontend: Frontend::new(shared.rpc.local_frontend()),
            queue,
            registry: Arc::new(registry),
        }),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_config::{Cassandra, Sql, Tls};

    #[test]
    fn only_local_stores_of_the_evals_are_disposable() {
        const NAME: &str = "temporal_worker_eval";
        let sql = Sql {
            plugin_name: "postgres12".into(),
            database_name: NAME.into(),
            connect_protocol: "tcp".into(),
            connect_addr: "127.0.0.1:5432".into(),
            ..Default::default()
        };
        let cassandra = Cassandra {
            hosts: "127.0.0.1".into(),
            port: 9042,
            keyspace: NAME.into(),
            ..Default::default()
        };
        let store = |sql: Option<&Sql>, cassandra: Option<&Cassandra>| DataStore {
            sql: sql.cloned(),
            cassandra: cassandra.cloned(),
            ..Default::default()
        };
        assert!(is_disposable(&store(Some(&sql), None), NAME));
        assert!(is_disposable(&store(None, Some(&cassandra)), NAME));
        assert!(!is_disposable(&store(Some(&sql), Some(&cassandra)), NAME));
        assert!(!is_disposable(&store(None, None), NAME));
        assert!(!is_disposable(&store(Some(&sql), None), "temporal"));

        let changes: [fn(&mut Cassandra); 5] = [
            |c| c.hosts = "127.0.0.1,10.0.0.1".into(),
            |c| c.port = 9142,
            |c| c.keyspace = "temporal".into(),
            |c| c.user = "temporal".into(),
            |c| {
                c.tls = Some(Tls {
                    enabled: true,
                    ..Default::default()
                })
            },
        ];
        for change in changes {
            let mut other = cassandra.clone();
            change(&mut other);
            assert!(!is_disposable(&store(None, Some(&other)), NAME));
        }
    }
}
