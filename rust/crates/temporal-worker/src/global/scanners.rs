//! Optional scanner queues for isolated global workers. No default implementations.
use super::*;
use crate::scanner::{
    executions,
    family::{self, BuildIdInput, Scan},
};
use temporal_workflow::{ActivityContext, Error, value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scanner {
    Executions,
    BuildId,
    OverdueNextAction,
    StuckOpen,
    UnknownState,
}

impl Scanner {
    pub fn spec(self) -> Scan {
        match self {
            Self::Executions => Scan {
                workflow: executions::WORKFLOW_TYPE,
                activity: executions::ACTIVITY,
                queue: executions::TASK_QUEUE,
            },
            Self::BuildId => family::BUILD_ID,
            Self::OverdueNextAction => family::INVARIANTS[0],
            Self::StuckOpen => family::INVARIANTS[1],
            Self::UnknownState => family::INVARIANTS[2],
        }
    }
}

impl Global {
    /// Bind a scheduled execution scan only with an explicit non-SQL activity.
    /// Manual SQL inventory scans use bind_scanner and never install a starter.
    pub fn bind_scheduled_executions<F>(
        &mut self,
        persistence: &temporal_config::Persistence,
        frontend: Arc<dyn WorkflowService>,
        activity: impl Fn(ActivityContext) -> F + Send + Sync + 'static,
    ) -> Result<bool, String>
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        check_namespace(&self.namespace)?;
        if !keys::EXECUTIONS_SCANNER_ENABLED.get(&self.config).get()
            || persistence.default_store_type() == "sql"
        {
            return Ok(false);
        }
        let store = persistence.data_stores.get(&persistence.default_store);
        if persistence.default_store.is_empty()
            || !store.is_some_and(|s| {
                s.elasticsearch.is_none()
                    && (s.cassandra.is_some() ^ s.custom_data_store_config.is_some())
            })
        {
            return Err("missing or ambiguous execution store".into());
        }
        self.bind_scanner(Scanner::Executions, move |ctx, _| activity(ctx))?;
        self.executions_starter = Some(frontend);
        Ok(true)
    }

    /// A queue becomes available only together with its activity dependency.
    /// This does not start scanner workflows or install any storage clients.
    pub fn bind_scanner<F>(
        &mut self,
        kind: Scanner,
        activity: impl Fn(ActivityContext, Option<BuildIdInput>) -> F + Send + Sync + 'static,
    ) -> Result<(), String>
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        check_namespace(&self.namespace)?;
        let spec = kind.spec();
        if self.bound_scanners.contains_key(spec.queue) {
            return Err(format!("scanner already bound: {}", spec.queue));
        }
        let mut registry = Registry::new();
        match kind {
            Scanner::Executions => executions::register_workflow(&mut registry),
            Scanner::BuildId => family::register_build_id(&mut registry),
            _ => family::register_invariant(&mut registry, spec),
        }
        let activity = Arc::new(activity);
        registry.activity(spec.activity, move |ctx, input| {
            let activity = activity.clone();
            async move {
                let args = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice());
                let decoded = match (kind, args) {
                    (Scanner::BuildId, [arg]) => Some(
                        value::from_json(Some(arg))
                            .map_err(|e| Error::application(e.0, "InvalidInput", true))?,
                    ),
                    (Scanner::BuildId, _) => {
                        return Err(Error::application(
                            "expected build ID input",
                            "InvalidInput",
                            true,
                        ));
                    }
                    (_, []) => None,
                    _ => {
                        return Err(Error::application(
                            "unexpected scanner input",
                            "InvalidInput",
                            true,
                        ));
                    }
                };
                activity(ctx, decoded).await?;
                Ok(None)
            }
        });
        registry.run_activities_as(scanner::activity_caller());
        self.bound_scanners.insert(spec.queue, registry);
        Ok(())
    }

    /// The same paired registrations used by the isolated worker's queue loop.
    pub fn bound_scanners(&self) -> impl Iterator<Item = (&'static str, Registry)> + '_ {
        self.bound_scanners
            .iter()
            .map(|(&queue, registry)| (queue, registry.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
    use temporal_rpc::client::{Connection, Options, Target};

    struct Offline;
    #[tonic::async_trait]
    impl HistoryService for Offline {}
    #[tonic::async_trait]
    impl WorkflowService for Offline {}

    fn fixture(config: Arc<Collection>) -> Global {
        Global::isolated(
            "evals-scanner-queues".into(),
            "127.0.0.1:7239",
            Frontend::new(
                Connection::new(Target::Host("127.0.0.1:1".into()), Options::default()).unwrap(),
            ),
            config.clone(),
            Handler::noop(),
            Arc::new(Dlq {
                history: Arc::new(Offline),
                admin: Arc::new(|_| panic!("no admin")),
            }),
            parent_close::Forwarding::new("fixture".into(), config, |_| panic!("no forwarding")),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn scheduled_executions_require_enabled_non_sql_and_exclusive_binding() {
        use temporal_config::{DataStore, Persistence};
        use temporal_dynamicconfig::{StaticClient, yaml_loader};
        let loaded = yaml_loader::load("worker.executionsscannerenabled:\n  - value: true\n");
        assert!(loaded.errors.is_empty());
        let config = Collection::new(Arc::new(StaticClient::new(loaded.values)));
        let mut persistence = Persistence {
            default_store: "primary".into(),
            ..Default::default()
        };
        let bind = |global: &mut Global, p: &Persistence| {
            global.bind_scheduled_executions(p, Arc::new(Offline), |_| async { panic!() })
        };
        let mut global = fixture(config.clone());
        assert!(bind(&mut global, &persistence).is_err());
        persistence.data_stores.insert(
            "primary".into(),
            DataStore {
                sql: Some(Default::default()),
                ..Default::default()
            },
        );
        assert!(!bind(&mut global, &persistence).unwrap());
        assert!(global.executions_starter.is_none());
        assert!(global.bound_scanners.is_empty());
        let store = persistence.data_stores.get_mut("primary").unwrap();
        store.sql = None;
        store.cassandra = Some(Default::default());
        let mut disabled = fixture(Collection::noop());
        assert!(!bind(&mut disabled, &persistence).unwrap());
        assert!(disabled.executions_starter.is_none());
        assert!(disabled.bound_scanners.is_empty());
        assert!(bind(&mut global, &persistence).unwrap());
        let starter = global.executions_starter.clone().unwrap();
        assert!(bind(&mut global, &persistence).is_err());
        let current = global.executions_starter.as_ref().unwrap();
        assert!(Arc::ptr_eq(&starter, current));
        assert_eq!(global.bound_scanners().count(), 1);
        assert!(global.bound_scanners.contains_key(executions::TASK_QUEUE));
        let mut manual = fixture(config);
        manual
            .bind_scanner(Scanner::Executions, |_, _| async { panic!() })
            .unwrap();
        assert!(bind(&mut manual, &persistence).is_err());
        assert!(manual.executions_starter.is_none());
    }

    #[tokio::test]
    async fn only_bound_queues_enter_the_service_loop() {
        let mut global = fixture(Collection::noop());
        let baseline = global.queues(false).len();
        assert_eq!(baseline, 2);
        for (i, kind) in [
            Scanner::Executions,
            Scanner::BuildId,
            Scanner::OverdueNextAction,
            Scanner::StuckOpen,
            Scanner::UnknownState,
        ]
        .into_iter()
        .enumerate()
        {
            global
                .bind_scanner(kind, |_, _| async { panic!("no dispatch") })
                .unwrap();
            let queues = global.queues(false);
            assert_eq!(queues.len(), baseline + i + 1);
            let name = kind.spec().queue;
            assert_eq!(queues.iter().filter(|(q, _)| *q == name).count(), 1);
            let opts = global.options(name, "fixture");
            assert_eq!(opts.task_queue, name);
            assert_eq!(opts.namespace, "evals-scanner-queues");
            assert_eq!(
                opts.max_heartbeat_throttle_interval,
                std::time::Duration::from_secs(1)
            );
        }
    }
}
