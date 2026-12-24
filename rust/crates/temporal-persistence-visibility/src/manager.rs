use std::{collections::BTreeMap, sync::Arc, time::Instant};

use async_trait::async_trait;
use chrono::Utc;
use temporal_common::{
    error::ServiceError,
    farm,
    go::Duration,
    headers::{caller_type, current_caller},
    metrics::{Handler, defs, tags},
    payload,
    quotas::{
        DynamicRateLimiter, ForRequests, OPERATOR_PRIORITY, PriorityRateLimiter, Request,
        RequestRateLimiter,
    },
    timestamp::to_proto_duration,
};
use temporal_dynamicconfig::{Global, Property};
use temporal_persistence::{PersistenceError, Result, time};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
    DeleteWorkflowExecutionRequest, GetWorkflowExecutionRequest, ListWorkflowExecutionsRequest,
    ListWorkflowExecutionsResponse, RecordWorkflowExecutionClosedRequest,
    RecordWorkflowExecutionStartedRequest, UpsertWorkflowExecutionRequest, VisibilityManager,
    VisibilityRequestBase,
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payload, SearchAttributes, WorkflowExecution, WorkflowType},
        enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope, WorkflowExecutionStatus},
        workflow::v1::WorkflowExecutionInfo,
        workflowservice::v1::count_workflow_executions_response,
    },
    server::api::{
        adminservice::v1::{
            CountExecutionsRequest, CountExecutionsResponse, ListExecutionsRequest,
            ListExecutionsResponse, VisibilityExecutionInfo as AdminExecutionInfo,
            count_executions_response,
        },
        chasm::v1::VisibilityExecutionInfo as ChasmExecutionInfo,
        enums::v1::WorkflowExecutionState,
        visibilityservice::v1::{
            CountChasmExecutionsRequest, CountChasmExecutionsResponse, ListChasmExecutionsRequest,
            ListChasmExecutionsResponse, count_chasm_executions_response,
        },
    },
};
use temporal_searchattribute::{
    MapperProvider, TypeMap, Value, VisibilityStore, alias_fields, encode_value, sadefs,
};

use crate::{
    ManagerConfig, ManagerParams, from_service_error, memo,
    query::{ChasmMapper, UNSPECIFIED_ARCHETYPE_ID},
    store::{ChasmRegistry, Closed, Division, ExecutionInfo, Namespaces, Query, Record, Store},
};

/// The visibility manager for one store. It converts messages, limits the rate of requests, and
/// records metrics.
///
/// Go also adds the time of writes to the persistence latency of the history task that causes them.
/// There is no such counter here yet.
pub struct Manager {
    store: Arc<dyn Store>,
    mappers: Arc<dyn MapperProvider>,
    namespaces: Arc<dyn Namespaces>,
    chasm: Arc<dyn ChasmRegistry>,
    reads: PriorityRateLimiter,
    writes: PriorityRateLimiter,
    metrics: Handler,
    slow_query_threshold: Property<Duration, Global>,
}

impl Manager {
    pub fn new(store: Arc<dyn Store>, params: &ManagerParams, config: &ManagerConfig) -> Self {
        let limiter = |max_qps| rate_limiter(max_qps, &config.operator_rps_ratio);
        Self {
            mappers: params.attributes.mappers.clone(),
            namespaces: params.namespaces.clone(),
            chasm: params.chasm.clone(),
            reads: limiter(&config.max_read_qps),
            writes: limiter(&config.max_write_qps),
            metrics: params.metrics.with_tags(&[
                tags::visibility_plugin_name(store.name()),
                tags::visibility_index_name(store.index_name()),
            ]),
            slow_query_threshold: config.slow_query_threshold.clone(),
            store,
        }
    }

    async fn write(
        &self,
        operation: &'static str,
        future: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let call = Observation::start(&self.metrics, operation);
        let result = match admit(&self.writes, operation) {
            Ok(()) => future.await,
            Err(e) => Err(e),
        };
        call.finish(result.as_ref().err());
        result
    }

    async fn read<T>(
        &self,
        operation: &'static str,
        namespace: &str,
        query: &str,
        future: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let call = Observation::start(&self.metrics, operation);
        let result = match admit(&self.reads, operation) {
            Ok(()) => future.await,
            Err(e) => Err(e),
        };
        let elapsed = call.elapsed();
        if elapsed > self.slow_query_threshold.get() {
            tracing::warn!(
                operation,
                duration = %elapsed,
                visibility_query = query,
                namespace,
                "visibility operation latency exceeded threshold"
            );
        }
        call.finish(result.as_ref().err());
        result
    }

    fn chasm_mapper(&self, archetype_id: u32) -> Result<Arc<dyn ChasmMapper>> {
        self.chasm.mapper(archetype_id).ok_or_else(|| {
            PersistenceError::InvalidArgument(format!("unknown archetype ID: {archetype_id}"))
        })
    }

    async fn admin_query(
        &self,
        operation: &'static str,
        namespace: &str,
        query: &str,
    ) -> Result<Query> {
        let namespace_id = match namespace {
            "" => String::new(),
            name => self.namespaces.id(name).await.map_err(from_service_error)?,
        };
        Ok(Query {
            operation,
            namespace_id,
            namespace: namespace.to_owned(),
            division: Division::All,
            query: query.to_owned(),
        })
    }

    async fn alias(&self, attributes: Fields, namespace: &str) -> Result<Option<SearchAttributes>> {
        let attributes = SearchAttributes {
            indexed_fields: attributes,
        };
        alias_fields(&*self.mappers, Some(attributes), namespace)
            .await
            .map_err(from_service_error)
    }

    async fn workflow_info(
        &self,
        mut info: ExecutionInfo,
        namespace: &str,
    ) -> Result<WorkflowExecutionInfo> {
        let (memo, _) = memos(&info)?;
        let (custom, _) = split_attributes(info.search_attributes.take());
        let closed = !matches!(
            WorkflowExecutionStatus::try_from(info.status),
            Ok(WorkflowExecutionStatus::Running | WorkflowExecutionStatus::Paused)
        );
        let mut result = WorkflowExecutionInfo {
            search_attributes: self.alias(custom, namespace).await?,
            memo,
            execution: Some(WorkflowExecution {
                workflow_id: info.workflow_id,
                run_id: info.run_id,
            }),
            r#type: Some(WorkflowType {
                name: info.type_name,
            }),
            start_time: Some(time::to_proto(info.start_time)),
            // Servers before 1.11 wrote the epoch if there was no backoff.
            execution_time: Some(time::to_proto(if info.execution_time > time::epoch() {
                info.execution_time
            } else {
                info.start_time
            })),
            task_queue: info.task_queue,
            status: info.status,
            root_execution: Some(WorkflowExecution {
                workflow_id: info.root_workflow_id,
                run_id: info.root_run_id,
            }),
            parent_execution: (!info.parent_workflow_id.is_empty()).then_some(WorkflowExecution {
                workflow_id: info.parent_workflow_id,
                run_id: info.parent_run_id,
            }),
            ..Default::default()
        };
        if closed {
            result.close_time = Some(time::to_proto(info.close_time));
            result.execution_duration = Some(to_proto_duration(info.execution_duration));
            result.history_length = info.history_length;
            result.history_size_bytes = info.history_size_bytes;
            result.state_transition_count = info.state_transition_count;
        }
        Ok(result)
    }

    async fn chasm_info(
        &self,
        mut info: ExecutionInfo,
        mapper: &dyn ChasmMapper,
        namespace: &str,
    ) -> Result<ChasmExecutionInfo> {
        let (memo, chasm_memo) = memos(&info)?;
        let (custom, chasm) = split_attributes(info.search_attributes.take());
        // Attributes that are not registered have no alias.
        let mut chasm: Fields = chasm
            .into_iter()
            .filter_map(|(field, value)| Some((mapper.alias(&field)?, value)))
            .collect();
        for (field, value_type) in mapper.overridden_system_fields() {
            if let Some(value) = system_override(&info, field) {
                let encoded = encode_value(Some(&value), *value_type)
                    .map_err(|e| PersistenceError::Internal(e.to_string()))?;
                chasm.insert(field.clone(), encoded);
            }
        }
        Ok(ChasmExecutionInfo {
            custom_search_attributes: self.alias(custom, namespace).await?,
            chasm_search_attributes: Some(SearchAttributes {
                indexed_fields: chasm,
            }),
            memo,
            chasm_memo,
            business_id: info.workflow_id,
            run_id: info.run_id,
            start_time: Some(time::to_proto(info.start_time)),
            close_time: Some(time::to_proto(info.close_time)),
            history_length: info.history_length,
            history_size_bytes: info.history_size_bytes,
            state_transition_count: info.state_transition_count,
        })
    }

    async fn admin_info(&self, info: ExecutionInfo) -> AdminExecutionInfo {
        let namespace = match self.namespaces.name(&info.namespace_id).await {
            Ok(name) => name,
            Err(e) => {
                // It may have been deleted.
                tracing::warn!(
                    wf_namespace_id = %info.namespace_id,
                    error = %e,
                    "failed to get namespace by ID"
                );
                String::new()
            }
        };
        let mut result = AdminExecutionInfo {
            namespace,
            archetype_id: archetype_id(&info).unwrap_or_else(workflow_archetype_id),
            namespace_id: info.namespace_id,
            business_id: info.workflow_id,
            run_id: info.run_id,
            state: state(info.status).into(),
            start_time: Some(time::to_proto(info.start_time)),
            ..Default::default()
        };
        if info.status != WorkflowExecutionStatus::Running as i32 {
            result.close_time = Some(time::to_proto(info.close_time));
            result.execution_duration = Some(to_proto_duration(info.execution_duration));
            result.history_length = info.history_length;
            result.history_size_bytes = info.history_size_bytes;
            result.state_transition_count = info.state_transition_count;
        }
        result
    }
}

type Fields = BTreeMap<String, Payload>;

fn rate_limiter(
    max_qps: &Property<i64, Global>,
    operator_ratio: &Property<f64, Global>,
) -> PriorityRateLimiter {
    const OTHERS: i32 = OPERATOR_PRIORITY + 1;
    let (operator_qps, ratio) = (max_qps.clone(), operator_ratio.clone());
    let operator = DynamicRateLimiter::outgoing(move || operator_qps.get() as f64 * ratio.get());
    let max_qps = max_qps.clone();
    let others = DynamicRateLimiter::outgoing(move || max_qps.get() as f64);
    let limiters: [(i32, Arc<dyn RequestRateLimiter>); 2] = [
        (OPERATOR_PRIORITY, Arc::new(ForRequests(operator))),
        (OTHERS, Arc::new(ForRequests(others))),
    ];
    PriorityRateLimiter::new(
        |request| match request.caller_type.as_str() {
            caller_type::OPERATOR => OPERATOR_PRIORITY,
            _ => OTHERS,
        },
        limiters.into(),
    )
}

fn admit(limiter: &PriorityRateLimiter, operation: &str) -> Result<()> {
    let caller = current_caller();
    let request = Request {
        api: operation.to_owned(),
        tokens: 1,
        caller: caller.name,
        caller_type: caller.kind,
        caller_segment: -1,
        initiation: caller.origin,
    };
    if limiter.allow(Utc::now(), &request) {
        return Ok(());
    }
    Err(PersistenceError::ResourceExhausted {
        cause: ResourceExhaustedCause::PersistenceLimit,
        scope: ResourceExhaustedScope::System,
        msg: "System Persistence Max QPS Reached.".into(),
    })
}

/// Records the metrics of a call, also if the caller gives up and drops the future.
struct Observation {
    metrics: Handler,
    start: Instant,
    finished: bool,
}

impl Observation {
    fn start(metrics: &Handler, operation: &str) -> Self {
        let metrics = metrics.with_tags(&[tags::operation(operation)]);
        defs::VISIBILITY_PERSISTENCE_REQUESTS
            .with(&metrics)
            .record(1);
        Self {
            metrics,
            start: Instant::now(),
            finished: false,
        }
    }

    fn elapsed(&self) -> Duration {
        self.start.elapsed().into()
    }

    fn finish(mut self, error: Option<&PersistenceError>) {
        self.finished = true;
        self.record(error);
    }

    fn record(&self, error: Option<&PersistenceError>) {
        defs::VISIBILITY_PERSISTENCE_LATENCY
            .with(&self.metrics)
            .record(self.elapsed());
        let Some(error) = error else {
            return;
        };
        defs::VISIBILITY_PERSISTENCE_ERROR_WITH_TYPE
            .with(&self.metrics)
            .record_with(1, &[tags::service_error_type(error.go_type_name())]);
        use PersistenceError as E;
        match error {
            E::InvalidArgument(_) | E::Timeout(_) | E::ConditionFailed(_) | E::NotFound(_) => {}
            E::ResourceExhausted { cause, scope, .. } => {
                let tags = [
                    tags::resource_exhausted_cause(*cause),
                    tags::resource_exhausted_scope(*scope),
                ];
                defs::VISIBILITY_PERSISTENCE_RESOURCE_EXHAUSTED
                    .with(&self.metrics)
                    .record_with(1, &tags);
            }
            e => {
                tracing::error!(error = %e, "Operation failed with an error.");
                defs::VISIBILITY_PERSISTENCE_FAILURES
                    .with(&self.metrics)
                    .record(1);
            }
        }
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.finished {
            self.record(Some(&PersistenceError::cancelled()));
        }
    }
}

fn record(base: &VisibilityRequestBase) -> Record {
    let search_attributes = base
        .search_attributes
        .as_ref()
        .filter(|attributes| !attributes.indexed_fields.is_empty())
        .map(|attributes| SearchAttributes {
            // Validation can be configured to let system attributes pass.
            indexed_fields: attributes
                .indexed_fields
                .iter()
                .filter(|(name, _)| !sadefs::is_system(name))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        });
    let parent = base.parent_execution.as_ref();
    let root = base.root_execution.clone().unwrap_or_default();
    Record {
        namespace_id: base.namespace_id.clone(),
        workflow_id: base.execution.workflow_id.clone(),
        run_id: base.execution.run_id.clone(),
        workflow_type_name: base.workflow_type_name.clone(),
        start_time: base.start_time,
        create_time: base.create_time,
        status: base.status,
        execution_time: base.execution_time,
        task_id: base.task_id,
        shard_id: base.shard_id,
        memo: memo::serialize(base.memo.as_ref()),
        task_queue: base.task_queue.clone(),
        search_attributes,
        parent_workflow_id: parent.map(|p| p.workflow_id.clone()),
        parent_run_id: parent.map(|p| p.run_id.clone()),
        root_workflow_id: root.workflow_id,
        root_run_id: root.run_id,
    }
}

/// Returns those of the user and those of the CHASM component.
fn split_attributes(attributes: Option<SearchAttributes>) -> (Fields, Fields) {
    attributes
        .unwrap_or_default()
        .indexed_fields
        .into_iter()
        .partition(|(name, _)| !sadefs::is_chasm_search_attribute(name))
}

/// Returns the memo of the user and that of the CHASM component.
fn memos(info: &ExecutionInfo) -> Result<(Option<Memo>, Option<Payload>)> {
    let memo = memo::deserialize(&info.memo)?;
    match archetype_id(info) {
        Some(_) => memo::split(memo),
        None => Ok((Some(memo), None)),
    }
}

/// `None` for workflows, also for those in a namespace division with a name.
fn archetype_id(info: &ExecutionInfo) -> Option<u32> {
    let division = info
        .search_attributes
        .as_ref()?
        .indexed_fields
        .get(sadefs::TEMPORAL_NAMESPACE_DIVISION)?;
    let division: String = payload::decode(division).ok()?;
    let id: i64 = division.parse().ok()?;
    // Go truncates the number as well.
    Some(id as u32).filter(|id| *id != UNSPECIFIED_ARCHETYPE_ID)
}

fn workflow_archetype_id() -> u32 {
    farm::fingerprint32(b"workflow.workflow")
}

/// The value of a system field that a CHASM component can fill.
fn system_override(info: &ExecutionInfo, field: &str) -> Option<Value> {
    let text = |text: &String| Some(Value::String(text.clone()));
    match field {
        sadefs::WORKFLOW_TYPE => text(&info.type_name),
        sadefs::EXECUTION_TIME => Some(info.execution_time.into()),
        sadefs::TASK_QUEUE => text(&info.task_queue),
        sadefs::PARENT_WORKFLOW_ID => text(&info.parent_workflow_id),
        sadefs::PARENT_RUN_ID => text(&info.parent_run_id),
        sadefs::ROOT_WORKFLOW_ID => text(&info.root_workflow_id),
        sadefs::ROOT_RUN_ID => text(&info.root_run_id),
        _ => None,
    }
}

/// The status does not tell all states apart.
fn state(status: i32) -> WorkflowExecutionState {
    use WorkflowExecutionStatus as Status;
    match Status::try_from(status) {
        Ok(Status::Running | Status::Paused) => WorkflowExecutionState::Running,
        Ok(
            Status::Completed
            | Status::Failed
            | Status::Canceled
            | Status::Terminated
            | Status::ContinuedAsNew
            | Status::TimedOut,
        ) => WorkflowExecutionState::Completed,
        Ok(Status::Unspecified) | Err(_) => WorkflowExecutionState::Unspecified,
    }
}

impl VisibilityStore for Manager {
    fn index_name(&self) -> &str {
        self.store.index_name()
    }

    fn validate_custom_search_attributes(
        &self,
        attributes: &BTreeMap<String, Option<Value>>,
    ) -> Result<(), ServiceError> {
        self.store.validate_custom_search_attributes(attributes)
    }
}

#[async_trait]
impl VisibilityManager for Manager {
    fn read_store_name(&self, _: &str) -> String {
        self.store.name().to_owned()
    }

    fn store_names(&self) -> Vec<String> {
        vec![self.store.name().to_owned()]
    }

    async fn record_workflow_execution_started(
        &self,
        request: &RecordWorkflowExecutionStartedRequest,
    ) -> Result<()> {
        self.write("RecordWorkflowExecutionStarted", async {
            self.store.record_started(&record(&request.base)).await
        })
        .await
    }

    async fn record_workflow_execution_closed(
        &self,
        request: &RecordWorkflowExecutionClosedRequest,
    ) -> Result<()> {
        let closed = Closed {
            close_time: request.close_time,
            execution_duration: request.execution_duration,
            history_length: request.history_length,
            history_size_bytes: request.history_size_bytes,
            state_transition_count: request.state_transition_count,
        };
        self.write("RecordWorkflowExecutionClosed", async {
            let record = record(&request.base);
            self.store.record_closed(&record, &closed).await
        })
        .await
    }

    async fn upsert_workflow_execution(
        &self,
        request: &UpsertWorkflowExecutionRequest,
    ) -> Result<()> {
        self.write("UpsertWorkflowExecution", async {
            self.store.upsert(&record(&request.base)).await
        })
        .await
    }

    async fn delete_workflow_execution(
        &self,
        request: &DeleteWorkflowExecutionRequest,
    ) -> Result<()> {
        self.write("DeleteWorkflowExecution", self.store.delete(request))
            .await
    }

    async fn list_workflow_executions(
        &self,
        request: &ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse> {
        const OPERATION: &str = "ListWorkflowExecutions";
        let query = Query {
            operation: OPERATION,
            namespace_id: request.namespace_id.clone(),
            namespace: request.namespace.clone(),
            division: Division::Workflows,
            query: request.query.clone(),
        };
        self.read(OPERATION, &request.namespace, &request.query, async {
            let (size, token) = (request.page_size, &request.next_page_token);
            let page = self.store.list(&query, size, token).await?;
            let mut executions = Vec::with_capacity(page.executions.len());
            for info in page.executions {
                executions.push(self.workflow_info(info, &request.namespace).await?);
            }
            Ok(ListWorkflowExecutionsResponse {
                executions,
                next_page_token: page.next_page_token,
            })
        })
        .await
    }

    async fn count_workflow_executions(
        &self,
        request: &CountWorkflowExecutionsRequest,
    ) -> Result<CountWorkflowExecutionsResponse> {
        const OPERATION: &str = "CountWorkflowExecutions";
        let query = Query {
            operation: OPERATION,
            namespace_id: request.namespace_id.clone(),
            namespace: request.namespace.clone(),
            division: Division::Workflows,
            query: request.query.clone(),
        };
        self.read(OPERATION, &request.namespace, &request.query, async {
            let result = self.store.count(&query).await?;
            Ok(CountWorkflowExecutionsResponse {
                count: result.count,
                groups: result
                    .groups
                    .into_iter()
                    .map(|(group_values, count)| {
                        count_workflow_executions_response::AggregationGroup {
                            group_values,
                            count,
                        }
                    })
                    .collect(),
            })
        })
        .await
    }

    async fn get_workflow_execution(
        &self,
        request: &GetWorkflowExecutionRequest,
    ) -> Result<WorkflowExecutionInfo> {
        self.read("GetWorkflowExecution", &request.namespace, "", async {
            let info = self
                .store
                .get(&request.namespace_id, &request.run_id, &request.workflow_id)
                .await?;
            self.workflow_info(info, &request.namespace).await
        })
        .await
    }

    async fn list_chasm_executions(
        &self,
        request: &ListChasmExecutionsRequest,
    ) -> Result<ListChasmExecutionsResponse> {
        const OPERATION: &str = "ListChasmExecutions";
        self.read(OPERATION, &request.namespace, &request.query, async {
            let mapper = self.chasm_mapper(request.archetype_id)?;
            let query = Query {
                operation: OPERATION,
                namespace_id: request.namespace_id.clone(),
                namespace: request.namespace.clone(),
                division: Division::Chasm(request.archetype_id, mapper.clone()),
                query: request.query.clone(),
            };
            let (size, token) = (request.page_size, &request.next_page_token);
            let page = self.store.list(&query, size, token).await?;
            let mut executions = Vec::with_capacity(page.executions.len());
            for info in page.executions {
                executions.push(self.chasm_info(info, &*mapper, &request.namespace).await?);
            }
            Ok(ListChasmExecutionsResponse {
                executions,
                next_page_token: page.next_page_token.into(),
            })
        })
        .await
    }

    async fn count_chasm_executions(
        &self,
        request: &CountChasmExecutionsRequest,
    ) -> Result<CountChasmExecutionsResponse> {
        const OPERATION: &str = "CountChasmExecutions";
        self.read(OPERATION, &request.namespace, &request.query, async {
            let mapper = self.chasm_mapper(request.archetype_id)?;
            let query = Query {
                operation: OPERATION,
                namespace_id: request.namespace_id.clone(),
                namespace: request.namespace.clone(),
                division: Division::Chasm(request.archetype_id, mapper),
                query: request.query.clone(),
            };
            let result = self.store.count(&query).await?;
            Ok(CountChasmExecutionsResponse {
                count: result.count,
                groups: result
                    .groups
                    .into_iter()
                    .map(|(group_values, count)| {
                        count_chasm_executions_response::AggregationGroup {
                            group_values,
                            count,
                        }
                    })
                    .collect(),
            })
        })
        .await
    }

    async fn add_search_attributes(&self, search_attributes: &TypeMap) -> Result<()> {
        self.write(
            "AddSearchAttributes",
            self.store.add_search_attributes(search_attributes),
        )
        .await
    }

    async fn admin_list_executions(
        &self,
        request: &ListExecutionsRequest,
    ) -> Result<ListExecutionsResponse> {
        const OPERATION: &str = "ListExecutions";
        self.read(OPERATION, &request.namespace, &request.query, async {
            let query = self
                .admin_query(OPERATION, &request.namespace, &request.query)
                .await?;
            let (size, token) = (request.page_size, &request.next_page_token);
            let page = self.store.list(&query, size, token).await?;
            let mut executions = Vec::with_capacity(page.executions.len());
            for info in page.executions {
                executions.push(self.admin_info(info).await);
            }
            Ok(ListExecutionsResponse {
                executions,
                next_page_token: page.next_page_token.into(),
            })
        })
        .await
    }

    async fn admin_count_executions(
        &self,
        request: &CountExecutionsRequest,
    ) -> Result<CountExecutionsResponse> {
        const OPERATION: &str = "CountExecutions";
        self.read(OPERATION, &request.namespace, &request.query, async {
            let query = self
                .admin_query(OPERATION, &request.namespace, &request.query)
                .await?;
            let result = self.store.count(&query).await?;
            Ok(CountExecutionsResponse {
                count: result.count,
                groups: result
                    .groups
                    .into_iter()
                    .map(
                        |(group_values, count)| count_executions_response::AggregationGroup {
                            group_values,
                            count,
                        },
                    )
                    .collect(),
            })
        })
        .await
    }

    async fn close(&self) {
        self.store.close().await;
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Mutex;

    use chrono::DateTime;
    use temporal_searchattribute::testing::{TestMapper, TestMapperProvider, TestProvider};

    use super::*;
    use crate::{
        elasticsearch::ElasticsearchConfig,
        store::{Count, Page, SearchAttributeSources},
    };

    /// Returns what it is told to, and remembers what it is asked to write.
    #[derive(Default)]
    pub struct FakeStore {
        name: &'static str,
        state: Mutex<State>,
    }

    #[derive(Default)]
    struct State {
        calls: usize,
        error: Option<PersistenceError>,
        records: Vec<(Record, Option<Closed>)>,
        executions: Vec<ExecutionInfo>,
    }

    impl FakeStore {
        pub fn new(name: &'static str) -> Self {
            Self {
                name,
                ..Default::default()
            }
        }

        pub fn calls(&self) -> usize {
            self.state.lock().unwrap().calls
        }

        pub fn fail_with(&self, error: PersistenceError) {
            self.state.lock().unwrap().error = Some(error);
        }

        pub fn set_executions(&self, executions: Vec<ExecutionInfo>) {
            self.state.lock().unwrap().executions = executions;
        }

        pub fn records(&self) -> Vec<(Record, Option<Closed>)> {
            self.state.lock().unwrap().records.clone()
        }

        fn call<T>(&self, f: impl FnOnce(&mut State) -> T) -> Result<T> {
            let mut state = self.state.lock().unwrap();
            state.calls += 1;
            match &state.error {
                Some(e) => Err(e.clone()),
                None => Ok(f(&mut state)),
            }
        }
    }

    impl VisibilityStore for FakeStore {
        fn index_name(&self) -> &str {
            "test-index-name"
        }

        fn validate_custom_search_attributes(
            &self,
            _: &BTreeMap<String, Option<Value>>,
        ) -> Result<(), ServiceError> {
            Ok(())
        }
    }

    #[async_trait]
    impl Store for FakeStore {
        fn name(&self) -> &str {
            self.name
        }

        async fn record_started(&self, record: &Record) -> Result<()> {
            self.call(|state| state.records.push((record.clone(), None)))
        }

        async fn record_closed(&self, record: &Record, closed: &Closed) -> Result<()> {
            self.call(|state| state.records.push((record.clone(), Some(*closed))))
        }

        async fn upsert(&self, record: &Record) -> Result<()> {
            self.call(|state| state.records.push((record.clone(), None)))
        }

        async fn delete(&self, _: &DeleteWorkflowExecutionRequest) -> Result<()> {
            self.call(|_| ())
        }

        async fn list(&self, _: &Query, _: i32, _: &[u8]) -> Result<Page> {
            self.call(|state| Page {
                executions: state.executions.clone(),
                next_page_token: b"token".to_vec(),
            })
        }

        async fn count(&self, _: &Query) -> Result<Count> {
            self.call(|_| Count {
                count: 3,
                groups: vec![(vec![payload::from_string("Running")], 3)],
            })
        }

        async fn get(&self, _: &str, _: &str, _: &str) -> Result<ExecutionInfo> {
            self.call(|state| state.executions[0].clone())
        }

        async fn add_search_attributes(&self, _: &TypeMap) -> Result<()> {
            self.call(|_| ())
        }

        async fn close(&self) {}
    }

    struct TestNamespaces;

    #[async_trait]
    impl Namespaces for TestNamespaces {
        async fn id(&self, name: &str) -> Result<String, ServiceError> {
            Ok(format!("{name}-id"))
        }

        async fn name(&self, id: &str) -> Result<String, ServiceError> {
            id.strip_suffix("-id")
                .map(str::to_owned)
                .ok_or_else(|| ServiceError::namespace_not_found(id))
        }
    }

    pub const ARCHETYPE_ID: u32 = 7;

    /// A component with one attribute and two system fields.
    pub struct TestChasm {
        types: TypeMap,
        system: TypeMap,
    }

    impl Default for TestChasm {
        fn default() -> Self {
            use temporal_proto::temporal::api::enums::v1::IndexedValueType::{Datetime, Keyword};
            Self {
                types: [("TemporalKeyword01".to_owned(), Keyword)].into(),
                system: [
                    (sadefs::EXECUTION_TIME.to_owned(), Datetime),
                    (sadefs::TASK_QUEUE.to_owned(), Keyword),
                ]
                .into(),
            }
        }
    }

    impl ChasmMapper for TestChasm {
        fn field(&self, alias: &str) -> Option<String> {
            (alias == "Color").then(|| "TemporalKeyword01".to_owned())
        }

        fn alias(&self, field: &str) -> Option<String> {
            (field == "TemporalKeyword01").then(|| "Color".to_owned())
        }

        fn type_map(&self) -> &TypeMap {
            &self.types
        }

        fn overridden_system_fields(&self) -> &TypeMap {
            &self.system
        }
    }

    struct TestRegistry;

    impl ChasmRegistry for TestRegistry {
        fn mapper(&self, archetype_id: u32) -> Option<Arc<dyn ChasmMapper>> {
            (archetype_id == ARCHETYPE_ID).then(|| Arc::new(TestChasm::default()) as _)
        }
    }

    pub fn manager_with_metrics(store: Arc<dyn Store>, max_qps: i64, metrics: Handler) -> Manager {
        let params = ManagerParams {
            attributes: SearchAttributeSources {
                types: Arc::new(TestProvider::Sql),
                mappers: Arc::new(TestMapperProvider::new(TestMapper::default())),
            },
            namespaces: Arc::new(TestNamespaces),
            chasm: Arc::new(TestRegistry),
            custom_store: None,
            metrics,
        };
        let config = ManagerConfig {
            max_read_qps: Property::fixed(max_qps),
            max_write_qps: Property::fixed(max_qps),
            operator_rps_ratio: Property::fixed(0.2),
            slow_query_threshold: Property::fixed(Duration::from_secs(1)),
            read_from_secondary: Property::fixed(false),
            shadow_read: Property::fixed(false),
            secondary_writing_mode: Property::fixed("off".to_owned()),
            elasticsearch: ElasticsearchConfig {
                disable_order_by_clause: Property::fixed(false),
                enable_manual_pagination: Property::fixed(true),
                processor: None,
            },
        };
        Manager::new(store, &params, &config)
    }

    pub fn manager(store: Arc<dyn Store>, max_qps: i64) -> Manager {
        manager_with_metrics(store, max_qps, Handler::noop())
    }

    pub fn execution(status: WorkflowExecutionStatus) -> ExecutionInfo {
        let at = |seconds: i64| DateTime::from_timestamp(1_700_000_000 + seconds, 0).unwrap();
        ExecutionInfo {
            namespace_id: "test-namespace-id".into(),
            workflow_id: "workflow".into(),
            run_id: "run".into(),
            type_name: "type".into(),
            start_time: at(0),
            execution_time: at(1),
            close_time: at(5),
            execution_duration: Duration::from_secs(4),
            status: status.into(),
            history_length: 10,
            history_size_bytes: 11,
            state_transition_count: 12,
            memo: memo::serialize(None),
            task_queue: "my-task-queue".into(),
            search_attributes: None,
            parent_workflow_id: String::new(),
            parent_run_id: String::new(),
            root_workflow_id: "root".into(),
            root_run_id: "root-run".into(),
        }
    }
}

/// The cases of `visibility_manager_test.go` and `admin_visibility_manager_test.go`, and more.
#[cfg(test)]
mod tests {
    use temporal_common::metrics::Capture;

    use super::testing::*;
    use super::*;

    const NAMESPACE: &str = "test-namespace";

    fn base() -> VisibilityRequestBase {
        VisibilityRequestBase {
            namespace_id: "test-namespace-id".into(),
            namespace: NAMESPACE.into(),
            execution: WorkflowExecution {
                workflow_id: "workflow".into(),
                run_id: "run".into(),
            },
            workflow_type_name: "type".into(),
            ..Default::default()
        }
    }

    fn attributes(fields: &[(&str, &str)]) -> Option<SearchAttributes> {
        Some(SearchAttributes {
            indexed_fields: fields
                .iter()
                .map(|(name, value)| (name.to_string(), payload::from_string(value)))
                .collect(),
        })
    }

    #[tokio::test]
    async fn limits_writes_and_reads() {
        let store = Arc::new(FakeStore::new("mysql8"));
        store.set_executions(vec![execution(WorkflowExecutionStatus::Running)]);
        let capture = Arc::new(Capture::default());
        let manager = manager_with_metrics(store.clone(), 1, capture.handler());

        let request = RecordWorkflowExecutionStartedRequest { base: base() };
        let result = manager.record_workflow_execution_started(&request).await;
        assert_eq!(result, Ok(()));
        let refused = manager
            .record_workflow_execution_started(&request)
            .await
            .unwrap_err();
        assert_eq!(refused.to_string(), "System Persistence Max QPS Reached.");
        assert_eq!(store.records()[0].0.memo, memo::serialize(None));
        assert_eq!(store.records()[0].0.parent_workflow_id, None);

        // Reads have a limit of their own.
        let request = GetWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            ..Default::default()
        };
        assert!(manager.get_workflow_execution(&request).await.is_ok());
        let result = manager.get_workflow_execution(&request).await;
        assert_eq!(result, Err(refused));
        assert_eq!(store.calls(), 2);

        let requests = capture.named(defs::VISIBILITY_PERSISTENCE_REQUESTS.name());
        assert_eq!(requests.len(), 4);
        assert_eq!(
            requests[0].tags["operation"],
            "RecordWorkflowExecutionStarted"
        );
        assert_eq!(requests[0].tags["visibility_plugin_name"], "mysql8");
        assert_eq!(requests[0].tags["visibility_index_name"], "test-index-name");
        let count = |name| capture.named(name).len();
        assert_eq!(
            count(defs::VISIBILITY_PERSISTENCE_RESOURCE_EXHAUSTED.name()),
            2
        );
        assert_eq!(count(defs::VISIBILITY_PERSISTENCE_FAILURES.name()), 0);
    }

    #[tokio::test]
    async fn writes_no_system_attributes() {
        let store = Arc::new(FakeStore::new("mysql8"));
        let request = RecordWorkflowExecutionClosedRequest {
            base: VisibilityRequestBase {
                search_attributes: attributes(&[("Keyword01", "a"), ("RunId", "b")]),
                parent_execution: Some(WorkflowExecution::default()),
                ..base()
            },
            history_length: 5,
            ..Default::default()
        };
        manager(store.clone(), 9)
            .record_workflow_execution_closed(&request)
            .await
            .unwrap();
        let (record, closed) = store.records().remove(0);
        assert_eq!(record.search_attributes, attributes(&[("Keyword01", "a")]));
        assert_eq!(record.parent_run_id, Some(String::new()));
        assert_eq!(closed.unwrap().history_length, 5);
    }

    #[tokio::test]
    async fn lists_workflows() {
        let store = Arc::new(FakeStore::new("mysql8"));
        let mut open = execution(WorkflowExecutionStatus::Paused);
        open.search_attributes = attributes(&[("Keyword01", "a"), ("TemporalKeyword01", "b")]);
        open.execution_time = time::epoch();
        let mut closed = execution(WorkflowExecutionStatus::Completed);
        closed.parent_workflow_id = "parent".into();
        store.set_executions(vec![open, closed]);

        let request = ListWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            ..Default::default()
        };
        let result = manager(store, 9)
            .list_workflow_executions(&request)
            .await
            .unwrap();
        assert_eq!(result.next_page_token, b"token");
        let [open, closed] = &result.executions[..] else {
            panic!("{result:?}");
        };
        assert_eq!(
            open.search_attributes,
            attributes(&[("AliasForKeyword01", "a")])
        );
        assert_eq!(open.execution_time, open.start_time);
        assert_eq!((&open.close_time, open.history_length), (&None, 0));
        assert_eq!(open.parent_execution, None);
        assert_eq!(closed.close_time.unwrap().seconds, 1_700_000_005);
        assert_eq!(closed.execution_duration.unwrap().seconds, 4);
        assert_eq!(closed.history_length, 10);
        assert_eq!(
            closed.parent_execution.as_ref().unwrap().workflow_id,
            "parent"
        );
    }

    #[tokio::test]
    async fn lists_chasm_executions() {
        let store = Arc::new(FakeStore::new("mysql8"));
        let mut info = execution(WorkflowExecutionStatus::Running);
        info.search_attributes = attributes(&[
            ("Keyword01", "a"),
            ("TemporalKeyword01", "red"),
            ("TemporalKeyword02", "not registered"),
            (sadefs::TEMPORAL_NAMESPACE_DIVISION, "7"),
        ]);
        let chasm_memo = payload::from_string("component");
        info.memo = memo::serialize(Some(&Memo {
            fields: [("__chasm__".to_owned(), chasm_memo.clone())].into(),
        }));
        store.set_executions(vec![info]);
        let manager = manager(store, 9);

        let mut request = ListChasmExecutionsRequest {
            namespace: NAMESPACE.into(),
            archetype_id: ARCHETYPE_ID,
            ..Default::default()
        };
        let result = manager.list_chasm_executions(&request).await.unwrap();
        let info = &result.executions[0];
        let chasm = &info
            .chasm_search_attributes
            .as_ref()
            .unwrap()
            .indexed_fields;
        let names: Vec<_> = chasm.keys().map(String::as_str).collect();
        assert_eq!(names, ["Color", "ExecutionTime", "TaskQueue"]);
        assert_eq!(chasm["TaskQueue"].data, r#""my-task-queue""#);
        assert_eq!(chasm["ExecutionTime"].data, r#""2023-11-14T22:13:21Z""#);
        assert_eq!(chasm["ExecutionTime"].metadata["type"], "Datetime");
        let custom = info.custom_search_attributes.as_ref().unwrap();
        assert!(custom.indexed_fields.contains_key("AliasForKeyword01"));
        assert_eq!(info.memo, None);
        assert_eq!(info.chasm_memo, Some(chasm_memo));

        request.archetype_id = 8;
        assert_eq!(
            manager.list_chasm_executions(&request).await,
            Err(PersistenceError::InvalidArgument(
                "unknown archetype ID: 8".into()
            ))
        );
    }

    #[test]
    fn all_system_fields_that_can_be_overridden_have_a_value() {
        let info = execution(WorkflowExecutionStatus::Running);
        for field in sadefs::chasm_overridable_system() {
            assert!(system_override(&info, field).is_some(), "{field}");
        }
    }

    #[tokio::test]
    async fn operators_list_all_executions() {
        let store = Arc::new(FakeStore::new("mysql8"));
        let running = execution(WorkflowExecutionStatus::Running);
        let mut chasm = execution(WorkflowExecutionStatus::Completed);
        chasm.search_attributes = attributes(&[(sadefs::TEMPORAL_NAMESPACE_DIVISION, "7")]);
        let mut deleted = execution(WorkflowExecutionStatus::Paused);
        deleted.namespace_id = "deleted".into();
        deleted.search_attributes =
            attributes(&[(sadefs::TEMPORAL_NAMESPACE_DIVISION, "TemporalScheduler")]);
        store.set_executions(vec![running, chasm, deleted]);

        let manager = manager(store, 9);
        let result = manager
            .admin_list_executions(&ListExecutionsRequest::default())
            .await
            .unwrap();
        let [running, chasm, deleted] = &result.executions[..] else {
            panic!("{result:?}");
        };
        assert_eq!(running.namespace, NAMESPACE);
        assert_eq!(running.archetype_id, workflow_archetype_id());
        assert_eq!(running.state(), WorkflowExecutionState::Running);
        assert_eq!(running.close_time, None);
        assert_eq!(chasm.archetype_id, ARCHETYPE_ID);
        assert_eq!(chasm.state(), WorkflowExecutionState::Completed);
        assert_eq!(chasm.history_length, 10);
        assert_eq!(deleted.namespace, "");
        assert_eq!(deleted.archetype_id, workflow_archetype_id());
        assert!(deleted.close_time.is_some());

        let result = manager
            .admin_count_executions(&CountExecutionsRequest::default())
            .await
            .unwrap();
        assert_eq!((result.count, result.groups[0].count), (3, 3));
    }

    #[tokio::test]
    async fn records_failures_and_calls_that_are_given_up() {
        let store = Arc::new(FakeStore::new("mysql8"));
        store.fail_with(PersistenceError::Unavailable("down".into()));
        let capture = Arc::new(Capture::default());
        let manager = manager_with_metrics(store, 9, capture.handler());
        let request = DeleteWorkflowExecutionRequest::default();
        assert!(manager.delete_workflow_execution(&request).await.is_err());
        drop(Observation::start(&manager.metrics, "GetWorkflowExecution"));

        let failures = capture.named(defs::VISIBILITY_PERSISTENCE_FAILURES.name());
        assert_eq!(failures.len(), 2);
        let errors = capture.named(defs::VISIBILITY_PERSISTENCE_ERROR_WITH_TYPE.name());
        assert_eq!(errors[0].tags["error_type"], "serviceerror.Unavailable");
        assert_eq!(errors[1].tags["error_type"], "context.Canceled");
    }
}
