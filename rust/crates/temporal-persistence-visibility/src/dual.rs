use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
};

use async_trait::async_trait;
use temporal_common::{error::ServiceError, headers::scope};
use temporal_dynamicconfig::{Global, Namespace, Property};
use temporal_persistence::{PersistenceError, Result};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
    DeleteWorkflowExecutionRequest, GetWorkflowExecutionRequest, ListWorkflowExecutionsRequest,
    ListWorkflowExecutionsResponse, RecordWorkflowExecutionClosedRequest,
    RecordWorkflowExecutionStartedRequest, UpsertWorkflowExecutionRequest, VisibilityManager,
    VisibilityRequestBase,
};
use temporal_proto::temporal::{
    api::workflow::v1::WorkflowExecutionInfo,
    server::api::{
        adminservice::v1::{
            CountExecutionsRequest, CountExecutionsResponse, ListExecutionsRequest,
            ListExecutionsResponse,
        },
        visibilityservice::v1::{
            CountChasmExecutionsRequest, CountChasmExecutionsResponse, ListChasmExecutionsRequest,
            ListChasmExecutionsResponse,
        },
    },
};
use temporal_searchattribute::{TypeMap, Value, VisibilityStore};
use tokio::task::JoinSet;

use crate::elasticsearch::{Debt, Debts, Executions};

type Call<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// What a call writes.
pub(crate) enum Write<'a> {
    Record {
        base: &'a VisibilityRequestBase,
        closed: bool,
    },
    Deletion(&'a DeleteWorkflowExecutionRequest),
}

/// Works on two visibility stores, to move from one to the other.
pub struct DualManager {
    primary: Arc<dyn VisibilityManager>,
    secondary: Arc<dyn VisibilityManager>,
    read_from_secondary: Property<bool, Namespace>,
    /// `off`, `on` (secondary only) or `dual`.
    writing_mode: Property<String, Global>,
    shadow_read: Property<bool, Global>,
    shadow_reads: Mutex<JoinSet<()>>,
    debts: Option<(Arc<Debts>, Arc<dyn Executions>)>,
    recovery: Mutex<JoinSet<()>>,
}

impl DualManager {
    pub fn new(
        primary: Arc<dyn VisibilityManager>,
        secondary: Arc<dyn VisibilityManager>,
        read_from_secondary: Property<bool, Namespace>,
        writing_mode: Property<String, Global>,
        shadow_read: Property<bool, Global>,
    ) -> Self {
        Self {
            primary,
            secondary,
            read_from_secondary,
            writing_mode,
            shadow_read,
            shadow_reads: Mutex::default(),
            debts: None,
            recovery: Mutex::default(),
        }
    }

    /// Writes the records that the secondary store could not take later, even if the mode excludes
    /// that store by then. Its bulk processor needs the same `debts`. Call this in a runtime.
    pub fn with_recovery(mut self, debts: Arc<Debts>, executions: Arc<dyn Executions>) -> Self {
        let run = debts
            .clone()
            .run(self.secondary.clone(), executions.clone());
        self.recovery().spawn(run);
        self.debts = Some((debts, executions));
        self
    }

    pub fn primary(&self) -> &Arc<dyn VisibilityManager> {
        &self.primary
    }

    pub fn secondary(&self) -> &Arc<dyn VisibilityManager> {
        &self.secondary
    }

    /// Whether to write to the primary and to the secondary store.
    fn write_to(&self) -> Result<(bool, bool)> {
        match self.writing_mode.get().as_str() {
            "off" => Ok((true, false)),
            "on" => Ok((false, true)),
            "dual" => Ok((true, true)),
            mode => Err(PersistenceError::Internal(format!(
                "unknown secondary visibility writing mode: {mode}"
            ))),
        }
    }

    /// The manager to read from, and the other one.
    fn read_from(
        &self,
        namespace: &str,
    ) -> (&Arc<dyn VisibilityManager>, &Arc<dyn VisibilityManager>) {
        if self.read_from_secondary.value(namespace) {
            (&self.secondary, &self.primary)
        } else {
            (&self.primary, &self.secondary)
        }
    }

    /// Both writes are always completed. Go joins the messages of two errors; here the second one
    /// is only logged, so that the kind of the first is not lost.
    async fn write<'a>(
        &'a self,
        write: Write<'_>,
        call: impl Fn(&'a dyn VisibilityManager) -> Call<'a, ()>,
    ) -> Result<()> {
        match self.write_to()? {
            (true, true) => {
                let (primary, secondary) =
                    tokio::join!(call(&*self.primary), call(&*self.secondary));
                match (primary, secondary) {
                    (Err(primary), Err(secondary)) => Err(PersistenceError::Joined {
                        primary: Box::new(primary),
                        secondary: Box::new(secondary),
                    }),
                    (primary, secondary) => primary.and(secondary),
                }
            }
            (true, false) => {
                call(&*self.primary).await?;
                if let Some((debts, executions)) = &self.debts {
                    match write {
                        Write::Record { base, closed } => {
                            // Without the shard, the next owner writes the record again.
                            if let Some(ownership) = executions.ownership(base.shard_id) {
                                debts.excluded(Debt::new(base, closed, ownership));
                            }
                        }
                        Write::Deletion(request) => debts.excluded_deletion(request),
                    }
                }
                Ok(())
            }
            _ => call(&*self.secondary).await,
        }
    }

    async fn read<R: Clone + Send + Sync + 'static, T: Send + 'static>(
        &self,
        namespace: &str,
        request: &R,
        call: for<'a> fn(&'a dyn VisibilityManager, &'a R) -> Call<'a, T>,
    ) -> Result<T> {
        let (manager, shadow) = self.read_from(namespace);
        if self.shadow_read.get() {
            let (shadow, request) = (shadow.clone(), request.clone());
            // Go derives this context from the manager: it has the deadline of the request, if any,
            // but the end of the request does not cancel it.
            let deadline = scope::deadline();
            let read = async move {
                let call = call(&*shadow, &request);
                // The result does not matter.
                match deadline {
                    Some(deadline) => drop(tokio::time::timeout_at(deadline, call).await),
                    None => drop(call.await),
                }
            };
            let mut reads = self.shadow_reads();
            while reads.try_join_next().is_some() {}
            reads.spawn(scope::with_deadline(deadline, || {
                scope::scope(scope::current(), read)
            }));
        }
        call(&**manager, request).await
    }

    fn recovery(&self) -> std::sync::MutexGuard<'_, JoinSet<()>> {
        self.recovery.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn shadow_reads(&self) -> std::sync::MutexGuard<'_, JoinSet<()>> {
        self.shadow_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl VisibilityStore for DualManager {
    fn index_name(&self) -> &str {
        self.primary.index_name()
    }

    fn validate_custom_search_attributes(
        &self,
        attributes: &BTreeMap<String, Option<Value>>,
    ) -> Result<(), ServiceError> {
        let (primary, secondary) = self.write_to()?;
        if primary {
            self.primary.validate_custom_search_attributes(attributes)?;
        }
        if secondary {
            self.secondary
                .validate_custom_search_attributes(attributes)?;
        }
        Ok(())
    }
}

#[async_trait]
impl VisibilityManager for DualManager {
    fn read_store_name(&self, namespace: &str) -> String {
        self.read_from(namespace).0.read_store_name(namespace)
    }

    fn store_names(&self) -> Vec<String> {
        let mut names = self.primary.store_names();
        names.extend(self.secondary.store_names());
        names
    }

    async fn record_workflow_execution_started(
        &self,
        request: &RecordWorkflowExecutionStartedRequest,
    ) -> Result<()> {
        let base = &request.base;
        let write = Write::Record {
            base,
            closed: false,
        };
        self.write(write, |m| m.record_workflow_execution_started(request))
            .await
    }

    async fn record_workflow_execution_closed(
        &self,
        request: &RecordWorkflowExecutionClosedRequest,
    ) -> Result<()> {
        let base = &request.base;
        let write = Write::Record { base, closed: true };
        self.write(write, |m| m.record_workflow_execution_closed(request))
            .await
    }

    async fn upsert_workflow_execution(
        &self,
        request: &UpsertWorkflowExecutionRequest,
    ) -> Result<()> {
        let base = &request.base;
        let write = Write::Record {
            base,
            closed: false,
        };
        self.write(write, |m| m.upsert_workflow_execution(request))
            .await
    }

    async fn delete_workflow_execution(
        &self,
        request: &DeleteWorkflowExecutionRequest,
    ) -> Result<()> {
        let write = Write::Deletion(request);
        self.write(write, |m| m.delete_workflow_execution(request))
            .await
    }

    async fn list_workflow_executions(
        &self,
        request: &ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse> {
        self.read(&request.namespace, request, |m, r| {
            m.list_workflow_executions(r)
        })
        .await
    }

    async fn count_workflow_executions(
        &self,
        request: &CountWorkflowExecutionsRequest,
    ) -> Result<CountWorkflowExecutionsResponse> {
        self.read(&request.namespace, request, |m, r| {
            m.count_workflow_executions(r)
        })
        .await
    }

    async fn get_workflow_execution(
        &self,
        request: &GetWorkflowExecutionRequest,
    ) -> Result<WorkflowExecutionInfo> {
        self.read(&request.namespace, request, |m, r| {
            m.get_workflow_execution(r)
        })
        .await
    }

    async fn list_chasm_executions(
        &self,
        request: &ListChasmExecutionsRequest,
    ) -> Result<ListChasmExecutionsResponse> {
        self.read(&request.namespace, request, |m, r| {
            m.list_chasm_executions(r)
        })
        .await
    }

    async fn count_chasm_executions(
        &self,
        request: &CountChasmExecutionsRequest,
    ) -> Result<CountChasmExecutionsResponse> {
        self.read(&request.namespace, request, |m, r| {
            m.count_chasm_executions(r)
        })
        .await
    }

    fn stores(&self) -> Option<[Arc<dyn VisibilityManager>; 2]> {
        Some([self.primary.clone(), self.secondary.clone()])
    }

    async fn add_search_attributes(&self, search_attributes: &TypeMap) -> Result<()> {
        self.primary
            .add_search_attributes(search_attributes)
            .await?;
        self.secondary
            .add_search_attributes(search_attributes)
            .await
    }

    /// Without a namespace, the default of the setting decides which store is read.
    async fn admin_list_executions(
        &self,
        request: &ListExecutionsRequest,
    ) -> Result<ListExecutionsResponse> {
        let (manager, _) = self.read_from(&request.namespace);
        manager.admin_list_executions(request).await
    }

    async fn admin_count_executions(
        &self,
        request: &CountExecutionsRequest,
    ) -> Result<CountExecutionsResponse> {
        let (manager, _) = self.read_from(&request.namespace);
        manager.admin_count_executions(request).await
    }

    async fn close(&self) {
        self.shadow_reads().abort_all();
        self.recovery().abort_all();
        if let Some((debts, _)) = &self.debts {
            debts.report();
        }
        self.primary.close().await;
        self.secondary.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::testing::{FakeStore, manager};

    struct Managers {
        dual: DualManager,
        primary: Arc<FakeStore>,
        secondary: Arc<FakeStore>,
    }

    fn managers(mode: &str, read_secondary: bool, shadow_read: bool) -> Managers {
        let primary = Arc::new(FakeStore::new("primary"));
        let secondary = Arc::new(FakeStore::new("secondary"));
        Managers {
            dual: DualManager::new(
                Arc::new(manager(primary.clone(), 100)),
                Arc::new(manager(secondary.clone(), 100)),
                Property::fixed(read_secondary),
                Property::fixed(mode.to_owned()),
                Property::fixed(shadow_read),
            ),
            primary,
            secondary,
        }
    }

    #[tokio::test]
    async fn the_mode_decides_where_to_write() {
        for (mode, expected) in [("off", (1, 0)), ("on", (0, 1)), ("dual", (1, 1))] {
            let m = managers(mode, false, false);
            let request = DeleteWorkflowExecutionRequest::default();
            assert_eq!(m.dual.delete_workflow_execution(&request).await, Ok(()));
            assert_eq!((m.primary.calls(), m.secondary.calls()), expected, "{mode}");
        }
        let error = managers("other", false, false)
            .dual
            .delete_workflow_execution(&Default::default())
            .await;
        assert_eq!(
            error,
            Err(PersistenceError::Internal(
                "unknown secondary visibility writing mode: other".into()
            ))
        );
    }

    #[tokio::test]
    async fn one_failure_does_not_prevent_the_other_write() {
        let m = managers("dual", false, false);
        m.primary
            .fail_with(PersistenceError::Unavailable("down".into()));
        let result = m.dual.delete_workflow_execution(&Default::default()).await;
        assert_eq!(result, Err(PersistenceError::Unavailable("down".into())));
        assert_eq!(m.secondary.calls(), 1);
    }

    #[tokio::test]
    async fn reads_one_store_unless_there_is_a_shadow() {
        let request = CountWorkflowExecutionsRequest::default();
        for (read_secondary, expected) in [(false, (1, 0)), (true, (0, 1))] {
            let m = managers("off", read_secondary, false);
            m.dual.count_workflow_executions(&request).await.unwrap();
            assert_eq!((m.primary.calls(), m.secondary.calls()), expected);
        }

        let m = managers("off", true, true);
        // The shadow must not affect the result.
        m.primary
            .fail_with(PersistenceError::Unavailable("down".into()));
        m.dual.count_workflow_executions(&request).await.unwrap();
        let mut reads = std::mem::take(&mut *m.dual.shadow_reads());
        while reads.join_next().await.is_some() {}
        assert_eq!((m.primary.calls(), m.secondary.calls()), (1, 1));
        assert_eq!(m.dual.read_store_name("ns"), "secondary");
        assert_eq!(m.dual.store_names(), ["primary", "secondary"]);
        assert!(m.dual.has_store_name("primary"));
    }
}
