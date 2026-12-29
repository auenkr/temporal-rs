//! The workflows and activities that a worker knows.

use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use temporal_common::headers::{CallerInfo, scope};
use temporal_proto::temporal::api::common::v1::{Payloads, RetryPolicy};

use crate::{ActivityContext, Context, Duration, Error};

/// How a workflow ends.
pub type WorkflowResult = Result<Option<Payloads>, Exit>;

#[derive(Clone, Debug, PartialEq)]
pub enum Exit {
    /// The workflow is cancelled if the error comes from a cancellation.
    Failed(Error),
    ContinueAsNew(Box<ContinueAsNew>),
}

impl From<Error> for Exit {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

/// Starts the workflow again with an empty history. Whatever is empty stays as it is.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ContinueAsNew {
    pub workflow_type: String,
    pub input: Option<Payloads>,
    pub task_queue: String,
    pub run_timeout: Duration,
    pub task_timeout: Duration,
    /// How long the next run waits before its first workflow task.
    pub backoff: Duration,
    pub retry_policy: Option<RetryPolicy>,
}

pub(crate) type Boxed<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub(crate) type Workflow =
    Arc<dyn Fn(Context, Option<Payloads>) -> Boxed<WorkflowResult> + Send + Sync>;
pub(crate) type Activity = Arc<
    dyn Fn(ActivityContext, Option<Payloads>) -> Boxed<Result<Option<Payloads>, Error>>
        + Send
        + Sync,
>;

#[derive(Clone, Default)]
pub struct Registry {
    workflows: BTreeMap<String, Workflow>,
    activities: BTreeMap<String, Activity>,
    caller: Option<CallerInfo>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn workflow<F>(
        &mut self,
        name: &str,
        run: impl Fn(Context, Option<Payloads>) -> F + Send + Sync + 'static,
    ) where
        F: Future<Output = WorkflowResult> + Send + 'static,
    {
        let run = move |context, input| -> Boxed<_> { Box::pin(run(context, input)) };
        self.workflows.insert(name.to_owned(), Arc::new(run));
    }

    pub fn activity<F>(
        &mut self,
        name: &str,
        run: impl Fn(ActivityContext, Option<Payloads>) -> F + Send + Sync + 'static,
    ) where
        F: Future<Output = Result<Option<Payloads>, Error>> + Send + 'static,
    {
        let run = move |context, input| -> Boxed<_> { Box::pin(run(context, input)) };
        self.activities.insert(name.to_owned(), Arc::new(run));
    }

    /// Whom the calls of the activities come from, for the limits of the other services.
    pub fn run_activities_as(&mut self, caller: CallerInfo) {
        self.caller = Some(caller);
    }

    /// Inspect workflow registrations without dispatching user code.
    pub fn workflow_names(&self) -> impl Iterator<Item = &str> {
        self.workflows.keys().map(String::as_str)
    }

    /// Inspect activity registrations independently of workflow registrations.
    pub fn activity_names(&self) -> impl Iterator<Item = &str> {
        self.activities.keys().map(String::as_str)
    }

    pub(crate) fn has_workflows(&self) -> bool {
        !self.workflows.is_empty()
    }

    pub(crate) fn has_activities(&self) -> bool {
        !self.activities.is_empty()
    }

    pub(crate) fn find_workflow(&self, name: &str) -> Result<Workflow, String> {
        self.workflows
            .get(name)
            .cloned()
            .ok_or_else(|| missing("workflow", name, &self.workflows))
    }

    /// Dispatch a synthetic task through the worker's lookup without polling.
    #[cfg(feature = "test-dispatch")]
    pub async fn dispatch_for_test(
        &self,
        context: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Result<Option<Payloads>, Error>, String> {
        let activity = self.find_activity(&context.info.activity_type)?;
        Ok(activity(context, input).await)
    }

    pub(crate) fn find_activity(&self, name: &str) -> Result<Activity, String> {
        let activity = self.activities.get(name).cloned();
        let activity = activity.ok_or_else(|| missing("activity", name, &self.activities))?;
        let Some(caller) = self.caller.clone() else {
            return Ok(activity);
        };
        Ok(Arc::new(move |context, input| -> Boxed<_> {
            Box::pin(scope::background(caller.clone(), activity(context, input)))
        }))
    }
}

fn missing<T>(kind: &str, name: &str, known: &BTreeMap<String, T>) -> String {
    let known: Vec<_> = known.keys().map(String::as_str).collect();
    format!(
        "unable to find {kind} type: {name}. Supported types: [{}]",
        known.join(", ")
    )
}
