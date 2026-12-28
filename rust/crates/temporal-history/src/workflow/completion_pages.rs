//! In-memory workflow task completion pages, owned by the cached workflow context.
use super::mutable_state::WorkflowTask;
use crate::error::{Error, Result};
use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::command::v1::Command;
use temporal_proto::temporal::api::workflowservice::v1::RespondWorkflowTaskCompletedRequest;

#[derive(Default)]
struct Usage {
    total: i64,
    namespaces: HashMap<String, i64>,
}

static USAGE: LazyLock<Mutex<Usage>> = LazyLock::new(Mutex::default);

pub(crate) struct Pages {
    task: (i64, i32, i64),
    namespace: String,
    commands: HashMap<i32, Vec<Command>>,
    bytes: i64,
}

pub(crate) enum Action {
    Buffered,
    Overflow,
    // Keep the budget reservation until the completion transaction finishes.
    Merged(Pages, Vec<Command>),
}

fn lost(message: impl Into<String>) -> Error {
    ServiceError::new(ErrorKind::WorkflowTaskCompletionBufferLost, message).into()
}

impl Drop for Pages {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let mut usage = USAGE.lock().unwrap_or_else(PoisonError::into_inner);
        usage.total -= self.bytes;
        if let Some(bytes) = usage.namespaces.get_mut(&self.namespace) {
            *bytes -= self.bytes;
            if *bytes == 0 {
                usage.namespaces.remove(&self.namespace);
            }
        }
    }
}

impl Pages {
    pub(crate) fn matches(&self, task: &WorkflowTask) -> bool {
        self.task == (task.scheduled_event_id, task.attempt, task.version)
    }

    fn reserve(&mut self, config: &Arc<Collection>, bytes: i64, page: i32) -> Result<()> {
        let ns = &self.namespace;
        let mut total = keys::WORKFLOW_TASK_COMPLETION_BUFFER_TOTAL_SIZE_LIMIT
            .get(config)
            .get() as f64;
        let mut share = keys::WORKFLOW_TASK_COMPLETION_BUFFER_NAMESPACE_RATIO
            .get(config)
            .value(ns)
            * total;
        let new = self.commands.is_empty();
        if new {
            let ratio = keys::WORKFLOW_TASK_COMPLETION_BUFFER_NEW_PAGINATION_RATIO
                .get(config)
                .value(ns);
            if ratio > 0.0 && ratio <= 1.0 {
                total *= ratio;
                share *= ratio;
            }
        }
        let mut usage = USAGE.lock().unwrap_or_else(PoisonError::into_inner);
        let used = usage.namespaces.get(ns).copied().unwrap_or(0);
        if (total > 0.0 && usage.total + bytes > total.ceil() as i64)
            || (share > 0.0 && used + bytes > share.ceil() as i64)
        {
            return Err(lost(if new {
                "workflow task completion buffer memory limit for new paginations reached"
                    .to_owned()
            } else {
                format!(
                    "workflow task completion buffer memory limit reached while buffering page {page}"
                )
            }));
        }
        usage.total += bytes;
        *usage.namespaces.entry(ns.clone()).or_default() += bytes;
        self.bytes += bytes;
        Ok(())
    }

    pub(crate) fn apply(
        slot: &mut Option<Self>,
        task: &WorkflowTask,
        ns: &str,
        request: &mut RespondWorkflowTaskCompletedRequest,
        config: &Arc<Collection>,
    ) -> Result<Action> {
        let page = request.page_number;
        let intermediate = request.intermediate_page;
        let invalid = if page < 0 {
            Some("workflow task completion pagination page number must be non-negative")
        } else if page >= 1024 {
            Some("workflow task completion pagination supports at most 1024 pages")
        } else if intermediate && request.commands.is_empty() {
            Some("intermediate workflow task page must carry at least one command")
        } else {
            None
        };
        if let Some(message) = invalid {
            if intermediate {
                *slot = None;
            }
            return Err(Error::invalid_argument(message));
        }
        let prior = slot.take().filter(|pages| pages.matches(task));
        if intermediate {
            let mut pages = prior.unwrap_or_else(|| Self {
                task: (task.scheduled_event_id, task.attempt, task.version),
                namespace: ns.to_owned(),
                commands: HashMap::new(),
                bytes: 0,
            });
            if !pages.commands.contains_key(&page) {
                let bytes = request
                    .commands
                    .iter()
                    .map(Message::encoded_len)
                    .sum::<usize>() as i64;
                let limit = keys::WORKFLOW_TASK_COMPLETION_BUFFER_SIZE_LIMIT
                    .get(config)
                    .value(ns);
                if limit > 0 && pages.bytes + bytes > limit {
                    return Ok(Action::Overflow);
                }
                pages.reserve(config, bytes, page)?;
                pages
                    .commands
                    .insert(page, std::mem::take(&mut request.commands));
            }
            *slot = Some(pages);
            return Ok(Action::Buffered);
        }

        let mut pages = prior.ok_or_else(|| {
            lost(format!(
                "workflow task completion buffer lost for scheduled event {} attempt {}",
                task.scheduled_event_id, task.attempt
            ))
        })?;
        let mut commands = Vec::new();
        for index in 0..page {
            let part = pages.commands.remove(&index).ok_or_else(|| {
                lost(format!(
                    "workflow task completion buffer missing page {index} of {page}"
                ))
            })?;
            commands.extend(part);
        }
        Ok(Action::Merged(pages, commands))
    }
}
