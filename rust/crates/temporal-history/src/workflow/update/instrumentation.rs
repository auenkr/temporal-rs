use temporal_common::metrics::{CounterDef, Handler, defs, tags};

use super::{AbortReason, State};

/// Metrics and logs of a registry and its updates.
pub(super) struct Instrumentation {
    pub metrics: Handler,
    pub namespace: String,
}

impl Instrumentation {
    pub fn count(&self, metric: CounterDef) {
        metric.with(&self.metrics).record(1);
    }

    pub fn registry_size(&self, size: usize) {
        let metric = defs::WORKFLOW_EXECUTION_UPDATE_REGISTRY_SIZE;
        metric.with(&self.metrics).record(size as i64);
    }

    pub fn size_limited(&self, updates: usize, registry_size: usize, payload_size: usize) {
        self.count(defs::WORKFLOW_EXECUTION_UPDATE_REGISTRY_SIZE_LIMITED);
        tracing::warn!(
            registry_size,
            payload_size,
            updates,
            namespace = self.namespace,
            "update registry size limit reached"
        );
    }

    pub fn aborted(&self, update_id: &str, reason: AbortReason) {
        let metric = defs::WORKFLOW_EXECUTION_UPDATE_ABORTED;
        let tag = tags::reason(&reason.to_string());
        metric.with(&self.metrics).record_with(1, &[tag]);
        tracing::debug!(update_id, %reason, "update aborted");
    }

    pub fn callbacks_not_attached(
        &self,
        update_id: &str,
        request_id: &str,
        state: State,
        callbacks: usize,
    ) {
        tracing::info!(
            update_id,
            request_id,
            %state,
            callbacks,
            namespace = self.namespace,
            "update completion callbacks were not attached"
        );
    }

    pub fn invalid_transition(&self, update_id: &str, message: &str, state: State) {
        tracing::error!(
            update_id,
            message_type = message,
            %state,
            namespace = self.namespace,
            "invalid state transition attempted"
        );
    }
}
