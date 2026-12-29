use super::{Registry, RuntimeError, parent_close};

/// Check the complete group before starting any poller or scanner RPC.
pub(super) fn validate(queues: &[(&str, Registry)], enabled: bool) -> Result<(), RuntimeError> {
    let mut found = false;
    let reserved = |name: &str| matches!(name, parent_close::WORKFLOW | parent_close::ACTIVITY);
    for &(queue, ref registry) in queues {
        if queue == parent_close::TASK_QUEUE {
            if found || !enabled {
                return Err(RuntimeError::Fatal("unexpected parent-close queue".into()));
            }
            found = true;
            if !registry.workflow_names().eq([parent_close::WORKFLOW])
                || !registry.activity_names().eq([parent_close::ACTIVITY])
            {
                return Err(RuntimeError::Fatal(
                    "invalid parent-close workflow or activity registration".into(),
                ));
            }
        } else if registry.workflow_names().any(reserved) || registry.activity_names().any(reserved)
        {
            return Err(RuntimeError::Fatal(format!(
                "parent-close handler registered on {queue}"
            )));
        }
    }
    if enabled && !found {
        return Err(RuntimeError::Fatal("missing parent-close queue".into()));
    }
    Ok(())
}
