fn fault_address(message: &dyn std::any::Any) -> Option<String> {
    use temporal_proto::temporal::server::api::historyservice::v1::SignalWorkflowExecutionRequest;
    let request = message.downcast_ref::<SignalWorkflowExecutionRequest>()?;
    let execution = request.signal_request.as_ref()?.workflow_execution.as_ref()?;
    if execution.workflow_id != "temporal-sys-worker-deployment-version:fleet:member" {
        return None;
    }
    let dir = std::env::var_os("HISTORY_FAULT_DIR")?;
    Some(std::fs::read_to_string(std::path::Path::new(&dir).join("address")).unwrap())
}
