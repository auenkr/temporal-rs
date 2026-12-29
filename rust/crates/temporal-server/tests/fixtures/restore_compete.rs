// Added after successful Admin refresh in the disposable competing-host build.
fn record_refresh(execution: &WorkflowExecution) {
    let dir = std::path::PathBuf::from(std::env::var("RESTORE_DIR").unwrap());
    let id = uuid::Uuid::parse_str(&execution.run_id).unwrap();
    let path = dir.join(format!("refresh-{id}"));
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .unwrap();
    write!(file, "{} {}", std::process::id(), execution.workflow_id).unwrap();
}
