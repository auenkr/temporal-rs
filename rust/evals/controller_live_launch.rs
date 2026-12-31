// Appended to validation.rs only in the focused runner checkout.
pub(crate) fn register_live_launch(registry: &mut Registry) {
    registry.activity("EvalLaunch", |ctx, _| async move {
        let info = &ctx.info;
        let exec = &info.workflow_execution;
        if exec.workflow_id != "eval-launch"
            || info.task_queue != cleanup::QUEUE
            || info.workflow_type != "EvalLaunchDriver"
        {
            return Err(invalid("unexpected launch scope"));
        }
        let raw = serde_json::to_vec(&[
            &info.namespace,
            &exec.workflow_id,
            &exec.run_id,
            &info.activity_id,
        ])
        .unwrap();
        let key = raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let root = std::env::var("LAUNCH_EFFECTS").map_err(invalid)?;
        let result = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(std::path::Path::new(&root).join(&key));
        match (info.attempt, result) {
            (1, Ok(_)) => Err(Error::application(
                format!("rust:{key}"),
                "LostCompletion",
                false,
            )),
            (2, Err(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Ok(Some(value::single(value::json(&format!("rust:{key}")))))
            }
            _ => Err(invalid("unexpected launch effect or attempt")),
        }
    });
}
