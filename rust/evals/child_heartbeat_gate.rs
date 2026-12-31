{
    // Inserted around the engine call in the disposable History handler only.
    async fn hold(base: &str) -> std::result::Result<(), tonic::Status> {
        std::fs::File::create_new(format!("{base}.held"))
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        let release = format!("{base}.release");
        for _ in 0..2000 {
            if std::path::Path::new(&release).exists() {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Err(tonic::Status::deadline_exceeded("heartbeat barrier"))
    }
    let base = format!("{}/child-hb-{}", env!("RUNNER_TEMP"), token.run_id);
    let first = token.workflow_id == "eval-job" && heartbeat.identity == "eval-heartbeat-first";
    if token.workflow_id == "eval-job" && heartbeat.identity == "eval-stop-first" {
        hold(&base).await?;
    }
    let result = api.record_activity_task_heartbeat(token, input).await.map_err(|e| self.status(e))?;
    if first {
        hold(&base).await?;
    }
    Ok(Response::new(result))
}
