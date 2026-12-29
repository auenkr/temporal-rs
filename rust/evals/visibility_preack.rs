// Appended only to the disposable History executor in the pre-ack Actions job.
async fn eval_visibility_committed(run: &str, task: i64) {
    let dir = std::env::var("EVAL_VISIBILITY_ACK_DIR").expect("missing fixture path");
    let path = std::path::Path::new(&dir).join(format!("{}-{run}-{task}", std::process::id()));
    std::fs::write(path, b"committed").expect("write visibility marker");
    if std::env::var("EVAL_VISIBILITY_SOURCE").as_deref() == Ok("rust") {
        std::future::pending::<()>().await;
    }
}
