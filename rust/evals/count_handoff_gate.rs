// Appended only to the disposable Frontend build, after the visibility read.
async fn hold_count_reply(ns: &str, query: &str, count: i64) -> Result<(), tonic::Status> {
    use std::io::{ErrorKind, Write};

    let Some(dir) = std::env::var_os("COUNT_GATE") else {
        return Ok(());
    };
    if !ns.starts_with("evals-migration-")
        || std::env::var("TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE").as_deref() != Ok(ns)
    {
        return Ok(());
    }
    let dir = std::path::PathBuf::from(dir);
    let io = |err: std::io::Error| tonic::Status::internal(err.to_string());
    match std::fs::read_to_string(dir.join("query")) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(io(err)),
        Ok(armed) if armed != query => return Ok(()),
        Ok(_) => {}
    }
    for phase in ["held", "retried", "extra"] {
        let mut file = match std::fs::File::create_new(dir.join(phase)) {
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(io(err)),
            Ok(file) => file,
        };
        write!(file, "{ns}\n{query}\n{count}").map_err(io)?;
        drop(file);
        match phase {
            "held" => {
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                return Err(tonic::Status::deadline_exceeded("count gate timed out"));
            }
            "retried" => return Ok(()),
            _ => break,
        }
    }
    Err(tonic::Status::internal("unexpected extra count"))
}
