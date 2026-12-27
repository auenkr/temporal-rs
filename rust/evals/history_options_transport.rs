fn fault_directory(id: &str) -> Option<std::path::PathBuf> {
    if id != "temporal-sys-worker-deployment-version:fleet:member" {
        return None;
    }
    std::env::var_os("HISTORY_FAULT_DIR").map(Into::into)
}

fn fault_outcome<T>(result: &std::result::Result<T, tonic::Status>) -> &'static str {
    match result {
        Ok(_) => "OK",
        Err(status) => temporal_common::error::code_name(status.code()),
    }
}

fn fault_receipt(dir: &std::path::Path, revision: i64, outcome: &str) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(dir.join("sender.txt"))
        .unwrap();
    writeln!(file, "{revision} {outcome}").unwrap();
}
