fn fault_directory(id: &str) -> Option<std::path::PathBuf> {
    if id != "temporal-sys-worker-deployment-version:fleet:member" {
        return None;
    }
    std::env::var_os("HISTORY_FAULT_DIR").map(Into::into)
}

fn fault_receipt(dir: &std::path::Path, revision: i64, success: bool) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(dir.join("sender.txt"))
        .unwrap();
    let outcome = if success { "ok" } else { "error" };
    writeln!(file, "{revision} {outcome}").unwrap();
}
