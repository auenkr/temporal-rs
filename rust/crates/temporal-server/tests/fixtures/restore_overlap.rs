// Appended to the scoped visibility adapter only in the disposable overlap build.
async fn overlap_page_size(name: &str, token: &[u8], requested: i32) -> i32 {
    assert_eq!(requested, 1000);
    assert_eq!(std::env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
    let size = match name {
        "evals-restore-target" => 1,
        "evals-restore-second" => 2,
        _ => panic!("unexpected restore namespace"),
    };
    let dir = std::path::PathBuf::from(std::env::var("RESTORE_DIR").unwrap());
    let suffix = if dir.join(format!("{name}.midjoin")).exists() {
        ".second"
    } else {
        ""
    };
    let release = dir.join(format!("{name}{suffix}.release"));
    if !token.is_empty() && !release.exists() {
        std::fs::write(dir.join(format!("{name}{suffix}.token")), token).unwrap();
        while !release.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    size
}
