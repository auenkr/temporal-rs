use std::process::Command;

#[test]
fn start_exits_non_zero_with_reason() {
    for service in ["frontend", "history", "matching", "worker"] {
        let output = Command::new(env!("CARGO_BIN_EXE_temporal-server"))
            .env_clear()
            .envs([("DB", "postgres12"), ("POSTGRES_SEEDS", "db")])
            .args(["--allow-no-auth", "start", "--service", service])
            .output()
            .expect("run temporal-server");
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8(output.stderr).expect("utf-8 stderr");
        assert_eq!(
            stderr.trim_end(),
            format!("Unable to start server. Error: not implemented in the Rust server: {service}")
        );
    }
}
