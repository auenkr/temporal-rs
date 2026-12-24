//! Rust replacement for the Go `temporal-server` binary.

use std::process::ExitCode;

use temporal_server::cli;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    let env = |name: &str| std::env::var_os(name).map(|v| v.to_string_lossy().into_owned());

    let outcome = cli::run(&args, &env);
    print!("{}", outcome.stdout);
    if !outcome.stderr.is_empty() {
        eprintln!("{}", outcome.stderr);
    }
    ExitCode::from(outcome.code)
}
