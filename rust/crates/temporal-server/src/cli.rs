//! Command line of `go/cmd/server/main.go`.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Component, PathBuf};

use temporal_config::{Config, LoadError, Source};
use temporal_membership::ServiceName;

use crate::flags::{self, Env, Flag, Kind, Parsed};
use crate::services::{IMPLEMENTED, Implementations};
use crate::startup;

/// Version of the Go server being ported (`go/common/headers/version_checker.go`).
pub const SERVER_VERSION: &str = "1.34.0";

/// `temporal.Services` in `go/temporal/server.go`.
const SERVICES: &[&str] = &[
    "frontend",
    "internal-frontend",
    "history",
    "matching",
    "worker",
];

const HELP_FLAG: Flag = Flag {
    names: &["help", "h"],
    kind: Kind::Bool,
    default: &["false"],
    env: &[],
    usage: "show help",
    hidden: false,
};

static GLOBAL_FLAGS: &[Flag] = &[
    Flag {
        names: &["root", "r"],
        kind: Kind::String,
        default: &["."],
        env: &["TEMPORAL_ROOT"],
        usage: "root directory of execution environment (deprecated)",
        hidden: false,
    },
    Flag {
        names: &["config", "c"],
        kind: Kind::String,
        default: &["config"],
        env: &["TEMPORAL_CONFIG_DIR"],
        usage: "config dir path relative to root (deprecated)",
        hidden: false,
    },
    Flag {
        names: &["env", "e"],
        kind: Kind::String,
        default: &["development"],
        env: &["TEMPORAL_ENVIRONMENT"],
        usage: "runtime environment (deprecated)",
        hidden: false,
    },
    Flag {
        names: &["zone", "az"],
        kind: Kind::String,
        default: &[],
        // The second name is a historical typo that Go still accepts.
        env: &["TEMPORAL_AVAILABILITY_ZONE", "TEMPORAL_AVAILABILTY_ZONE"],
        usage: "availability zone (deprecated)",
        hidden: false,
    },
    Flag {
        names: &["config-file"],
        kind: Kind::String,
        default: &[],
        env: &["TEMPORAL_SERVER_CONFIG_FILE_PATH"],
        usage: "path to config file (absolute or relative to current working directory)",
        hidden: false,
    },
    Flag {
        names: &["allow-no-auth"],
        kind: Kind::Bool,
        default: &["false"],
        env: &["TEMPORAL_ALLOW_NO_AUTH"],
        usage: "allow no authorizer",
        hidden: false,
    },
    HELP_FLAG,
    Flag {
        names: &["version", "v"],
        kind: Kind::Bool,
        default: &["false"],
        env: &[],
        usage: "print the version",
        hidden: false,
    },
];

static START_FLAGS: &[Flag] = &[
    Flag {
        names: &["services", "s"],
        kind: Kind::String,
        default: &[],
        env: &[],
        usage: "comma separated list of services to start. Deprecated",
        hidden: true,
    },
    Flag {
        names: &["service", "svc"],
        kind: Kind::StringSlice,
        default: &["frontend", "history", "matching", "worker"],
        env: &["TEMPORAL_SERVICES"],
        usage: "service(s) to start",
        hidden: false,
    },
    HELP_FLAG,
];

static HELP_ONLY: &[Flag] = &[HELP_FLAG];

const COMMANDS: &[(&str, &str)] = &[
    (
        "validate-dynamic-config",
        "Validate a dynamic config file[s] with known keys and types",
    ),
    ("render-config", "Render server config template"),
    ("start", "Start Temporal server"),
    ("help", "Shows a list of commands or help for one command"),
];

/// What the process should print and return.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub stdout: String,
    pub stderr: String,
    pub code: u8,
}

impl Outcome {
    fn print(stdout: String) -> Self {
        Self {
            stdout,
            ..Self::default()
        }
    }

    fn fail(stderr: impl Into<String>, code: u8) -> Self {
        Self {
            stderr: stderr.into(),
            code,
            ..Self::default()
        }
    }

    fn usage_error(err: &str, help: &str) -> Self {
        Self {
            stdout: format!("Incorrect Usage: {err}\n\n{help}"),
            stderr: err.to_owned(),
            code: 1,
        }
    }
}

fn flag_help(flags: &[Flag]) -> String {
    let mut out = String::new();
    for flag in flags.iter().filter(|flag| !flag.hidden) {
        let names: Vec<String> = flag
            .names
            .iter()
            .map(|name| format!("{}{name}", if name.len() == 1 { "-" } else { "--" }))
            .collect();
        let _ = write!(out, "   {}  {}", names.join(", "), flag.usage);
        if flag.kind != Kind::Bool && !flag.default.is_empty() {
            let _ = write!(out, " (default: {})", flag.default.join(", "));
        }
        if !flag.env.is_empty() {
            let _ = write!(out, " [${}]", flag.env.join(", $"));
        }
        out.push('\n');
    }
    out
}

fn app_help() -> String {
    let mut out = format!(
        "NAME:\n   temporal - Temporal server\n\nUSAGE:\n   temporal [global options] command [command options]\n\nVERSION:\n   {SERVER_VERSION}\n\nCOMMANDS:\n"
    );
    for (name, usage) in COMMANDS {
        let _ = writeln!(out, "   {name}  {usage}");
    }
    let _ = write!(out, "\nGLOBAL OPTIONS:\n{}", flag_help(GLOBAL_FLAGS));
    out
}

fn command_help(name: &str, flags: &[Flag]) -> String {
    let usage = COMMANDS
        .iter()
        .find(|(command, _)| *command == name)
        .map_or("", |(_, usage)| usage);
    format!(
        "NAME:\n   temporal {name} - {usage}\n\nUSAGE:\n   temporal {name} [command options]\n\nOPTIONS:\n{}",
        flag_help(flags)
    )
}

fn command_flags(name: &str) -> Option<&'static [Flag]> {
    match name {
        "start" => Some(START_FLAGS),
        "render-config" | "validate-dynamic-config" => Some(HELP_ONLY),
        _ => None,
    }
}

fn help_topic(topic: Option<&String>) -> Outcome {
    let Some(topic) = topic else {
        return Outcome::print(app_help());
    };
    match command_flags(topic) {
        Some(flags) => Outcome::print(command_help(topic, flags)),
        None => Outcome::fail(format!("No help topic for '{topic}'"), 3),
    }
}

/// Runs the CLI. `args` excludes the program name.
pub fn run(args: &[String], env: Env<'_>) -> Outcome {
    let global = match flags::parse(GLOBAL_FLAGS, args, env) {
        Ok(parsed) => parsed,
        Err(err) => return Outcome::usage_error(&err, &app_help()),
    };
    if global.bool("help") {
        return Outcome::print(app_help());
    }
    if global.bool("version") {
        return Outcome::print(format!("temporal version {SERVER_VERSION}\n"));
    }
    let Some((command, rest)) = global.args.split_first() else {
        return Outcome::print(app_help());
    };
    if command == "help" || command == "h" {
        return help_topic(rest.first());
    }
    let Some(command_flags) = command_flags(command) else {
        return help_topic(Some(command));
    };
    let local = match flags::parse(command_flags, rest, env) {
        Ok(parsed) => parsed,
        Err(err) => return Outcome::usage_error(&err, &command_help(command, command_flags)),
    };
    if local.bool("help") {
        return Outcome::print(command_help(command, command_flags));
    }
    match command.as_str() {
        "start" => start(&global, &local, env),
        "render-config" => render_config(&global, env),
        _ => Outcome::fail(
            format!("command {command:?} is not implemented in the Rust server"),
            1,
        ),
    }
}

fn load(source: &Source, env: Env<'_>) -> Result<Config, LoadError> {
    temporal_config::load_with_env(source, &|name| env(name).unwrap_or_default())
}

fn directory(dir: PathBuf, global: &Parsed) -> Source {
    Source::Directory {
        dir,
        env: global.string("env").to_owned(),
        zone: global.string("zone").to_owned(),
    }
}

/// Go's `path.Join`: an absolute `path` still ends up below `root`.
fn join(root: &str, path: &str) -> PathBuf {
    let mut joined = PathBuf::new();
    let all = [root, path]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    for component in PathBuf::from(&all).components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match joined.components().next_back() {
                Some(Component::Normal(_)) => {
                    joined.pop();
                }
                Some(Component::RootDir) => {}
                _ => joined.push(".."),
            },
            other => joined.push(other),
        }
    }
    if joined.as_os_str().is_empty() && !all.is_empty() {
        joined.push(".");
    }
    joined
}

/// Go ignores `--root` and `--config-file` here.
fn render_config(global: &Parsed, env: Env<'_>) -> Outcome {
    match load(&directory(global.string("config").into(), global), env) {
        Ok(config) => Outcome::print(format!("{}\n", config.to_masked_yaml())),
        Err(err) => Outcome::fail(format!("Unable to load configuration: {err}"), 1),
    }
}

/// Where `start` reads the configuration from.
fn start_source(global: &Parsed) -> Source {
    if global.is_set("config-file") {
        Source::File(global.string("config-file").into())
    } else if ["config", "env", "zone"]
        .iter()
        .any(|name| global.is_set(name))
    {
        directory(join(global.string("root"), global.string("config")), global)
    } else {
        Source::Embedded
    }
}

/// `serverOptions.loadAndValidate` in `go/temporal/server_options.go`.
fn check_services(config: &mut Config, services: &BTreeSet<&str>) -> Result<(), String> {
    if let Some(unknown) = services.iter().find(|name| !SERVICES.contains(name)) {
        let list: Vec<String> = services.iter().map(|name| format!("{name}:{{}}")).collect();
        return Err(format!(
            "invalid service {unknown:?} in service list map[{}]",
            list.join(" ")
        ));
    }
    config
        .validate()
        .map_err(|err| format!("config validation error: {err}"))?;
    match services
        .iter()
        .find(|name| !config.services.contains_key(**name))
    {
        Some(name) => Err(format!(
            "config validation error: {name:?} service is missing in config"
        )),
        None => Ok(()),
    }
}

fn start(global: &Parsed, local: &Parsed, env: Env<'_>) -> Outcome {
    if !local.args.is_empty() {
        return Outcome::fail(
            "ERROR: start command doesn't support arguments. Use --service flag instead.",
            1,
        );
    }
    let legacy = ["config", "env", "zone", "root"];
    if global.is_set("config-file") && legacy.iter().any(|name| global.is_set(name)) {
        return Outcome::fail(
            "ERROR: can not use --config, --env, --zone, or --root with --config-file",
            1,
        );
    }

    let mut stderr = String::new();
    let services: Vec<String> = if local.is_set("services") {
        stderr.push_str(
            "WARNING: --services flag is deprecated. Specify multiply --service flags instead.\n",
        );
        local
            .string("services")
            .split(',')
            .map(str::to_owned)
            .collect()
    } else {
        local.strings("service").to_vec()
    };

    let mut config = match load(&start_source(global), env) {
        Ok(config) => config,
        Err(err) => {
            let _ = write!(stderr, "Unable to load configuration: {err}.");
            return Outcome::fail(stderr, 1);
        }
    };
    let names = services.iter().map(String::as_str).collect();
    if let Err(err) = check_services(&mut config, &names) {
        let _ = write!(stderr, "Unable to create server. Error: {err}.");
        return Outcome::fail(stderr, 1);
    }

    let implemented = |service: &str| {
        IMPLEMENTED.iter().any(|name| name.as_str() == service)
            || (service == "worker" && crate::services::worker::is_enabled(env))
    };
    let missing: Vec<&str> = services
        .iter()
        .map(String::as_str)
        .filter(|service| !implemented(service))
        .collect();
    if !missing.is_empty() {
        let _ = write!(
            stderr,
            "Unable to start server. Error: not implemented in the Rust server: {}",
            missing.join(", ")
        );
        return Outcome::fail(stderr, 1);
    }
    let names: Vec<ServiceName> = services.iter().filter_map(|s| s.parse().ok()).collect();
    let allow_no_auth = global.bool("allow-no-auth");
    match startup::run(config, &names, allow_no_auth, &Implementations) {
        Ok(()) => {
            stderr.push_str("All services are stopped.");
            Outcome::fail(stderr, 0)
        }
        Err(error) => {
            stderr.push_str(&error);
            Outcome::fail(stderr, 1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Enough for the embedded configuration to load.
    const DATABASE: &[(&str, &str)] = &[
        ("DB", "postgres12"),
        ("POSTGRES_SEEDS", "db"),
        ("POSTGRES_PWD", "secret"),
    ];
    /// Declares the only service besides the worker that has no Rust implementation.
    const INTERNAL_FRONTEND: &[(&str, &str)] = &[("USE_INTERNAL_FRONTEND", "true")];

    fn run_with(args: &[&str], env: &[(&str, &str)]) -> Outcome {
        run_with_env(args, &[DATABASE, env].concat())
    }

    fn run_with_env(args: &[&str], env: &[(&str, &str)]) -> Outcome {
        let args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
        let lookup = |name: &str| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        };
        run(&args, &lookup)
    }

    #[track_caller]
    fn assert_missing(outcome: &Outcome, services: &str) {
        assert_eq!(outcome.code, 1);
        assert!(
            outcome
                .stderr
                .ends_with(&format!("not implemented in the Rust server: {services}")),
            "{outcome:?}"
        );
    }

    #[test]
    fn starts_default_services() {
        assert_missing(&run_with(&["start"], &[]), "worker");
    }

    #[test]
    fn service_flag_spellings() {
        for args in [
            ["start", "--service", "internal-frontend"].as_slice(),
            &["start", "-service", "internal-frontend"],
            &["start", "--svc=internal-frontend"],
            &["start", "-svc", "internal-frontend"],
        ] {
            let outcome = run_with(args, &[]);
            assert!(
                outcome
                    .stderr
                    .contains("\"internal-frontend\" service is missing")
            );
        }
        assert_missing(
            &run_with(
                &[
                    "start",
                    "--service",
                    "internal-frontend, worker",
                    "--service=matching",
                ],
                INTERNAL_FRONTEND,
            ),
            "worker",
        );
    }

    #[test]
    fn command_line_services_replace_environment() {
        let env = [
            ("TEMPORAL_SERVICES", "internal-frontend,matching"),
            INTERNAL_FRONTEND[0],
        ];
        let outcome = run_with(&["start"], &env[..1]);
        assert!(
            outcome
                .stderr
                .contains("\"internal-frontend\" service is missing")
        );
        assert_missing(&run_with(&["start", "--service", "worker"], &env), "worker");
    }

    #[test]
    fn deprecated_services_flag_wins() {
        let outcome = run_with(
            &[
                "start",
                "--service",
                "worker",
                "--services",
                "frontend,internal-frontend",
            ],
            &[],
        );
        assert!(
            outcome
                .stderr
                .starts_with("WARNING: --services flag is deprecated.")
        );
        assert!(
            outcome
                .stderr
                .contains("\"internal-frontend\" service is missing")
        );
    }

    #[test]
    fn unknown_service_is_rejected() {
        let outcome = run_with(&["start", "--service", "nope"], &[]);
        assert_eq!(outcome.code, 1);
        assert_eq!(
            outcome.stderr,
            "Unable to create server. Error: invalid service \"nope\" in service list map[nope:{}]."
        );
    }

    #[test]
    fn start_loads_the_configuration() {
        let outcome = run_with_env(&["start"], &[]);
        assert_eq!(outcome.code, 1);
        assert!(
            outcome.stderr.starts_with("Unable to load configuration: ")
                && outcome.stderr.contains("cassandra.hosts"),
            "{outcome:?}"
        );
        for args in [
            ["--config-file", "/nonexistent/a.yaml", "start"].as_slice(),
            &["--root", "/nonexistent", "--config", "/x", "start"],
        ] {
            let outcome = run_with(args, &[]);
            assert_eq!(outcome.code, 1);
            assert!(
                outcome.stderr.contains("Unable to load configuration: ")
                    && outcome.stderr.contains("/nonexistent"),
                "{outcome:?}"
            );
        }
        // Only declared when USE_INTERNAL_FRONTEND is set.
        assert_eq!(
            run_with(&["start", "--service", "internal-frontend"], &[]).stderr,
            "Unable to create server. Error: config validation error: \"internal-frontend\" service is missing in config."
        );
    }

    #[test]
    fn joins_paths_like_go() {
        for (root, path, want) in [
            (".", "config", "config"),
            (".", "/etc/temporal", "etc/temporal"),
            ("/srv/", "../x/./y", "/x/y"),
            ("", "", ""),
            (".", "", "."),
            ("a", "../../b", "../b"),
            ("/", "..", "/"),
        ] {
            assert_eq!(join(root, path), PathBuf::from(want), "{root} {path}");
        }
    }

    #[test]
    fn renders_configuration_with_masked_passwords() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../go/config");
        let outcome = run_with(
            &[
                "--config",
                dir,
                "--env",
                "development-postgres12",
                "render-config",
            ],
            &[],
        );
        assert_eq!((outcome.code, outcome.stderr.as_str()), (0, ""));
        assert!(outcome.stdout.contains("numHistoryShards: 4"));
        assert!(outcome.stdout.contains("******"));

        let outcome = run_with(&["--config", "/nonexistent", "render-config"], &[]);
        assert_eq!(outcome.code, 1);
        assert_eq!(
            outcome.stderr,
            "Unable to load configuration: no config files found in directory: /nonexistent"
        );
    }

    #[test]
    fn start_rejects_arguments() {
        let outcome = run_with(&["start", "history"], &[]);
        assert_eq!(outcome.code, 1);
        assert!(outcome.stderr.contains("doesn't support arguments"));
    }

    #[test]
    fn config_file_conflicts_with_legacy_flags() {
        for name in ["config", "env", "zone", "root"] {
            let flag = format!("--{name}");
            let outcome = run_with(&["--config-file", "a.yaml", &flag, "x", "start"], &[]);
            assert!(outcome.stderr.contains("can not use --config"), "{name}");
        }
        let outcome = run_with(
            &["start"],
            &[
                ("TEMPORAL_SERVER_CONFIG_FILE_PATH", "a.yaml"),
                ("TEMPORAL_AVAILABILTY_ZONE", "z"),
            ],
        );
        assert!(outcome.stderr.contains("can not use --config"));
    }

    #[test]
    fn allow_no_auth_environment_must_be_boolean() {
        let outcome = run_with(&["start"], &[("TEMPORAL_ALLOW_NO_AUTH", "maybe")]);
        assert_eq!(outcome.code, 1);
        assert!(
            outcome
                .stdout
                .starts_with("Incorrect Usage: could not parse \"maybe\"")
        );
        assert_missing(
            &run_with(
                &["start", "--service=worker"],
                &[("TEMPORAL_ALLOW_NO_AUTH", "")],
            ),
            "worker",
        );
    }

    #[test]
    fn go_flag_syntax_errors() {
        for (args, want) in [
            (
                ["--nope", "start"].as_slice(),
                "flag provided but not defined: -nope",
            ),
            (&["--config"], "flag needs an argument: -config"),
            (&["---x"], "bad flag syntax: ---x"),
            (
                &["--allow-no-auth=x"],
                "invalid boolean value \"x\" for -allow-no-auth: parse error",
            ),
            (
                &["-c", "a", "--config", "b"],
                "Cannot use two forms of the same flag: config c",
            ),
        ] {
            let outcome = run_with(args, &[]);
            assert_eq!((outcome.code, outcome.stderr.as_str()), (1, want));
        }
    }

    #[test]
    fn help_and_version() {
        assert!(run_with(&[], &[]).stdout.contains("COMMANDS:"));
        assert!(
            run_with(&["start", "-h"], &[])
                .stdout
                .contains("--service, --svc")
        );
        assert_eq!(
            run_with(&["-v"], &[]).stdout,
            format!("temporal version {SERVER_VERSION}\n")
        );
        assert_eq!(run_with(&["bogus"], &[]).code, 3);
    }

    #[test]
    fn unported_commands_fail() {
        let outcome = run_with(&["validate-dynamic-config"], &[]);
        assert_eq!(outcome.code, 1);
        assert!(outcome.stderr.contains("not implemented"));
    }

    #[test]
    fn version_matches_go_reference() {
        let go = include_str!("../../../../go/common/headers/version_checker.go");
        assert!(go.contains(&format!("ServerVersion = \"{SERVER_VERSION}\"")));
    }
}
