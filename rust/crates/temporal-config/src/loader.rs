use std::io;
use std::path::{Path, PathBuf};

use temporal_common::go::{template, yaml};
use tracing::info;

use crate::{Config, required};

/// Environment variables that select the configuration.
pub mod env_var {
    pub const ROOT: &str = "TEMPORAL_ROOT";
    pub const CONFIG_DIR: &str = "TEMPORAL_CONFIG_DIR";
    pub const ENVIRONMENT: &str = "TEMPORAL_ENVIRONMENT";
    pub const AVAILABILITY_ZONE: &str = "TEMPORAL_AVAILABILITY_ZONE";
    /// Misspelled name that older releases used.
    pub const AVAILABILITY_ZONE_TYPO: &str = "TEMPORAL_AVAILABILTY_ZONE";
    pub const ALLOW_NO_AUTH: &str = "TEMPORAL_ALLOW_NO_AUTH";
    pub const CONFIG_FILE: &str = "TEMPORAL_SERVER_CONFIG_FILE_PATH";
}

/// The template used when the configuration comes only from environment variables.
pub const EMBEDDED_TEMPLATE: &str = include_str!("config_template_embedded.yaml");

/// Where to read the configuration from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// Environment variables only, through [`EMBEDDED_TEMPLATE`].
    Embedded,
    File(PathBuf),
    /// `base.yaml`, `<env>.yaml` and `<env>_<zone>.yaml` in a directory, later files overriding
    /// earlier ones. Files that do not exist are skipped. Empty values stand for the directory
    /// `config`, the environment `development` and no zone.
    Directory {
        dir: PathBuf,
        env: String,
        zone: String,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("could not read config file: {}. error: {source}", path.display())]
    Read { path: PathBuf, source: io::Error },
    #[error("error accessing config file {}: {source}", path.display())]
    Access { path: PathBuf, source: io::Error },
    #[error("no config files found in directory: {}", .0.display())]
    NotFound(PathBuf),
    #[error("failed to process config file {name}: {source}")]
    Template {
        name: String,
        source: template::Error,
    },
    #[error("failed to unmarshal config file {name}: {source}")]
    Decode { name: String, source: yaml::Error },
    #[error(transparent)]
    Required(#[from] crate::Error),
}

/// Loads the configuration and checks that required fields are set.
pub fn load(source: &Source) -> Result<Config, LoadError> {
    load_with_env(source, &|name| std::env::var(name).unwrap_or_default())
}

/// Like [`load`], with the environment that templates see.
pub fn load_with_env(source: &Source, env: &dyn Fn(&str) -> String) -> Result<Config, LoadError> {
    let mut config = Config::default();
    match source {
        Source::Embedded => {
            info!("Loading configuration from environment variables only");
            decode(
                EMBEDDED_TEMPLATE,
                "config_template_embedded.yaml",
                env,
                &mut config,
            )?;
        }
        Source::File(path) => load_file(path, env, &mut config)?,
        Source::Directory {
            dir,
            env: environment,
            zone,
        } => {
            let files = config_files(dir, environment, zone)?;
            info!(?files, "Loading config files");
            for file in files {
                load_file(&file, env, &mut config)?;
            }
        }
    }
    required::check(&config)?;
    Ok(config)
}

fn config_files(dir: &Path, env: &str, zone: &str) -> Result<Vec<PathBuf>, LoadError> {
    let dir = if dir.as_os_str().is_empty() {
        Path::new("config")
    } else {
        dir
    };
    let env = if env.is_empty() { "development" } else { env };
    let mut candidates = vec!["base.yaml".to_owned(), format!("{env}.yaml")];
    if !zone.is_empty() {
        candidates.push(format!("{env}_{zone}.yaml"));
    }
    let mut files = Vec::new();
    for candidate in candidates {
        let path = dir.join(candidate);
        match path.metadata() {
            Ok(_) => files.push(path),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(source) => return Err(LoadError::Access { path, source }),
        }
    }
    if files.is_empty() {
        Err(LoadError::NotFound(dir.to_owned()))
    } else {
        Ok(files)
    }
}

fn load_file(
    path: &Path,
    env: &dyn Fn(&str) -> String,
    config: &mut Config,
) -> Result<(), LoadError> {
    let text = std::fs::read_to_string(path).map_err(|source| LoadError::Read {
        path: path.to_owned(),
        source,
    })?;
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    decode(&text, &name, env, config)
}

fn decode(
    text: &str,
    name: &str,
    env: &dyn Fn(&str) -> String,
    config: &mut Config,
) -> Result<(), LoadError> {
    let rendered = render(text, name, env)?;
    yaml::unmarshal(&rendered, config).map_err(|source| LoadError::Decode {
        name: name.to_owned(),
        source,
    })
}

/// Renders a configuration file, if it enables templating.
pub fn render(text: &str, name: &str, env: &dyn Fn(&str) -> String) -> Result<String, LoadError> {
    if !is_template(text) {
        return Ok(text.to_owned());
    }
    info!(filename = name, "Processing config file as template");
    template::render(name, text, env).map_err(|source| LoadError::Template {
        name: name.to_owned(),
        source,
    })
}

/// Whether a comment line within the first kilobyte contains `enable-template`.
fn is_template(text: &str) -> bool {
    let head = &text.as_bytes()[..text.len().min(1024)];
    String::from_utf8_lossy(head).split('\n').any(|line| {
        let line = line.trim();
        line.starts_with('#') && line.contains("enable-template")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn embedded(vars: &[(&str, &str)]) -> Result<Config, LoadError> {
        load_with_env(&Source::Embedded, &|name| {
            let var = vars.iter().find(|(n, _)| *n == name);
            var.map_or(String::new(), |(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn embedded_template() {
        let vars = [
            ("DB", "postgres12"),
            ("POSTGRES_SEEDS", "db"),
            ("POSTGRES_PWD", "secret"),
        ];
        let mut config = embedded(&vars).unwrap();
        config.validate().unwrap();
        let sql = config.persistence.data_stores["default"]
            .sql
            .as_ref()
            .unwrap();
        assert_eq!(
            (sql.connect_addr.as_str(), sql.task_scan_partitions),
            ("db:5432", 1)
        );
        assert_eq!(config.services["frontend"].rpc.grpc_port, 7233);
        let yaml = config.to_masked_yaml();
        assert!(
            yaml.contains("password: \"******\"") && !yaml.contains("secret"),
            "{yaml}"
        );
    }

    #[test]
    fn required_fields() {
        let error = embedded(&[("DB", "cassandra")]).unwrap_err().to_string();
        assert_eq!(
            error,
            "persistence.datastores.default.cassandra.hosts: zero value"
        );
        assert!(
            matches!(embedded(&[("DB", "sqlite")]), Ok(config) if config.archival.history.state == "enabled")
        );
    }

    #[test]
    fn template_marker() {
        assert!(is_template("a: b\n  # x enable-template\n"));
        assert!(!is_template("a: b # enable-template\n"));
        assert!(!is_template(&format!(
            "{}\n# enable-template",
            "#".repeat(1010)
        )));
    }

    #[test]
    fn directories() {
        let source = Source::Directory {
            dir: "/nonexistent".into(),
            env: String::new(),
            zone: "a".into(),
        };
        assert!(matches!(load(&source), Err(LoadError::NotFound(_))));
    }
}
