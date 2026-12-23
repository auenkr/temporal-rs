use std::collections::BTreeMap;
use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Instant;

use temporal_common::go::{Duration, Value, strconv};

use crate::{Error, FaultInjection, elasticsearch};

temporal_common::yaml_struct! {
    pub struct Persistence {
        pub default_store: String = "defaultStore",
        pub visibility_store: String = "visibilityStore",
        pub secondary_visibility_store: String = "secondaryVisibilityStore",
        pub num_history_shards: i32 = "numHistoryShards",
        pub data_stores: BTreeMap<String, DataStore> = "datastores",
    }

    pub struct DataStore {
        pub fault_injection: Option<FaultInjection> = "faultInjection",
        pub cassandra: Option<Cassandra> = "cassandra",
        pub sql: Option<Sql> = "sql",
        pub custom_data_store_config: Option<CustomDatastore> = "customDatastore",
        pub elasticsearch: Option<elasticsearch::Config> = "elasticsearch",
    }

    pub struct Cassandra {
        /// Comma-separated.
        pub hosts: String = "hosts",
        pub port: i64 = "port",
        pub user: String = "user",
        pub password: String = "password",
        pub allowed_authenticators: Vec<String> = "allowedAuthenticators",
        pub keyspace: String = "keyspace",
        pub datacenter: String = "datacenter",
        pub max_conns: i64 = "maxConns",
        pub connect_timeout: Duration = "connectTimeout",
        /// Defaults to `connect_timeout`.
        pub timeout: Duration = "timeout",
        /// Defaults to `timeout`.
        pub write_timeout: Duration = "writeTimeout",
        pub tls: Option<Tls> = "tls",
        pub consistency: Option<CassandraStoreConsistency> = "consistency",
        pub disable_initial_host_lookup: bool = "disableInitialHostLookup",
        pub address_translator: Option<CassandraAddressTranslator> = "addressTranslator",
    }

    /// TLS settings of Cassandra, SQL and Elasticsearch connections.
    pub struct Tls {
        pub enabled: bool = "enabled",
        pub cert_file: String = "certFile",
        pub key_file: String = "keyFile",
        pub ca_file: String = "caFile",
        pub enable_host_verification: bool = "enableHostVerification",
        pub server_name: String = "serverName",
        /// Base64 of the PEM text; exclusive with `cert_file`.
        pub cert_data: String = "certData",
        pub key_data: String = "keyData",
        pub ca_data: String = "caData",
    }

    pub struct CassandraStoreConsistency {
        pub default: Option<CassandraConsistencySettings> = "default",
    }

    pub struct CassandraConsistencySettings {
        pub consistency: String = "consistency",
        pub serial_consistency: String = "serialConsistency",
    }

    pub struct CassandraAddressTranslator {
        pub translator: String = "translator",
        pub options: BTreeMap<String, String> = "options",
    }

    pub struct Sql {
        pub user: String = "user",
        pub password: String = "password",
        /// Program whose output is the password; exclusive with `password`.
        pub password_command: Option<PasswordCommand> = "passwordCommand",
        pub plugin_name: String = "pluginName",
        pub database_name: String = "databaseName",
        pub connect_addr: String = "connectAddr",
        pub connect_protocol: String = "connectProtocol",
        pub connect_attributes: BTreeMap<String, String> = "connectAttributes",
        pub max_conns: i64 = "maxConns",
        pub max_idle_conns: i64 = "maxIdleConns",
        pub max_conn_lifetime: Duration = "maxConnLifetime",
        /// Number of partitions scanned one after another when listing task queues.
        pub task_scan_partitions: i64 = "taskScanPartitions",
        pub tls: Option<Tls> = "tls",
    }

    pub struct PasswordCommand {
        pub command: String = "command",
        pub args: Vec<String> = "args",
        /// Defaults to 30 seconds.
        pub timeout: Duration = "timeout",
    }

    pub struct CustomDatastore {
        pub name: String = "name",
        pub index_name: String = "indexName",
        pub options: BTreeMap<String, Value> = "options",
    }
}

fn persistence_error(message: impl std::fmt::Display) -> Error {
    Error::new(format!("persistence config error: {message}"))
}

impl Persistence {
    /// Checks the stores that are in use and fills in SQL defaults.
    pub fn validate(&mut self) -> Result<(), Error> {
        if self.visibility_store.is_empty() {
            return Err(persistence_error("visibilityStore must be specified"));
        }
        if !self.secondary_visibility_store.is_empty() {
            self.validate_dual_visibility()?;
        }
        for name in [
            &self.default_store,
            &self.visibility_store,
            &self.secondary_visibility_store,
        ] {
            if name.is_empty() && !std::ptr::eq(name, &self.default_store) {
                continue;
            }
            let quoted = strconv::quote(name);
            let store = self.data_stores.get_mut(name).ok_or_else(|| {
                persistence_error(format_args!("missing config for datastore {quoted}"))
            })?;
            store
                .validate()
                .map_err(|e| persistence_error(format_args!("datastore {quoted}: {e}")))?;
        }
        Ok(())
    }

    fn validate_dual_visibility(&self) -> Result<(), Error> {
        let none = DataStore::default();
        let primary = self
            .data_stores
            .get(&self.visibility_store)
            .unwrap_or(&none);
        let secondary = self
            .data_stores
            .get(&self.secondary_visibility_store)
            .unwrap_or(&none);
        let custom = primary.custom_data_store_config.is_some()
            || secondary.custom_data_store_config.is_some();
        if !custom && primary.elasticsearch.is_some() != secondary.elasticsearch.is_some() {
            return Err(persistence_error(
                "cannot set visibilityStore and secondaryVisibilityStore with different datastore types",
            ));
        }
        let has_secondary_index = |store: &DataStore| {
            let elasticsearch = store.elasticsearch.as_ref();
            elasticsearch.is_some_and(|es| !es.secondary_visibility_index().is_empty())
        };
        if has_secondary_index(primary) {
            return Err(persistence_error(
                "cannot set secondaryVisibilityStore when visibilityStore is setting Elasticsearch secondary visibility index",
            ));
        }
        if has_secondary_index(secondary) {
            return Err(persistence_error(format_args!(
                "secondary visibility datastore {} cannot set secondary_visibility",
                strconv::quote(&self.secondary_visibility_store)
            )));
        }
        Ok(())
    }

    pub fn visibility_store_config(&self) -> DataStore {
        self.data_stores
            .get(&self.visibility_store)
            .cloned()
            .unwrap_or_default()
    }

    /// The secondary visibility store, which is either a separate store or a second index of the
    /// primary Elasticsearch store. Empty if there is none.
    pub fn secondary_visibility_store_config(&self) -> DataStore {
        if !self.secondary_visibility_store.is_empty() {
            return self
                .data_stores
                .get(&self.secondary_visibility_store)
                .cloned()
                .unwrap_or_default();
        }
        let mut store = self.visibility_store_config();
        if let Some(es) = &mut store.elasticsearch {
            let index = es.secondary_visibility_index().to_owned();
            if !index.is_empty() {
                es.indices = BTreeMap::from([(elasticsearch::VISIBILITY_INDEX.to_owned(), index)]);
                return store;
            }
        }
        DataStore::default()
    }

    pub fn is_sql_visibility_store(&self) -> bool {
        [&self.visibility_store, &self.secondary_visibility_store]
            .into_iter()
            .any(|name| {
                !name.is_empty()
                    && self
                        .data_stores
                        .get(name)
                        .is_some_and(|store| store.sql.is_some())
            })
    }

    pub fn is_custom_visibility_store(&self) -> bool {
        self.visibility_store_config()
            .custom_data_store_config
            .is_some()
            || self
                .secondary_visibility_store_config()
                .custom_data_store_config
                .is_some()
    }

    /// `sql` or `nosql`, by the default store.
    pub fn default_store_type(&self) -> &'static str {
        match self.data_stores.get(&self.default_store) {
            Some(store) if store.sql.is_some() => "sql",
            _ => "nosql",
        }
    }
}

impl DataStore {
    /// The name that identifies this store as a visibility index.
    pub fn index_name(&self) -> &str {
        if let Some(sql) = &self.sql {
            &sql.database_name
        } else if let Some(cassandra) = &self.cassandra {
            &cassandra.keyspace
        } else if let Some(es) = &self.elasticsearch {
            es.visibility_index()
        } else if let Some(custom) = &self.custom_data_store_config {
            &custom.index_name
        } else {
            ""
        }
    }

    pub fn validate(&mut self) -> Result<(), Error> {
        let configured = [
            self.sql.is_some(),
            self.cassandra.is_some(),
            self.custom_data_store_config.is_some(),
            self.elasticsearch.is_some(),
        ];
        if configured.into_iter().filter(|c| *c).count() != 1 {
            return Err(Error::new(
                "must provide config for one and only one datastore: elasticsearch, cassandra, sql or custom store",
            ));
        }
        if let Some(sql) = &mut self.sql {
            if sql.task_scan_partitions == 0 {
                sql.task_scan_partitions = 1;
            }
            sql.validate()?;
        }
        if let Some(consistency) = self.cassandra.as_ref().and_then(|c| c.consistency.as_ref())
            && let Some(settings) = &consistency.default
        {
            settings.validate()?;
        }
        if let Some(es) = &self.elasticsearch {
            es.validate()?;
        }
        Ok(())
    }
}

impl CassandraConsistencySettings {
    fn validate(&self) -> Result<(), Error> {
        const LEVELS: [&str; 9] = [
            "ANY",
            "ONE",
            "TWO",
            "THREE",
            "QUORUM",
            "ALL",
            "LOCAL_QUORUM",
            "EACH_QUORUM",
            "LOCAL_ONE",
        ];
        let level = self.consistency.to_uppercase();
        if !level.is_empty() && !LEVELS.contains(&level.as_str()) {
            return Err(Error::new(format!(
                "bad cassandra consistency: invalid consistency {}",
                strconv::quote(&level)
            )));
        }
        let serial = self.serial_consistency.to_uppercase();
        if !serial.is_empty() && serial != "SERIAL" && serial != "LOCAL_SERIAL" {
            return Err(Error::new(format!(
                "bad cassandra serial consistency: invalid consistency {}",
                strconv::quote(&serial)
            )));
        }
        Ok(())
    }
}

impl Sql {
    fn validate(&self) -> Result<(), Error> {
        let Some(command) = &self.password_command else {
            return Ok(());
        };
        if !self.password.is_empty() {
            return Err(Error::new(
                "passwordCommand and password are mutually exclusive",
            ));
        }
        if command.command.is_empty() {
            return Err(Error::new("passwordCommand.command must not be empty"));
        }
        Ok(())
    }

    /// The configured password, or the output of `password_command` without trailing line ends.
    ///
    /// Blocks while the command runs, so async callers need `spawn_blocking`.
    pub fn resolve_password(&self) -> Result<String, Error> {
        match &self.password_command {
            None => Ok(self.password.clone()),
            Some(command) => command.run().map_err(|e| {
                Error::new(format!(
                    "passwordCommand {} [{}] failed: {e}",
                    strconv::quote(&command.command),
                    command.args.join(" ")
                ))
            }),
        }
    }
}

impl PasswordCommand {
    fn run(&self) -> Result<String, Error> {
        const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
        /// How long to wait for output after the process ends, since a child that inherited the
        /// pipe can keep it open.
        const WAIT_DELAY: std::time::Duration = std::time::Duration::from_secs(5);
        const POLL: std::time::Duration = std::time::Duration::from_millis(10);

        let io = |e: std::io::Error| Error::new(e.to_string());
        let timeout = if self.timeout.is_zero() {
            DEFAULT_TIMEOUT
        } else {
            self.timeout
        };
        let deadline = Instant::now() + timeout.to_std();
        let mut child = Command::new(&self.command)
            .args(&self.args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(io)?;
        let stdout = read_all(child.stdout.take());
        let stderr = read_all(child.stderr.take());
        let status = loop {
            if let Some(status) = child.try_wait().map_err(io)? {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill().map_err(io)?;
                break child.wait().map_err(io)?;
            }
            std::thread::sleep(POLL);
        };
        let output = stdout.recv_timeout(WAIT_DELAY);
        if !status.success() {
            let stderr = stderr.recv_timeout(WAIT_DELAY).unwrap_or_default();
            let stderr = String::from_utf8_lossy(&stderr);
            return Err(Error::new(format!("{status} (stderr: {stderr})")));
        }
        let output = output.map_err(|_| Error::new("output pipe was not closed"))?;
        let output = String::from_utf8(output).map_err(|_| Error::new("output is not UTF-8"))?;
        Ok(output.trim_end_matches(['\n', '\r']).to_owned())
    }
}

fn read_all(pipe: Option<impl Read + Send + 'static>) -> mpsc::Receiver<Vec<u8>> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            // A failed read ends the output early, and the exit status reports the failure.
            let _ = pipe.read_to_end(&mut bytes);
        }
        let _ = sender.send(bytes);
    });
    receiver
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(script: &str, timeout: Duration) -> Sql {
        let args = vec!["-c".to_owned(), script.to_owned()];
        let command = PasswordCommand {
            command: "sh".into(),
            args,
            timeout,
        };
        Sql {
            password_command: Some(command),
            ..Sql::default()
        }
    }

    #[test]
    fn password_commands() {
        let run = |script| command(script, Duration::ZERO).resolve_password();
        assert_eq!(run("printf ' a b\\n\\r\\n'").unwrap(), " a b");
        let error = run("echo oops >&2; exit 3").unwrap_err().to_string();
        assert!(error.contains("oops") && error.contains('3'), "{error}");
        let start = Instant::now();
        assert!(
            command("exec sleep 60", Duration::from_millis(50))
                .resolve_password()
                .is_err()
        );
        assert!(start.elapsed() < std::time::Duration::from_secs(20));
        let fixed = Sql {
            password: "p".into(),
            ..Sql::default()
        };
        assert_eq!(fixed.resolve_password().unwrap(), "p");
    }
}
