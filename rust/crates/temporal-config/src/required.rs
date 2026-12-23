use temporal_common::go::strconv;

use crate::{Config, Error};

/// Checks the fields that Go marks `validate:"nonzero"`, in every section that is present, and the
/// custom search attribute counts.
pub fn check(config: &Config) -> Result<(), Error> {
    let persistence = &config.persistence;
    let mut missing = Vec::new();
    let mut require = |path: String, is_set: bool| {
        if !is_set {
            missing.push(format!("{path}: zero value"));
        }
    };
    require(
        "persistence.defaultStore".into(),
        !persistence.default_store.is_empty(),
    );
    require(
        "persistence.numHistoryShards".into(),
        persistence.num_history_shards != 0,
    );
    for (name, store) in &persistence.data_stores {
        let mut require = |field: &str, value: &str| {
            require(
                format!("persistence.datastores.{name}.{field}"),
                !value.is_empty(),
            );
        };
        if let Some(cassandra) = &store.cassandra {
            require("cassandra.hosts", &cassandra.hosts);
            require("cassandra.keyspace", &cassandra.keyspace);
        }
        if let Some(sql) = &store.sql {
            require("sql.pluginName", &sql.plugin_name);
            require("sql.databaseName", &sql.database_name);
            require("sql.connectAddr", &sql.connect_addr);
            require("sql.connectProtocol", &sql.connect_protocol);
        }
    }
    if let Some(statsd) = config
        .global
        .metrics
        .as_ref()
        .and_then(|m| m.statsd.as_ref())
    {
        require(
            "global.metrics.statsd.hostPort".into(),
            !statsd.host_port.is_empty(),
        );
        require(
            "global.metrics.statsd.prefix".into(),
            !statsd.prefix.is_empty(),
        );
    }
    for (kind, count) in &config.visibility.persistence_custom_search_attributes {
        const KINDS: [&str; 7] = [
            "Text",
            "Keyword",
            "Int",
            "Double",
            "Bool",
            "Datetime",
            "KeywordList",
        ];
        if !KINDS.contains(&kind.as_str()) || !(0..=99).contains(count) {
            missing.push(format!(
                "visibility.persistenceCustomSearchAttributes: invalid entry {}: {count}",
                strconv::quote(kind)
            ));
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(Error::new(missing.join(", ")))
    }
}
