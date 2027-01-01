//! Scanner polling is namespaced, but its task manager can delete across the whole store.
use std::net::{Ipv4Addr, SocketAddrV4};

#[cfg(any(test, feature = "worker-batch"))]
use temporal_config::Persistence;
use temporal_config::Sql;

// PostgreSQL trims attribute keys and can replace the host and port, even
// with a socket path. Neither scanner needs connection overrides.
pub(super) fn isolated_endpoint(sql: &Sql) -> bool {
    matches!(
        sql.plugin_name.as_str(),
        "postgres12" | "postgres12_pgx" | "mysql8"
    ) && sql.connect_protocol == "tcp"
        && sql.connect_attributes.is_empty()
        && sql
            .connect_addr
            .parse::<SocketAddrV4>()
            .is_ok_and(|addr| addr.ip() == &Ipv4Addr::LOCALHOST && addr.port() != 0)
}

#[cfg(any(test, feature = "worker-batch"))]
pub(super) fn enabled(
    stores: &Persistence,
    opted_in: bool,
    scanner_enabled: bool,
) -> Result<bool, String> {
    if !opted_in || !scanner_enabled {
        return Ok(false);
    }
    let sql = stores
        .data_stores
        .get(&stores.default_store)
        .and_then(|store| store.sql.as_ref())
        .ok_or("task queue scanner requires a disposable SQL default store")?;
    if !isolated_endpoint(sql)
        || !matches!(
            sql.database_name.as_str(),
            "temporal_scanner_eval" | "temporal_global_scanner_eval"
        )
    {
        return Err(
            "task queue scanner requires a disposable temporal_scanner_eval or temporal_global_scanner_eval database on 127.0.0.1 over TCP without connection attributes".into(),
        );
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_config::DataStore;

    fn fixture() -> Sql {
        Sql {
            plugin_name: "postgres12".into(),
            database_name: "temporal_global_scanner_eval".into(),
            connect_protocol: "tcp".into(),
            connect_addr: "127.0.0.1:5432".into(),
            ..Default::default()
        }
    }

    fn stores(sql: Sql) -> Persistence {
        let store = DataStore {
            sql: Some(sql),
            ..Default::default()
        };
        Persistence {
            default_store: "tasks".into(),
            data_stores: [("tasks".into(), store)].into(),
            ..Default::default()
        }
    }

    #[test]
    fn disabled_skips_validation() {
        let missing = Persistence::default();
        assert_eq!(enabled(&missing, false, true), Ok(false));
        assert_eq!(enabled(&missing, true, false), Ok(false));
        assert!(enabled(&missing, true, true).is_err());
    }

    #[test]
    fn accepts_disposable_fixtures_only() {
        assert_eq!(enabled(&stores(fixture()), true, true), Ok(true));
        for plugin in ["postgres12", "postgres12_pgx", "mysql8"] {
            let sql = Sql {
                plugin_name: plugin.into(),
                database_name: "temporal_scanner_eval".into(),
                ..fixture()
            };
            assert_eq!(enabled(&stores(sql), true, true), Ok(true));
        }
        let mut pgx = fixture();
        pgx.plugin_name = "postgres12_pgx".into();
        assert_eq!(enabled(&stores(pgx.clone()), true, true), Ok(true));
        pgx.database_name = "temporal".into();
        assert!(enabled(&stores(pgx), true, true).is_err());
        let mut config = stores(fixture());
        config.data_stores.insert(
            "other".into(),
            DataStore {
                sql: Some(Sql {
                    database_name: "temporal".into(),
                    ..fixture()
                }),
                ..Default::default()
            },
        );
        config.default_store = "other".into();
        assert!(enabled(&config, true, true).is_err());
    }

    #[test]
    fn rejects_remote_ambiguous_and_socket_targets() {
        for addr in [
            "192.0.2.1:5432",
            "127.0.0.1.example:5432",
            "127.0.0.1:5432,192.0.2.1:5432",
            "/run/postgresql",
            "127.0.0.1:0",
        ] {
            let sql = Sql {
                connect_addr: addr.into(),
                ..fixture()
            };
            assert!(enabled(&stores(sql), true, true).is_err());
        }
        for sql in [
            Sql {
                connect_protocol: "unix".into(),
                ..fixture()
            },
            Sql {
                plugin_name: "sqlite".into(),
                ..fixture()
            },
        ] {
            assert!(enabled(&stores(sql), true, true).is_err());
        }
    }

    #[test]
    fn rejects_connection_overrides_before_registration() {
        for (key, value) in [
            ("host", "192.0.2.1"),
            (" host ", "/run/postgresql"),
            ("port", "6432"),
            ("dbname", "temporal"),
            ("options", "-c search_path=other"),
        ] {
            let mut sql = fixture();
            sql.connect_attributes.insert(key.into(), value.into());
            assert!(enabled(&stores(sql.clone()), true, true).is_err());
            sql.plugin_name = "postgres12_pgx".into();
            assert!(enabled(&stores(sql), true, true).is_err());
        }
    }
}
