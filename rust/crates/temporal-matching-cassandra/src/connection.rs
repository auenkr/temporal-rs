use super::*;
use scylla::client::{execution_profile::ExecutionProfile, session_builder::SessionBuilder};
use scylla::statement::{Consistency, SerialConsistency};
use std::time::Duration;
use temporal_config::Cassandra;

pub async fn connect(config: &Cassandra) -> Result<Arc<Session>> {
    let settings = config
        .consistency
        .as_ref()
        .and_then(|store| store.default.as_ref());
    if config.tls.as_ref().is_some_and(|tls| tls.enabled)
        || !config.allowed_authenticators.is_empty()
        || config.address_translator.is_some()
        || config.disable_initial_host_lookup
        || !config.datacenter.is_empty()
        || config.max_conns != 0
        || settings.is_some_and(|value| {
            !(value.consistency.is_empty()
                || value.consistency.eq_ignore_ascii_case("LOCAL_QUORUM"))
                || !(value.serial_consistency.is_empty()
                    || value
                        .serial_consistency
                        .eq_ignore_ascii_case("LOCAL_SERIAL"))
        })
    {
        return Err(PersistenceError::Unimplemented("Cassandra Matching requires default discovery, pooling and local quorum/serial consistency, without TLS, authenticator filters or address translation".into()));
    }
    let port = if config.port == 0 {
        9042
    } else {
        u16::try_from(config.port)
            .map_err(|_| PersistenceError::InvalidArgument("invalid Cassandra port".into()))?
    };
    let connect_timeout = if config.connect_timeout.0 > 0 {
        config.connect_timeout.to_std()
    } else {
        Duration::from_secs(10)
    };
    let timeout = if config.timeout.0 > 0 {
        config.timeout.to_std()
    } else {
        connect_timeout
    };
    if config.write_timeout.0 > 0 && config.write_timeout.to_std() != timeout {
        return Err(PersistenceError::Unimplemented(
            "separate Cassandra write timeout".into(),
        ));
    }
    let profile = ExecutionProfile::builder()
        .consistency(Consistency::LocalQuorum)
        .serial_consistency(Some(SerialConsistency::LocalSerial))
        .request_timeout(Some(timeout))
        .build();
    let mut builder = SessionBuilder::new()
        .connection_timeout(connect_timeout)
        .default_execution_profile_handle(profile.into_handle());
    for host in config
        .hosts
        .split(',')
        .map(str::trim)
        .filter(|host| !host.is_empty())
    {
        let address = match host.parse::<std::net::IpAddr>() {
            Ok(ip) => std::net::SocketAddr::new(ip, port).to_string(),
            Err(_) => format!("{host}:{port}"),
        };
        builder = builder.known_node(address);
    }
    if !config.user.is_empty() || !config.password.is_empty() {
        builder = builder.user(&config.user, &config.password);
    }
    let session = builder.build().await.map_err(unavailable)?;
    session
        .use_keyspace(&config.keyspace, false)
        .await
        .map_err(unavailable)?;
    let result = session
        .query_unpaged(
            "SELECT curr_version FROM schema_version WHERE keyspace_name=?",
            (&config.keyspace,),
        )
        .await
        .map_err(unavailable)?;
    let (version,) = result
        .into_rows_result()
        .map_err(unavailable)?
        .first_row::<(String,)>()
        .map_err(unavailable)?;
    let parts = version
        .trim()
        .trim_start_matches('v')
        .split('.')
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    if parts.len() > 3 || parts.as_slice() < &[1, 13] {
        return Err(unavailable(format!(
            "Cassandra schema {version} is incompatible; expected at least 1.13"
        )));
    }
    Ok(Arc::new(session))
}
