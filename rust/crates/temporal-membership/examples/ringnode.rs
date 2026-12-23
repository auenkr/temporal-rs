//! Runs a membership monitor by itself, for tests with other implementations. It does the same as its Go
//! counterpart, `interop/ringnode.go.txt`: the argument is a JSON configuration, and every line of standard
//! input is a command that gets a one-line answer.

use std::{
    collections::{HashMap, HashSet},
    error::Error,
    fs,
    net::IpAddr,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use temporal_membership::{
    ClusterMember, ClusterMembershipStore, GetClusterMembersRequest, GetClusterMembersResponse,
    HostInfo, Monitor, MonitorConfig, PruneClusterMembershipRequest, RingpopMonitor, ServiceName,
    StoreError, UpsertClusterMembershipRequest,
};
use temporal_tchannel::{Channel, ChannelOptions, TlsOptions};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    sync::mpsc,
};
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
};

#[derive(Deserialize)]
struct Config {
    ip: IpAddr,
    port: u16,
    service: String,
    services: HashMap<String, u16>,
    #[serde(default)]
    cluster_id: String,
    /// A directory shared by all nodes, or the `postgres://` address of a Temporal database.
    store: String,
    /// Directory with ca.pem, cert.pem and key.pem.
    #[serde(default)]
    tls: String,
    #[serde(default)]
    align_seconds: u64,
    #[serde(default)]
    window_seconds: u64,
}

#[derive(Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
enum Request {
    Members {
        service: String,
    },
    Lookup {
        service: String,
        keys: Vec<String>,
        n: usize,
    },
    Events,
    Reachable,
    Drain {
        on: bool,
    },
    Evict,
    EvictAt {
        at: u64,
        window_seconds: u64,
    },
    Stop,
}

type Result<T, E = Box<dyn Error + Send + Sync>> = std::result::Result<T, E>;

/// Keeps one file per host.
struct DirStore(PathBuf);

#[derive(Serialize, Deserialize)]
struct Record {
    role: i32,
    address: IpAddr,
    port: u16,
    session_start: u64,
    heartbeat: u64,
    expiry: u64,
}

fn to_millis(time: SystemTime) -> u64 {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    since.as_millis() as u64
}

fn from_millis(millis: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(millis)
}

fn to_hex(id: [u8; 16]) -> String {
    id.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn from_hex(text: &str) -> Result<[u8; 16]> {
    Ok(u128::from_str_radix(text, 16)?.to_be_bytes())
}

#[async_trait]
impl ClusterMembershipStore for DirStore {
    async fn get_cluster_members(
        &self,
        request: GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, StoreError> {
        let within = request.last_heartbeat_within.unwrap_or(Duration::MAX);
        let mut members = Vec::new();
        for entry in fs::read_dir(&self.0)? {
            let path = entry?.path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let record: Record = serde_json::from_slice(&fs::read(&path)?)?;
            let last_heartbeat = from_millis(record.heartbeat);
            if last_heartbeat.elapsed().unwrap_or_default() > within {
                continue;
            }
            let id = path.file_stem().unwrap_or_default().to_string_lossy();
            members.push(ClusterMember {
                role: record.role,
                host_id: from_hex(&id)?,
                rpc_address: record.address,
                rpc_port: record.port,
                session_start: from_millis(record.session_start),
                last_heartbeat,
                record_expiry: from_millis(record.expiry),
            });
        }
        Ok(GetClusterMembersResponse {
            members,
            next_page_token: Vec::new(),
        })
    }

    async fn upsert_cluster_membership(
        &self,
        request: UpsertClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        let now = SystemTime::now();
        let record = Record {
            role: request.role,
            address: request.rpc_address,
            port: request.rpc_port,
            session_start: to_millis(request.session_start),
            heartbeat: to_millis(now),
            expiry: to_millis(now + request.record_expiry),
        };
        let path = self.0.join(to_hex(request.host_id));
        fs::write(path.with_extension("tmp"), serde_json::to_vec(&record)?)?;
        fs::rename(path.with_extension("tmp"), path.with_extension("json"))?;
        Ok(())
    }

    async fn prune_cluster_membership(
        &self,
        _: PruneClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        Ok(())
    }
}

/// Uses the table of a real Temporal server, through psql. The persistence crate will do this properly.
struct PostgresStore(String);

impl PostgresStore {
    fn query(&self, sql: &str) -> Result<String> {
        let mut psql = Command::new("psql");
        psql.args([&self.0, "-AtX", "-F", " ", "-v", "ON_ERROR_STOP=1"]);
        let output = psql.args(["-c", sql]).output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into());
        }
        Ok(String::from_utf8(output.stdout)?)
    }
}

#[async_trait]
impl ClusterMembershipStore for PostgresStore {
    async fn get_cluster_members(
        &self,
        request: GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse, StoreError> {
        let within = request.last_heartbeat_within.unwrap_or(Duration::MAX);
        let since = to_millis(SystemTime::now()).saturating_sub(within.as_millis() as u64);
        let millis = |column| format!("(extract(epoch from {column}) * 1000)::bigint");
        let rows = self.query(&format!(
            "SELECT role, encode(host_id, 'hex'), rpc_address, rpc_port, {}, {}, {} \
             FROM cluster_membership WHERE membership_partition = 0 AND {} > {since}",
            millis("session_start"),
            millis("last_heartbeat"),
            millis("record_expiry"),
            millis("last_heartbeat"),
        ))?;
        let mut members = Vec::new();
        for row in rows.lines() {
            let columns: Vec<_> = row.split(' ').collect();
            let &[role, id, address, port, start, heartbeat, expiry] = columns.as_slice() else {
                return Err(format!("unexpected row {row:?}").into());
            };
            members.push(ClusterMember {
                role: role.parse()?,
                host_id: from_hex(id)?,
                rpc_address: address.parse()?,
                rpc_port: port.parse()?,
                session_start: from_millis(start.parse()?),
                last_heartbeat: from_millis(heartbeat.parse()?),
                record_expiry: from_millis(expiry.parse()?),
            });
        }
        Ok(GetClusterMembersResponse {
            members,
            next_page_token: Vec::new(),
        })
    }

    async fn upsert_cluster_membership(
        &self,
        request: UpsertClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        let now = SystemTime::now();
        let time = |time| {
            let millis = to_millis(time);
            format!("to_timestamp({millis} / 1000.0) AT TIME ZONE 'UTC'")
        };
        self.query(&format!(
            "INSERT INTO cluster_membership (membership_partition, host_id, rpc_address, rpc_port, role, \
             session_start, last_heartbeat, record_expiry) \
             VALUES (0, decode('{}', 'hex'), '{}', {}, {}, {}, {}, {}) \
             ON CONFLICT (membership_partition, host_id) DO UPDATE SET \
             last_heartbeat = EXCLUDED.last_heartbeat, record_expiry = EXCLUDED.record_expiry",
            to_hex(request.host_id),
            request.rpc_address,
            request.rpc_port,
            request.role,
            time(request.session_start),
            time(now),
            time(now + request.record_expiry),
        ))?;
        Ok(())
    }

    async fn prune_cluster_membership(
        &self,
        _: PruneClusterMembershipRequest,
    ) -> Result<(), StoreError> {
        Ok(())
    }
}

fn load_tls(dir: &Path) -> Result<TlsOptions> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let certs = || -> Result<Vec<_>> {
        let certs = CertificateDer::pem_file_iter(dir.join("cert.pem"))?;
        Ok(certs.collect::<Result<_, _>>()?)
    };
    let key = || PrivateKeyDer::from_pem_file(dir.join("key.pem"));
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(dir.join("ca.pem"))?)?;
    let roots = Arc::new(roots);
    let verifier =
        WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build()?;
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs()?, key()?)?;
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_client_auth_cert(certs()?, key()?)?;
    Ok(TlsOptions {
        server: Arc::new(server),
        client: Arc::new(client),
        server_name: Some("internode".into()),
    })
}

fn addresses(hosts: &[HostInfo]) -> Vec<&str> {
    hosts.iter().map(HostInfo::address).collect()
}

async fn answer(
    monitor: &RingpopMonitor,
    events: &Mutex<Vec<Value>>,
    request: Request,
) -> Result<Value> {
    Ok(match request {
        Request::Members { service } => {
            let resolver = monitor.resolver(service.parse()?)?;
            let available = resolver.available_members();
            let available: HashSet<_> = addresses(&available).into_iter().collect();
            let members = resolver.members();
            let members = addresses(&members).into_iter();
            members
                .map(|a| json!({"address": a, "draining": !available.contains(a)}))
                .collect()
        }
        Request::Lookup { service, keys, n } => {
            let resolver = monitor.resolver(service.parse()?)?;
            let rows = keys.iter().map(|key| {
                let hosts = resolver.lookup_n(key, n);
                let next = resolver.next_lookup_change(key, n);
                let next = next.map_or(0, |next| {
                    next.duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos() as u64
                });
                json!({"hosts": addresses(&hosts), "next_change": next})
            });
            rows.collect()
        }
        Request::Events => Value::Array(std::mem::take(&mut events.lock().unwrap())),
        Request::Reachable => json!(monitor.reachable_members()?),
        Request::Drain { on } => {
            monitor.set_draining(on)?;
            Value::Null
        }
        Request::Evict => {
            monitor.evict_self().await?;
            Value::Null
        }
        Request::EvictAt { at, window_seconds } => {
            let window = Duration::from_secs(window_seconds);
            let at = UNIX_EPOCH + Duration::from_secs(at);
            json!(monitor.evict_self_at(at, window).await?.as_millis() as u64)
        }
        Request::Stop => {
            monitor.stop().await;
            Value::Null
        }
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let config = std::env::args().nth(1);
    let config: Config = serde_json::from_str(&config.ok_or("missing configuration")?)?;

    let mut options = ChannelOptions::default();
    if !config.tls.is_empty() {
        options.tls = Some(load_tls(config.tls.as_ref())?);
    }
    let channel = Channel::new(format!("{}-ringpop", config.service), options);
    channel.serve(TcpListener::bind((config.ip, config.port)).await?)?;

    let store: Arc<dyn ClusterMembershipStore> = if config.store.starts_with("postgres://") {
        Arc::new(PostgresStore(config.store))
    } else {
        Arc::new(DirStore(config.store.into()))
    };
    let ports = config.services.iter();
    let ports = ports.map(|(name, port)| Ok((name.parse()?, *port)));
    let ports: HashMap<ServiceName, u16> = ports.collect::<Result<_>>()?;
    let services: Vec<_> = ports.keys().copied().collect();
    let service: ServiceName = config.service.parse()?;
    let id = Some(config.cluster_id.as_str()).filter(|id| !id.is_empty());
    let monitor = MonitorConfig {
        app: MonitorConfig::app_name(id),
        join_alignment: Duration::from_secs(config.align_seconds),
        // Go has this setting for matching only.
        join_window: Duration::from_secs(if service == ServiceName::Matching {
            config.window_seconds
        } else {
            0
        }),
        ..MonitorConfig::new(service, ports)
    };
    let monitor = RingpopMonitor::new(monitor, channel.clone(), store);

    let events = Arc::new(Mutex::new(Vec::new()));
    for service in services {
        let (sender, mut receiver) = mpsc::channel(100);
        monitor.resolver(service)?.add_listener("test", sender)?;
        let events = events.clone();
        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                events.lock().unwrap().push(json!({
                    "service": service.as_str(),
                    "added": addresses(&event.added),
                    "removed": addresses(&event.removed),
                    "changed": addresses(&event.changed),
                }));
            }
        });
    }

    monitor.start().await?;
    println!("{}", json!({"ready": true}));
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let request: Request = serde_json::from_str(&line)?;
        let stop = matches!(request, Request::Stop);
        let response = match answer(&monitor, &events, request).await {
            Ok(result) => json!({"result": result}),
            Err(err) => json!({"error": err.to_string()}),
        };
        if stop {
            channel.close();
        }
        println!("{response}");
    }
    Ok(())
}
