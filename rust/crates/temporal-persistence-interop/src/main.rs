//! Serves the Rust stores and managers on a Unix socket, so that Go's persistence test suites can
//! run against them. See `go/rust_stores_test.go` and `go/rust_managers_test.go` for the other side.
//!
//! A connection carries one JSON object per line: `{"method", "args"}` is answered by `{"result"}`
//! or `{"error"}`. `args` are Go's store requests in `encoding/json`'s default form. Closing the
//! connection cancels its call, as cancelling a context does in Go.
//!
//! Usage: `temporal-persistence-interop <socket> <config as JSON> <cluster name>`. The config is
//! Go's `config.SQL`, or `{"Elasticsearch": {"URL", "Version", "Index"}}` for visibility only.

mod dispatch;
mod go_json;
mod managers;
mod visibility;

use std::sync::Arc;

use anyhow::Context as _;
use serde_json::{Value, json};
use temporal_config::{DataStore, Sql, Tls, elasticsearch};
use temporal_persistence::sql::SqlFactory;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{UnixListener, UnixStream};

use dispatch::Stores;
use managers::Managers;
use visibility::Visibility;

struct Server {
    /// `None` for Elasticsearch.
    persistence: Option<(Stores, Managers)>,
    visibility: Visibility,
}

impl Server {
    async fn call(&self, method: &str, args: &Value) -> temporal_persistence::Result<Value> {
        if let Some(result) = self.visibility.call(method, args).await {
            return result;
        }
        let (stores, managers) = self
            .persistence
            .as_ref()
            .expect("Elasticsearch has only visibility");
        match managers.call(method, args).await {
            Some(result) => result,
            None => stores.call(method, args).await,
        }
    }
}

/// Reads the fields of Go's `config.SQL` that the tests set.
fn sql_config(json: &Value) -> Sql {
    let text = |v: &Value, key: &str| v[key].as_str().unwrap_or_default().to_owned();
    let number = |key: &str| json[key].as_i64().unwrap_or_default();
    let tls = json["TLS"].is_object().then(|| {
        let tls = &json["TLS"];
        Tls {
            enabled: tls["Enabled"].as_bool().unwrap_or_default(),
            ca_file: text(tls, "CaFile"),
            cert_file: text(tls, "CertFile"),
            key_file: text(tls, "KeyFile"),
            enable_host_verification: tls["EnableHostVerification"].as_bool().unwrap_or_default(),
            server_name: text(tls, "ServerName"),
            ..Tls::default()
        }
    });
    let attributes = json["ConnectAttributes"].as_object();
    Sql {
        user: text(json, "User"),
        password: text(json, "Password"),
        plugin_name: text(json, "PluginName"),
        database_name: text(json, "DatabaseName"),
        connect_addr: text(json, "ConnectAddr"),
        connect_protocol: text(json, "ConnectProtocol"),
        connect_attributes: attributes
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_owned()))
            .collect(),
        max_conns: number("MaxConns"),
        max_idle_conns: number("MaxIdleConns"),
        task_scan_partitions: number("TaskScanPartitions"),
        tls,
        ..Sql::default()
    }
}

fn elasticsearch_config(json: &Value) -> anyhow::Result<elasticsearch::Config> {
    let text = |key: &str| json[key].as_str().context("incomplete config");
    let (scheme, host) = text("URL")?.split_once("://").context("not a URL")?;
    let mut config = elasticsearch::Config {
        version: text("Version")?.to_owned(),
        indices: [(
            elasticsearch::VISIBILITY_INDEX.to_owned(),
            text("Index")?.to_owned(),
        )]
        .into(),
        ..Default::default()
    };
    config.url.scheme = scheme.to_owned();
    config.url.host = host.to_owned();
    Ok(config)
}

async fn new_server(config: &Value, cluster_name: &str) -> anyhow::Result<Server> {
    if let Some(config) = config.get("Elasticsearch") {
        return Ok(Server {
            persistence: None,
            visibility: Visibility::new(DataStore {
                elasticsearch: Some(elasticsearch_config(config)?),
                ..DataStore::default()
            }),
        });
    }
    let config = sql_config(config);
    let factory = Arc::new(SqlFactory::new(&config, cluster_name).await?);
    Ok(Server {
        persistence: Some((
            Stores::new(&*factory)?,
            Managers::new(factory, cluster_name)?,
        )),
        visibility: Visibility::new(DataStore {
            sql: Some(config),
            ..DataStore::default()
        }),
    })
}

async fn serve(stream: UnixStream, server: Arc<Server>) -> anyhow::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    while let Some(line) = lines.next_line().await? {
        let request: Value = serde_json::from_str(&line)?;
        let method = request["method"].as_str().context("no method")?;
        let result = tokio::select! {
            result = server.call(method, &request["args"]) => result,
            // The client sends nothing until it has the answer, so this is the end of the stream.
            _ = lines.next_line() => return Ok(()),
        };
        let answer = match result {
            Ok(result) => json!({ "result": result }),
            Err(e) => json!({ "error": go_json::error(&e) }),
        };
        write.write_all(format!("{answer}\n").as_bytes()).await?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let [_, socket, config, cluster_name] = args.as_slice() else {
        anyhow::bail!("usage: temporal-persistence-interop <socket> <config> <cluster name>");
    };
    let server = Arc::new(new_server(&serde_json::from_str(config)?, cluster_name).await?);
    let listener = UnixListener::bind(socket)?;
    // The client waits for this line.
    println!("ready");
    loop {
        let (stream, _) = listener.accept().await?;
        let server = server.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(stream, server).await {
                eprintln!("connection failed: {e:#}");
            }
        });
    }
}
