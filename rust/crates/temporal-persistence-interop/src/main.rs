//! Serves the Rust stores and managers on a Unix socket, so that Go's persistence test suites can
//! run against them. See `go/rust_stores_test.go` and `go/rust_managers_test.go` for the other side.
//!
//! A connection carries one JSON object per line: `{"method", "args"}` is answered by `{"result"}`
//! or `{"error"}`. `args` are Go's store requests in `encoding/json`'s default form. Closing the
//! connection cancels its call, as cancelling a context does in Go.
//!
//! Usage: `temporal-persistence-interop <socket> <sql config as JSON> <cluster name>`

mod dispatch;
mod go_json;
mod managers;
mod registries;
mod visibility;
mod workflow;

use std::sync::Arc;

use anyhow::Context as _;
use serde_json::{Value, json};
use temporal_config::{Sql, Tls};
use temporal_persistence::sql::SqlFactory;
use temporal_persistence::sql::db::{Db, args};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{UnixListener, UnixStream};

use dispatch::Stores;
use managers::Managers;
use registries::Registries;
use visibility::Visibility;

struct Server {
    db: Arc<Db>,
    stores: Stores,
    managers: Managers,
    visibility: Visibility,
    registries: Registries,
}

impl Server {
    async fn call(&self, method: &str, args: &Value) -> temporal_persistence::Result<Value> {
        if let Some(result) = self.managers.call(method, args).await {
            return result;
        }
        if let Some(result) = self.registries.call(method, args).await {
            return result;
        }
        match self.visibility.call(method, args).await {
            Some(result) => result,
            None => self.stores.call(method, args).await,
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

async fn serve(stream: UnixStream, server: Arc<Server>) -> anyhow::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    while let Some(line) = lines.next_line().await? {
        let request: Value = serde_json::from_str(&line)?;
        let method = request["method"].as_str().context("no method")?;
        // A dedicated eval connection owns this transaction. Disconnecting
        // also releases the lock if the Go test fails before the rollback.
        if method == "Queue.HoldAckForRollback" {
            let mut tx = server.db.begin(method).await?;
            let rows = tx
                .exec(
                    "UPDATE queue_metadata SET data = ?, data_encoding = ?, version = version + 1 \
                     WHERE queue_type = 1 AND version = 0",
                    args![&b"discard"[..], "Proto3"],
                )
                .await?;
            anyhow::ensure!(rows == 1, "expected one provisional acknowledgment");
            write.write_all(b"held\n").await?;
            let command = lines.next_line().await?;
            tx.rollback().await?;
            anyhow::ensure!(command.as_deref() == Some("rollback"), "expected rollback");
            write.write_all(b"rolled back\n").await?;
            return Ok(());
        }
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
    let config = sql_config(&serde_json::from_str(config)?);
    let factory = Arc::new(SqlFactory::new(&config, cluster_name).await?);
    let server = Arc::new(Server {
        db: factory.db().clone(),
        stores: Stores::new(&*factory)?,
        visibility: Visibility::new(config),
        managers: Managers::new(factory.clone(), cluster_name)?,
        registries: Registries::new(factory, cluster_name)?,
    });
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
