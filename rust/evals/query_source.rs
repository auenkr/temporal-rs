//! Disposable counterpart to the querySource Go workflow. No production registration.
use std::{env, process, sync::Arc};

use serde::Deserialize;
use temporal_rpc::client::{Connection, Options, Target};
use temporal_workflow::{Error, Registry, value, worker};
use tokio_util::sync::CancellationToken;

#[derive(Deserialize)]
struct Member {
    #[serde(rename = "ID")]
    id: String,
    #[serde(rename = "Run")]
    run: String,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let namespace = env::var("SOURCE_NS").unwrap();
    assert_eq!(env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
    assert!(matches!(
        namespace.as_str(),
        "query-source-0" | "query-source-1" | "query-source-2" | "query-source-3"
    ));
    let mut registry = Registry::new();
    registry.workflow("querySource", |ctx, input| async move {
        let members: Vec<Member> = value::from_json(value::first(input.as_ref()))
            .map_err(|err| Error::application(err.to_string(), "", false))?;
        if members.len() != 11 {
            return Err(Error::application("expected eleven members", "", true).into());
        }
        for (i, member) in members.iter().enumerate() {
            if i == 3 {
                let resume = ctx.signal_channel("resume", |data| {
                    value::from_json::<bool>(value::first(data))
                });
                if resume.receive().await != Some(true) {
                    return Err(Error::application("missing resume signal", "", true).into());
                }
            }
            ctx.cancel_workflow(&member.id, &member.run).get().await?;
        }
        Ok(None)
    });
    let connection = Connection::new(Target::Host("127.0.0.1:7233".into()), Options::default())
        .expect("loopback Frontend");
    let identity = format!("rust-source-{}", process::id());
    let mut config = worker::WorkerConfig::new(&namespace, "source", &identity);
    config.cache = worker::WorkflowCache::new(0);
    worker::run(
        worker::Frontend::new(connection),
        config,
        Arc::new(registry),
        CancellationToken::new(),
    )
    .await
    .expect("source worker");
}
