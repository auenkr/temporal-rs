//! Finds the workflows that the primary visibility store has and a secondary Elasticsearch store
//! lacks, for example after a restart during an outage of the latter. With `--apply`, History writes
//! them again from its own database, page by page. Nothing is ever copied from store to store, so a
//! deleted workflow does not come back. See `doc/memory/elasticsearch-keys.md`.
//!
//! It works with Go and Rust servers. Reads must use the primary store and, for `--apply`, the
//! writing mode must be `dual`. The address is that of a Frontend without TLS.
//!
//! The exit status is 0 if nothing is missing in the end, 1 if something is and 2 after a failure.

use std::{
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, Instant},
};

use temporal_config::{Source, load};
use temporal_persistence_visibility::{
    elasticsearch::{BulkRequest, BulkTransport, HttpBulkTransport, document_id},
    elasticsearch_transport,
};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        workflowservice::v1::{
            DescribeNamespaceRequest, ListWorkflowExecutionsRequest,
            workflow_service_client::WorkflowServiceClient,
        },
    },
    server::api::adminservice::v1::{
        RefreshWorkflowTasksRequest, admin_service_client::AdminServiceClient,
    },
};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};

const USAGE: &str = "usage: reconcile_visibility --config <file> --namespace <name> \
    [--frontend http://127.0.0.1:7233] [--query <visibility query>] [--wait <seconds>] [--apply]";
/// Small enough that a bulk worker always has room for the writes of a page.
const PAGE: i32 = 200;
const ATTEMPTS: usize = 10;

struct Options {
    config: PathBuf,
    frontend: String,
    namespace: String,
    query: String,
    wait: Duration,
    apply: bool,
}

fn options(mut args: impl Iterator<Item = String>) -> Option<Options> {
    let mut options = Options {
        config: PathBuf::new(),
        frontend: "http://127.0.0.1:7233".into(),
        namespace: String::new(),
        query: String::new(),
        wait: Duration::from_secs(60),
        apply: false,
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => options.config = args.next()?.into(),
            "--frontend" => options.frontend = args.next()?,
            "--namespace" => options.namespace = args.next()?,
            "--query" => options.query = args.next()?,
            "--wait" => options.wait = Duration::from_secs(args.next()?.parse().ok()?),
            "--apply" => options.apply = true,
            _ => return None,
        }
    }
    let complete = !options.config.as_os_str().is_empty() && !options.namespace.is_empty();
    complete.then_some(options)
}

struct Secondary {
    transport: HttpBulkTransport,
    index: String,
}

impl Secondary {
    fn open(config: &Path) -> Result<Self, String> {
        let mut config = load(&Source::File(config.to_path_buf())).map_err(|e| e.to_string())?;
        config.validate().map_err(|e| e.to_string())?;
        let store = config.persistence.secondary_visibility_store_config();
        let es = store.elasticsearch;
        let es = es.ok_or("the configuration has no secondary Elasticsearch visibility store")?;
        Ok(Self {
            transport: elasticsearch_transport(&es)?,
            index: es.visibility_index().to_owned(),
        })
    }

    /// Keeps the runs without a document.
    async fn missing(
        &self,
        runs: Vec<WorkflowExecution>,
    ) -> Result<Vec<WorkflowExecution>, String> {
        if runs.is_empty() {
            return Ok(runs);
        }
        let lookups: Vec<_> = runs
            .iter()
            .map(|run| BulkRequest {
                index: self.index.clone(),
                id: document_id(&run.workflow_id, &run.run_id),
                version: 0,
                acknowledgement_key: String::new(),
                document: None,
            })
            .collect();
        let found = self.transport.existing(&lookups).await;
        let found = found.map_err(|e| format!("the secondary store does not answer: {e:?}"))?;
        let pairs = runs.into_iter().zip(found);
        Ok(pairs
            .filter_map(|(run, found)| (!found).then_some(run))
            .collect())
    }
}

struct History {
    admin: AdminServiceClient<Channel>,
    namespace_id: String,
}

impl History {
    /// Lets History create the tasks of these runs again. Returns those that still exist.
    async fn refresh(
        &mut self,
        runs: Vec<WorkflowExecution>,
    ) -> Result<Vec<WorkflowExecution>, String> {
        let mut existing = Vec::new();
        for run in runs {
            let request = RefreshWorkflowTasksRequest {
                namespace_id: self.namespace_id.clone(),
                execution: Some(run.clone()),
                ..Default::default()
            };
            let mut attempt = 1;
            loop {
                let Err(error) = self.admin.refresh_workflow_tasks(request.clone()).await else {
                    existing.push(run);
                    break;
                };
                match error.code() {
                    Code::NotFound => break,
                    Code::Unavailable | Code::ResourceExhausted if attempt < ATTEMPTS => {
                        attempt += 1;
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    _ => return Err(format!("refresh of {run:?} failed: {error}")),
                }
            }
        }
        Ok(existing)
    }
}

async fn reconcile(options: &Options) -> Result<bool, String> {
    let secondary = Secondary::open(&options.config)?;
    let endpoint = Endpoint::from_shared(options.frontend.clone()).map_err(|e| e.to_string())?;
    let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
    let mut client =
        WorkflowServiceClient::new(channel.clone()).max_decoding_message_size(128 << 20);
    let request = DescribeNamespaceRequest {
        namespace: options.namespace.clone(),
        ..Default::default()
    };
    let namespace = client.describe_namespace(request).await;
    let namespace = namespace.map_err(|e| e.to_string())?.into_inner();
    let mut history = History {
        admin: AdminServiceClient::new(channel),
        namespace_id: namespace.namespace_info.unwrap_or_default().id,
    };

    let (mut checked, mut missing, mut recovered, mut deleted) = (0, 0, 0, 0);
    let mut next_page_token = Default::default();
    loop {
        let request = ListWorkflowExecutionsRequest {
            namespace: options.namespace.clone(),
            page_size: PAGE,
            next_page_token,
            query: options.query.clone(),
        };
        let page = client.list_workflow_executions(request).await;
        let page = page.map_err(|e| e.to_string())?.into_inner();
        let runs = page.executions.into_iter();
        let runs: Vec<_> = runs.filter_map(|info| info.execution).collect();
        checked += runs.len();
        let mut lacking = secondary.missing(runs).await?;
        missing += lacking.len();
        for run in &lacking {
            println!("missing {}~{}", run.workflow_id, run.run_id);
        }
        if options.apply && !lacking.is_empty() {
            let found = lacking.len();
            lacking = history.refresh(lacking).await?;
            let mut existing = lacking.len();
            let deadline = Instant::now() + options.wait;
            while !lacking.is_empty() && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(500)).await;
                lacking = secondary.missing(lacking).await?;
            }
            // Some may have been deleted while this waited.
            let waiting = lacking.len();
            lacking = history.refresh(lacking).await?;
            existing -= waiting - lacking.len();
            if !lacking.is_empty() {
                return Err(format!(
                    "{} refreshed workflows have no record after {:?}. Is the writing mode `dual`, \
                     and does the store take writes?",
                    lacking.len(),
                    options.wait
                ));
            }
            recovered += existing;
            deleted += found - existing;
        }
        next_page_token = page.next_page_token;
        if next_page_token.is_empty() {
            break;
        }
    }
    println!("checked {checked} missing {missing} recovered {recovered} deleted {deleted}");
    Ok(missing == recovered + deleted)
}

#[tokio::main]
async fn main() -> ExitCode {
    let Some(options) = options(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    match reconcile(&options).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}
