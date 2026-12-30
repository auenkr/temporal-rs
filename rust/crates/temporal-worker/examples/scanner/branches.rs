//! Disposable in-memory inventory and the loopback History client for the SQL comparison.
use chrono::Utc;
use prost::Message;
use std::{collections::BTreeSet, sync::Mutex};
use temporal_common::{error::ServiceError, timestamp::to_proto_timestamp};
use temporal_persistence::manager::history::{
    DeleteHistoryBranchRequest, GetAllHistoryTreeBranchesResponse, HistoryBranchDetail,
};
use temporal_proto::temporal::server::api::persistence::v1::HistoryBranch;
use temporal_worker::scanner::history::Branches;

pub struct Inventory {
    pages: Vec<Vec<String>>,
    remaining: Mutex<BTreeSet<String>>,
}

impl Inventory {
    pub fn new(pages: Vec<Vec<String>>) -> Self {
        let remaining = Mutex::new(pages.iter().flatten().cloned().collect());
        Self { pages, remaining }
    }

    pub fn report(&self) {
        for id in self.remaining.lock().unwrap().iter() {
            println!("retained {id}");
        }
    }
}

#[async_trait::async_trait]
impl Branches for Inventory {
    async fn page(
        &self,
        size: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        assert_eq!(size, 100);
        let index = match token.as_slice() {
            [] => 0,
            [0xff, 1] => 1,
            _ => panic!("invalid page token"),
        };
        let branches = self.pages[index]
            .iter()
            .map(|id| HistoryBranchDetail {
                branch_info: Some(HistoryBranch {
                    tree_id: "tree".into(),
                    branch_id: id.clone(),
                    ..Default::default()
                }),
                fork_time: Some(to_proto_timestamp(
                    Utc::now() - chrono::Duration::hours(if id == "young" { 1 } else { 72 }),
                )),
                info: if id == "invalid" {
                    "malformed".into()
                } else {
                    format!("ns:{id}:run")
                },
            })
            .collect();
        Ok(GetAllHistoryTreeBranchesResponse {
            branches,
            next_page_token: if index == 0 { vec![0xff, 1] } else { vec![] },
        })
    }

    async fn describe(
        &self,
        namespace: &str,
        workflow: &str,
        run: &str,
    ) -> Result<(), ServiceError> {
        assert_eq!((namespace, run), ("ns", "run"));
        match workflow {
            "live" | "closed" => Ok(()),
            "namespace" => Err(ServiceError::namespace_not_found("ns")),
            "transient" => Err(ServiceError::namespace_unavailable("ns")),
            id if id.starts_with("orphan:") || id == "blocked" => {
                Err(ServiceError::not_found("gone"))
            }
            _ => panic!("unexpected lookup {workflow}"),
        }
    }

    async fn delete(&self, request: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        let branch = HistoryBranch::decode(request.branch_token.as_slice()).unwrap();
        assert_eq!(branch.tree_id, "tree");
        println!("delete {} {}", request.shard_id, branch.branch_id);
        if branch.branch_id == "blocked" {
            return Err(ServiceError::unknown("blocked"));
        }
        assert!(self.remaining.lock().unwrap().remove(&branch.branch_id));
        Ok(())
    }
}

use temporal_proto::temporal::server::api::historyservice::v1::{
    DescribeMutableStateRequest, DescribeMutableStateResponse,
    history_service_client::HistoryServiceClient, history_service_server::HistoryService,
};

struct LiveHistory(HistoryServiceClient<tonic::transport::Channel>);

#[tonic::async_trait]
impl HistoryService for LiveHistory {
    async fn describe_mutable_state(
        &self,
        request: tonic::Request<DescribeMutableStateRequest>,
    ) -> Result<tonic::Response<DescribeMutableStateResponse>, tonic::Status> {
        self.0.clone().describe_mutable_state(request).await
    }
}

pub async fn loopback_history() -> anyhow::Result<std::sync::Arc<dyn HistoryService>> {
    let address = if std::env::var("SCANNER_TRANSIENT").as_deref() == Ok("1") {
        let plugin = std::env::var("SQL_PLUGIN")?;
        let port = std::env::var("SQL_PORT")?;
        anyhow::ensure!(
            std::env::var("GITHUB_ACTIONS").as_deref() == Ok("true")
                && matches!(
                    (plugin.as_str(), port.as_str()),
                    ("postgres12" | "postgres12_pgx", "5432") | ("mysql8", "33306")
                )
                && matches!(
                    std::env::var("SCENARIO").as_deref(),
                    Ok("history-kill-go-rust" | "history-kill-rust-go")
                ),
            "transient proxy requires disposable SQL crash fixture"
        );
        "http://127.0.0.1:17234"
    } else {
        "http://127.0.0.1:7234"
    };
    Ok(std::sync::Arc::new(LiveHistory(
        HistoryServiceClient::connect(address).await?,
    )))
}
