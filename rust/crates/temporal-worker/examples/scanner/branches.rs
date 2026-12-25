//! Disposable, process-local branch inventory. Never opens a persistence store.
use chrono::Utc;
use prost::Message;
use temporal_common::{error::ServiceError, timestamp::to_proto_timestamp};
use temporal_persistence::manager::history::{
    DeleteHistoryBranchRequest, GetAllHistoryTreeBranchesResponse, HistoryBranchDetail,
};
use temporal_proto::temporal::server::api::persistence::v1::HistoryBranch;
use temporal_worker::scanner::history::Branches;

pub struct Inventory(pub Vec<Vec<String>>);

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
        let branches = self.0[index]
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
            "orphan:with:colon" | "blocked" => Err(ServiceError::not_found("gone")),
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
        Ok(())
    }
}
