//! Only the explicitly scoped, ignored Actions poller can construct this inventory.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use sqlx::PgPool;
use temporal_persistence::{
    manager::{Calls, ExecutionManager, RetryPolicy},
    sql::SqlFactory,
    store::DataStoreFactory,
};

fn target() -> Option<HistoryBranch> {
    if std::env::var("SCANNER_TREE").as_deref() != Ok("1") {
        return None;
    }
    let token = STANDARD
        .decode(std::env::var("SCANNER_BRANCH").unwrap())
        .unwrap();
    Some(HistoryBranch::decode(token.as_slice()).unwrap())
}

async fn remove_branch(req: &DeleteHistoryBranchRequest, sender: bool) {
    if sender {
        let gate = std::env::var("SCANNER_DONE").unwrap();
        std::fs::write(format!("{gate}.deleting"), []).unwrap();
        while !std::path::Path::new(&format!("{gate}.prepared")).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }
    let sql = temporal_config::Sql {
        plugin_name: "postgres12".into(),
        database_name: "temporal_scanner_orphans".into(),
        user: "temporal".into(),
        password: "temporal".into(),
        connect_addr: "127.0.0.1:5432".into(),
        connect_protocol: "tcp".into(),
        max_conns: 4,
        max_idle_conns: 4,
        ..Default::default()
    };
    let factory = SqlFactory::new(&sql, "active").await.unwrap();
    let manager = ExecutionManager::new(
        factory.new_execution_store().unwrap(),
        Calls::new(RetryPolicy::NEVER, None),
        Default::default(),
    );
    manager.delete_history_branch(req).await.unwrap();
}

pub(super) struct Inventory {
    db: PgPool,
    namespace: String,
    role: String,
    pub(super) seen: Mutex<Vec<i32>>,
}

impl Inventory {
    pub(super) async fn new(namespace: &str, role: &str) -> Self {
        Self{db:PgPool::connect("postgres://temporal:temporal@127.0.0.1:5432/temporal_scanner_orphans?sslmode=disable").await.unwrap(),namespace:namespace.into(),role:role.into(),seen:Mutex::default()}
    }
}

#[async_trait::async_trait]
impl history::Branches for Inventory {
    fn full_pages(&self) -> bool {
        true
    }
    async fn page(
        &self,
        size: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        assert_eq!(size, 100);
        let second = match token.as_slice() {
            [] => false,
            [1] => true,
            _ => panic!("bad cursor"),
        };
        if second && self.role == "sender" {
            let gate = format!("{}.release", std::env::var("SCANNER_DONE").unwrap());
            while !std::path::Path::new(&gate).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }
        let ids = sqlx::query_scalar::<_, i32>("SELECT id FROM scan_page($1,$2,$3)")
            .bind(&self.namespace)
            .bind(second)
            .bind(self.role == "fresh")
            .fetch_all(&self.db)
            .await
            .unwrap();
        Ok(GetAllHistoryTreeBranchesResponse {
            branches: ids
                .into_iter()
                .map(|id| HistoryBranchDetail {
                    info: format!("ns:row-{id}:run"),
                    fork_time: Some(to_proto_timestamp(Utc::now() - TimeDelta::hours(72))),
                    branch_info: Some(
                        if id == 100
                            && let Some(branch) = target()
                        {
                            branch
                        } else {
                            HistoryBranch {
                                tree_id: self.namespace.clone(),
                                branch_id: id.to_string(),
                                ..Default::default()
                            }
                        },
                    ),
                })
                .collect(),
            next_page_token: if second { vec![] } else { vec![1] },
        })
    }
    async fn describe(&self, _: &str, workflow: &str, _: &str) -> Result<(), ServiceError> {
        let id = workflow
            .strip_prefix("row-")
            .unwrap()
            .parse::<i32>()
            .unwrap();
        self.seen.lock().unwrap().push(id);
        if id == 100 {
            Err(ServiceError::not_found("synthetic orphan"))
        } else {
            Ok(())
        }
    }
    async fn delete(&self, req: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        let branch = HistoryBranch::decode(req.branch_token.as_slice()).unwrap();
        assert_ne!(self.role, "fresh");
        if let Some(expected) = target() {
            assert_eq!(branch, expected);
            remove_branch(&req, self.role == "sender").await;
        } else {
            assert_eq!(branch.tree_id, self.namespace);
            assert_eq!(branch.branch_id, "100");
        }
        let changed = sqlx::query_scalar::<_, i32>("SELECT scan_delete($1,$2)")
            .bind(&self.namespace)
            .bind(&self.role)
            .fetch_one(&self.db)
            .await
            .unwrap();
        if self.role == "sender" {
            assert_eq!(changed, 1);
            return std::future::pending().await;
        }
        assert_eq!(changed, 0);
        Ok(())
    }
}
