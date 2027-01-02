use super::*;
const TREE: &str =
    "INSERT INTO history_tree (tree_id,branch_id,branch,branch_encoding) VALUES (?,?,?,?)";
const NODE: &str = "INSERT INTO history_node (tree_id,branch_id,node_id,prev_txn_id,txn_id,data,data_encoding) VALUES (?,?,?,?,?,?,?)";
fn branch(token: &[u8]) -> Result<HistoryBranch> {
    wire::decode(&DataBlob::proto3(token))
}
fn append_error(error: scylla::errors::ExecutionError) -> PersistenceError {
    match driver_error(error) {
        PersistenceError::Timeout(msg) => PersistenceError::AppendHistoryTimeout(msg),
        other => other,
    }
}
impl Executions {
    pub(super) async fn append_node(&self, r: &AppendHistoryNodesRequest) -> Result<()> {
        let tree = uuid(&r.branch_info.tree_id)?;
        let id = uuid(&r.branch_info.branch_id)?;
        let mut node = vec![
            tree.clone(),
            id.clone(),
            BigInt(r.node.node_id),
            BigInt(r.node.prev_transaction_id),
            BigInt(r.node.transaction_id),
        ];
        node.extend(blob(&r.node.events));
        if r.is_new_branch {
            let mut args = vec![tree, id];
            args.extend(blob(r.tree_info.as_ref().ok_or_else(|| {
                PersistenceError::InvalidPersistenceRequest("missing tree info".into())
            })?));
            let mut batch = Batch::default();
            batch.append_statement(TREE);
            batch.append_statement(NODE);
            self.0
                .batch(&batch, vec![args, node])
                .await
                .map_err(append_error)?;
        } else {
            self.0
                .query_unpaged(NODE, node)
                .await
                .map_err(append_error)?;
        }
        Ok(())
    }
    pub(super) async fn delete_node(&self, r: &DeleteHistoryNodesRequest) -> Result<()> {
        if r.node_id < r.branch_info.begin_node_id() {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "cannot append to ancestors' nodes".into(),
            ));
        }
        self.0.query_unpaged("DELETE FROM history_node WHERE tree_id=? AND branch_id=? AND node_id=? AND txn_id=?",(namespace(&r.branch_info.tree_id)?,namespace(&r.branch_info.branch_id)?,r.node_id,r.transaction_id)).await.map_err(driver_error)?;
        Ok(())
    }
    pub(super) async fn read_nodes(
        &self,
        r: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse> {
        let args = vec![
            uuid(&branch(&r.branch_token)?.tree_id)?,
            uuid(&r.branch_id)?,
            BigInt(r.min_node_id),
            BigInt(r.max_node_id),
        ];
        let order = if r.reverse_order && !r.metadata_only {
            " ORDER BY branch_id DESC,node_id DESC"
        } else {
            ""
        };
        let data = if r.metadata_only {
            ""
        } else {
            ",data,data_encoding"
        };
        let (result,next_page_token)=self.page(format!("SELECT node_id,prev_txn_id,txn_id{data} FROM history_node WHERE tree_id=? AND branch_id=? AND node_id>=? AND node_id<?{order}"),args,r.page_size,&r.next_page_token).await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut nodes = vec![];
        for row in rows.rows::<Row>().map_err(unavailable)? {
            let row = row.map_err(unavailable)?;
            let f = Fields::new(rows.column_specs().iter().map(|s| s.name()), row);
            nodes.push(HistoryNode {
                node_id: f.number("node_id"),
                prev_transaction_id: f.number("prev_txn_id"),
                transaction_id: f.number("txn_id"),
                events: if r.metadata_only {
                    DataBlob::default()
                } else {
                    f.data("data")?
                },
            });
        }
        Ok(ReadHistoryBranchResponse {
            nodes,
            next_page_token,
        })
    }
    pub(super) async fn fork(&self, r: &ForkHistoryBranchRequest) -> Result<()> {
        self.0
            .query_unpaged(
                TREE,
                (
                    namespace(&r.fork_branch_info.tree_id)?,
                    namespace(&r.new_branch_id)?,
                    &r.tree_info.data,
                    r.tree_info.encoding_type.as_str(),
                ),
            )
            .await
            .map_err(driver_error)?;
        Ok(())
    }
    pub(super) async fn delete_branch(&self, r: &DeleteHistoryBranchRequest) -> Result<()> {
        let mut batch = Batch::default();
        let tree = uuid(&r.branch_info.tree_id)?;
        batch.append_statement("DELETE FROM history_tree WHERE tree_id=? AND branch_id=?");
        let mut args = vec![vec![tree.clone(), uuid(&r.branch_info.branch_id)?]];
        for range in &r.branch_ranges {
            batch.append_statement(
                "DELETE FROM history_node WHERE tree_id=? AND branch_id=? AND node_id>=?",
            );
            args.push(vec![
                tree.clone(),
                uuid(&range.branch_id)?,
                BigInt(range.begin_node_id),
            ]);
        }
        self.0.batch(&batch, args).await.map_err(driver_error)?;
        Ok(())
    }
    pub(super) async fn tree(&self, token: &[u8]) -> Result<Vec<DataBlob>> {
        let result = self
            .0
            .query_unpaged(
                "SELECT branch,branch_encoding FROM history_tree WHERE tree_id=?",
                (namespace(&branch(token)?.tree_id)?,),
            )
            .await
            .map_err(driver_error)?
            .into_rows_result()
            .map_err(unavailable)?;
        result
            .rows::<(Vec<u8>, String)>()
            .map_err(unavailable)?
            .map(|row| {
                row.map(|(data, encoding)| DataBlob::from_row(data, &encoding))
                    .map_err(unavailable)
            })
            .collect()
    }
    pub(super) async fn trees(&self, r: &PageRequest) -> Result<GetAllHistoryTreeBranchesResponse> {
        let (result, next_page_token) = self
            .page(
                "SELECT tree_id,branch_id,branch,branch_encoding FROM history_tree".into(),
                vec![],
                r.page_size,
                &r.next_page_token,
            )
            .await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut branches = vec![];
        for row in rows
            .rows::<(Uuid, Uuid, Vec<u8>, String)>()
            .map_err(unavailable)?
        {
            let (tree, id, data, encoding) = row.map_err(unavailable)?;
            branches.push(HistoryBranchDetail {
                tree_id: tree.to_string(),
                branch_id: id.to_string(),
                data,
                encoding,
            });
        }
        Ok(GetAllHistoryTreeBranchesResponse {
            branches,
            next_page_token,
        })
    }
}
