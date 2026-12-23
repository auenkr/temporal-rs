//! `go/common/persistence/sql/metadata.go`.

use std::sync::Arc;

use async_trait::async_trait;

use super::db::{args, Db, DbError, Row, Tx};
use crate::error::{PersistenceError, Result};
use crate::store::MetadataStore;
use crate::types::*;
use crate::uuid_bytes;

const PARTITION: i64 = 54321;
const SELECT: &str = "SELECT id, name, is_global, data, data_encoding, notification_version \
                      FROM namespaces WHERE partition_id = ?";

pub struct SqlMetadataStore {
    db: Arc<Db>,
}

impl SqlMetadataStore {
    pub fn new(db: Arc<Db>) -> Self {
        Self { db }
    }

    async fn update(
        &self,
        op: &str,
        request: &UpdateNamespaceRequest,
    ) -> Result<()> {
        let id = uuid_bytes::parse(&request.id)?;
        let mut tx = self.db.begin(op).await?;
        let result = async {
            let version = lock_metadata(&mut tx).await?;
            if version != request.notification_version {
                return Err(PersistenceError::Other(format!(
                    "conditional update error: expect: {}, actual: {version}",
                    request.notification_version
                )));
            }
            let rows = tx
                .exec(
                    "UPDATE namespaces SET name = ?, data = ?, data_encoding = ?, is_global = ?, \
                     notification_version = ? WHERE partition_id = ? AND id = ?",
                    args![
                        &request.name,
                        &request.namespace.data,
                        request.namespace.encoding_type.as_str(),
                        request.is_global,
                        request.notification_version,
                        PARTITION,
                        id
                    ],
                )
                .await?;
            if rows != 1 {
                return Err(PersistenceError::Other(format!(
                    "{rows} rows updated instead of one"
                )));
            }
            update_metadata(&mut tx, version).await
        }
        .await;
        tx.finish(op, result).await
    }

    async fn delete(&self, op: &str, column: &str, value: super::db::Value) -> Result<()> {
        let mut tx = self.db.begin(op).await?;
        let result = tx
            .exec(
                &format!("DELETE FROM namespaces WHERE partition_id = ? AND {column} = ?"),
                vec![PARTITION.into(), value],
            )
            .await
            .map(|_| ())
            .map_err(PersistenceError::from);
        tx.finish(op, result).await
    }
}

fn row_to_response(row: &Row) -> Result<GetNamespaceResponse, DbError> {
    Ok(GetNamespaceResponse {
        is_global: row.bool(2)?,
        namespace: row.blob(3)?,
        notification_version: row.i64(5)?,
    })
}

/// Serializes all namespace writes.
async fn lock_metadata(tx: &mut Tx<'_>) -> Result<i64> {
    let sql = format!(
        "SELECT notification_version FROM namespace_metadata WHERE partition_id = ?{}",
        tx.dialect().for_update()
    );
    tx.query_one(&sql, args![PARTITION])
        .await
        .and_then(|r| r.i64(0))
        .map_err(|e| {
            PersistenceError::Unavailable(format!("Failed to lock namespace metadata. Error: {e}"))
        })
}

async fn update_metadata(tx: &mut Tx<'_>, old_version: i64) -> Result<()> {
    let rows = tx
        .exec(
            "UPDATE namespace_metadata SET notification_version = ? \
             WHERE notification_version = ? AND partition_id = ?",
            args![old_version + 1, old_version, PARTITION],
        )
        .await
        .map_err(|e| {
            PersistenceError::Unavailable(format!(
                "Failed to update namespace metadata. Error: {e}"
            ))
        })?;
    if rows != 1 {
        return Err(PersistenceError::Unavailable(
            "Failed to update namespace metadata. <>1 rows affected. Error: <nil>".into(),
        ));
    }
    Ok(())
}

#[async_trait]
impl MetadataStore for SqlMetadataStore {
    fn name(&self) -> &str {
        self.db.plugin_name()
    }

    async fn create_namespace(&self, request: &CreateNamespaceRequest) -> Result<()> {
        let id = uuid_bytes::parse(&request.id)?;
        let mut tx = self.db.begin("CreateNamespace").await?;
        let result = async {
            let version = lock_metadata(&mut tx).await?;
            tx.exec(
                "INSERT INTO namespaces (partition_id, id, name, is_global, data, \
                 data_encoding, notification_version) VALUES (?, ?, ?, ?, ?, ?, ?)",
                args![
                    PARTITION,
                    id,
                    &request.name,
                    request.is_global,
                    &request.namespace.data,
                    request.namespace.encoding_type.as_str(),
                    version
                ],
            )
            .await
            .map_err(|e| match e {
                DbError::Dup(_) => PersistenceError::NamespaceAlreadyExists(format!(
                    "name: {}",
                    request.name
                )),
                e => e.into(),
            })?;
            update_metadata(&mut tx, version).await
        }
        .await;
        tx.finish("CreateNamespace", result).await
    }

    async fn get_namespace(&self, request: &GetNamespaceRequest) -> Result<GetNamespaceResponse> {
        let (column, value, identity) = match (request.id.as_str(), request.name.as_str()) {
            ("", "") => {
                return Err(PersistenceError::InvalidArgument(
                    "GetNamespace operation failed.  Both ID and Name are empty.".into(),
                ));
            }
            ("", name) => ("name", name.into(), name),
            (id, "") => ("id", uuid_bytes::parse(id)?.into(), id),
            _ => {
                return Err(PersistenceError::InvalidArgument(
                    "GetNamespace operation failed.  Both ID and Name specified in request."
                        .into(),
                ));
            }
        };
        self.db
            .query_one(
                &format!("{SELECT} AND {column} = ?"),
                vec![PARTITION.into(), value],
            )
            .await
            .and_then(|r| row_to_response(&r))
            .map_err(|e| match e {
                DbError::NoRows => PersistenceError::NamespaceNotFound(identity.into()),
                e => PersistenceError::Unavailable(format!(
                    "GetNamespace operation failed. Error {e}"
                )),
            })
    }

    async fn update_namespace(&self, request: &UpdateNamespaceRequest) -> Result<()> {
        self.update("UpdateNamespace", request).await
    }

    async fn rename_namespace(&self, request: &RenameNamespaceRequest) -> Result<()> {
        self.update("RenameNamespace", &request.update).await
    }

    async fn delete_namespace(&self, id: &str) -> Result<()> {
        let id = uuid_bytes::parse(id)?;
        self.delete("DeleteNamespace", "id", id.into()).await
    }

    async fn delete_namespace_by_name(&self, name: &str) -> Result<()> {
        self.delete("DeleteNamespaceByName", "name", name.into())
            .await
    }

    async fn list_namespaces(&self, request: &PageRequest) -> Result<ListNamespacesResponse> {
        let rows = if request.next_page_token.is_empty() {
            self.db
                .query(
                    &format!("{SELECT} ORDER BY id LIMIT ?"),
                    args![PARTITION, request.page_size],
                )
                .await
        } else {
            self.db
                .query(
                    &format!("{SELECT} AND id > ? ORDER BY id LIMIT ?"),
                    args![PARTITION, &request.next_page_token, request.page_size],
                )
                .await
        };
        let page = |rows: Vec<Row>| -> Result<ListNamespacesResponse, DbError> {
            let next_page_token = match rows.last() {
                Some(last) if rows.len() as i64 >= i64::from(request.page_size) => last.bytes(0)?,
                _ => Vec::new(),
            };
            Ok(ListNamespacesResponse {
                namespaces: rows.iter().map(row_to_response).collect::<Result<_, _>>()?,
                next_page_token,
            })
        };
        rows.and_then(page).map_err(|e| {
            PersistenceError::Unavailable(format!(
                "ListNamespaces operation failed. Failed to get namespace rows. Error: {e}"
            ))
        })
    }

    async fn get_metadata(&self) -> Result<i64> {
        self.db
            .query_one(
                "SELECT notification_version FROM namespace_metadata WHERE partition_id = ?",
                args![PARTITION],
            )
            .await
            .and_then(|r| r.i64(0))
            .map_err(|e| {
                PersistenceError::Unavailable(format!("GetMetadata operation failed. Error: {e}"))
            })
    }
}
