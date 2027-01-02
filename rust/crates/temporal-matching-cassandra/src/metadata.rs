//! Cassandra namespace rows and the notification version used by the registry.
use std::sync::Arc;

use async_trait::async_trait;
use scylla::client::session::Session;
use scylla::response::query_result::QueryResult;
use scylla::response::{PagingState, PagingStateResponse};
use scylla::statement::batch::Batch;
use scylla::statement::unprepared::Statement;
use scylla::value::{CqlValue, Row};
use temporal_persistence::manager::metadata::{MISSING_INDEXED_NAMESPACE, NAMESPACE_ID_QUERY};
use temporal_persistence::store::MetadataStore;
use temporal_persistence::types::*;
use temporal_persistence::{DataBlob, PersistenceError, Result};
use uuid::Uuid;

use super::{driver_error, namespace, unavailable};

const META: &str = "temporal-namespace-metadata";
const ADD: &str = "INSERT INTO namespaces (namespaces_partition,id,name,detail,detail_encoding,notification_version,is_global_namespace) VALUES (0,?,?,?,?,?,?) IF NOT EXISTS";
const REMOVE: &str = "DELETE FROM namespaces WHERE namespaces_partition=0 AND name=?";
const ADVANCE: &str = "UPDATE namespaces SET notification_version=? WHERE namespaces_partition=0 AND name=? IF notification_version=?";
const SELECT: &str = "SELECT id,name,detail,detail_encoding,notification_version,is_global_namespace FROM namespaces WHERE namespaces_partition=0";

pub struct CassandraMetadata {
    session: Arc<Session>,
}

fn committed(result: QueryResult) -> Result<bool> {
    let rows = result.into_rows_result().map_err(unavailable)?;
    let row = rows.first_row::<Row>().map_err(unavailable)?;
    match row.columns.first() {
        Some(Some(CqlValue::Boolean(ok))) => Ok(*ok),
        _ => Err(unavailable("missing namespace conditional write result")),
    }
}

fn advance(version: i64) -> Result<(i64, &'static str, Option<i64>)> {
    let next = version
        .checked_add(1)
        .ok_or_else(|| unavailable("namespace version overflow"))?;
    Ok((next, META, (version != 0).then_some(version)))
}

// The metadata sentinel has no ID, detail, encoding or global flag.
type Record = (
    Option<Uuid>,
    String,
    Option<Vec<u8>>,
    Option<String>,
    i64,
    Option<bool>,
);

fn decode(row: Record) -> Result<GetNamespaceResponse> {
    let (_, _, data, encoding, notification_version, global) = row;
    Ok(GetNamespaceResponse {
        namespace: DataBlob::from_row(
            data.ok_or_else(|| unavailable("missing namespace detail"))?,
            &encoding.unwrap_or_default(),
        ),
        is_global: global.unwrap_or_default(),
        notification_version,
    })
}

impl CassandraMetadata {
    pub fn new(session: Arc<Session>) -> Self {
        Self { session }
    }

    async fn by_id(&self, id: Uuid) -> Result<Option<String>> {
        let result = self
            .session
            .query_unpaged("SELECT name FROM namespaces_by_id WHERE id=?", (id,))
            .await
            .map_err(|error| match driver_error(error) {
                PersistenceError::Unavailable(msg) => {
                    unavailable(format!("{NAMESPACE_ID_QUERY}{msg}"))
                }
                other => other,
            })?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        Ok(rows
            .maybe_first_row::<(String,)>()
            .map_err(unavailable)?
            .map(|r| r.0))
    }

    async fn by_name(&self, name: &str) -> Result<Option<Record>> {
        let result = self
            .session
            .query_unpaged(format!("{SELECT} AND name=?"), (name,))
            .await
            .map_err(driver_error)?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        rows.maybe_first_row::<Record>().map_err(unavailable)
    }

    async fn remove_index(&self, id: Uuid, name: &str) -> Result<()> {
        self.session
            .query_unpaged(
                "DELETE FROM namespaces_by_id WHERE id=? IF name=?",
                (id, name),
            )
            .await
            .map_err(driver_error)?;
        Ok(())
    }

    async fn remove(&self, id: Uuid, name: &str) -> Result<()> {
        if name == META {
            return Err(PersistenceError::InvalidArgument(
                "reserved namespace".into(),
            ));
        }
        self.session
            .query_unpaged(
                "DELETE FROM namespaces WHERE namespaces_partition=0 AND name=? IF id=?",
                (name, id),
            )
            .await
            .map_err(driver_error)?;
        self.remove_index(id, name).await
    }
}

#[async_trait]
impl MetadataStore for CassandraMetadata {
    fn name(&self) -> &str {
        "cassandra"
    }

    async fn get_metadata(&self) -> Result<i64> {
        Ok(self.by_name(META).await?.map_or(0, |r| r.4))
    }

    async fn create_namespace(&self, r: &CreateNamespaceRequest) -> Result<()> {
        let id = namespace(&r.id)?;
        if r.name == META {
            return Err(PersistenceError::NamespaceAlreadyExists(r.name.clone()));
        }
        let reserved = self
            .session
            .query_unpaged(
                "INSERT INTO namespaces_by_id (id,name) VALUES (?,?) IF NOT EXISTS",
                (id, &r.name),
            )
            .await
            .map_err(driver_error)?;
        if !committed(reserved)? && self.by_id(id).await?.as_ref() != Some(&r.name) {
            return Err(PersistenceError::NamespaceAlreadyExists(r.id.clone()));
        }
        let version = self.get_metadata().await?;
        let mut batch = Batch::default();
        batch.append_statement(ADD);
        batch.append_statement(ADVANCE);
        let values = (
            id,
            &r.name,
            &r.namespace.data,
            r.namespace.encoding_type.as_str(),
            version,
            r.is_global,
        );
        let result = self
            .session
            .batch(&batch, (values, advance(version)?))
            .await
            .map_err(driver_error)?;
        if committed(result)? {
            return Ok(());
        }
        // Keep the index of an identical winner. A conflicting name belongs to
        // another ID, so remove only the losing reservation.
        let existing = self.by_name(&r.name).await?;
        if existing.as_ref().and_then(|row| row.0) != Some(id) {
            self.remove_index(id, &r.name).await?;
        }
        if existing.is_some() {
            return Err(PersistenceError::NamespaceAlreadyExists(r.name.clone()));
        }
        Err(unavailable("CreateNamespace conditional failure"))
    }

    async fn get_namespace(&self, r: &GetNamespaceRequest) -> Result<GetNamespaceResponse> {
        let name = match (r.id.is_empty(), r.name.is_empty()) {
            (true, false) => r.name.clone(),
            (false, true) => self
                .by_id(namespace(&r.id)?)
                .await?
                .ok_or_else(|| PersistenceError::NamespaceNotFound(r.id.clone()))?,
            _ => {
                return Err(PersistenceError::InvalidArgument(
                    "set exactly one namespace name or ID".into(),
                ));
            }
        };
        match self.by_name(&name).await? {
            Some(row) if name != META => {
                if !r.id.is_empty() && row.0 != Some(namespace(&r.id)?) {
                    return Err(unavailable("namespace index mismatch"));
                }
                decode(row)
            }
            _ if !r.id.is_empty() => Err(unavailable(MISSING_INDEXED_NAMESPACE)),
            _ => Err(PersistenceError::NamespaceNotFound(name)),
        }
    }

    async fn update_namespace(&self, r: &UpdateNamespaceRequest) -> Result<()> {
        let mut batch = Batch::default();
        batch.append_statement("UPDATE namespaces SET detail=?,detail_encoding=?,is_global_namespace=?,notification_version=? WHERE namespaces_partition=0 AND name=? IF id=?");
        batch.append_statement(ADVANCE);
        let values = (
            &r.namespace.data,
            r.namespace.encoding_type.as_str(),
            r.is_global,
            r.notification_version,
            &r.name,
            namespace(&r.id)?,
        );
        let result = self
            .session
            .batch(&batch, (values, advance(r.notification_version)?))
            .await
            .map_err(driver_error)?;
        if !committed(result)? {
            return Err(unavailable("UpdateNamespace conditional failure"));
        }
        Ok(())
    }

    async fn rename_namespace(&self, r: &RenameNamespaceRequest) -> Result<()> {
        let u = &r.update;
        let id = namespace(&u.id)?;
        if u.name == META || r.previous_name == META {
            return Err(PersistenceError::InvalidArgument(
                "reserved namespace".into(),
            ));
        }
        // Like Go, leave the previous name readable for a manager retry if the
        // conditional batch fails after the separate ID index write.
        let version = advance(u.notification_version)?;
        if self.by_name(&u.name).await?.is_some()
            || self.by_name(&r.previous_name).await?.and_then(|row| row.0) != Some(id)
        {
            return Err(unavailable("RenameNamespace conditional failure"));
        }
        self.session
            .query_unpaged(
                "UPDATE namespaces_by_id SET name=? WHERE id=?",
                (&u.name, id),
            )
            .await
            .map_err(driver_error)?;
        let mut batch = Batch::default();
        batch.append_statement(ADD);
        batch.append_statement(Statement::new(format!("{REMOVE} IF id=?")));
        batch.append_statement(ADVANCE);
        let values = (
            id,
            &u.name,
            &u.namespace.data,
            u.namespace.encoding_type.as_str(),
            u.notification_version,
            u.is_global,
        );
        let result = self
            .session
            .batch(&batch, (values, (&r.previous_name, id), version))
            .await
            .map_err(driver_error)?;
        if !committed(result)? {
            return Err(unavailable("RenameNamespace conditional failure"));
        }
        Ok(())
    }

    async fn delete_namespace(&self, id: &str) -> Result<()> {
        let id = namespace(id)?;
        if let Some(name) = self.by_id(id).await? {
            self.remove(id, &name).await?;
        }
        Ok(())
    }

    async fn delete_namespace_by_name(&self, name: &str) -> Result<()> {
        if let Some(id) = self.by_name(name).await?.and_then(|r| r.0) {
            self.remove(id, name).await?;
        }
        Ok(())
    }

    async fn list_namespaces(&self, r: &PageRequest) -> Result<ListNamespacesResponse> {
        let mut response = ListNamespacesResponse::default();
        let mut size = r.page_size;
        let mut state = if r.next_page_token.is_empty() {
            PagingState::start()
        } else {
            PagingState::new_from_raw_bytes(r.next_page_token.as_slice())
        };
        loop {
            let mut query = Statement::new(SELECT);
            if size > 0 {
                query.set_page_size(size);
            }
            let (result, next) = self
                .session
                .query_single_page(query, (), state)
                .await
                .map_err(driver_error)?;
            let rows = result.into_rows_result().map_err(unavailable)?;
            let mut skipped = 0;
            for row in rows.rows::<Record>().map_err(unavailable)? {
                let row = row.map_err(unavailable)?;
                if row.1 == META {
                    skipped += 1;
                } else {
                    response.namespaces.push(decode(row)?);
                }
            }
            match next {
                PagingStateResponse::NoMorePages => return Ok(response),
                PagingStateResponse::HasMorePages { state: next } if skipped > 0 => {
                    state = next;
                    size = skipped;
                }
                PagingStateResponse::HasMorePages { state } => {
                    response.next_page_token = state
                        .as_bytes_slice()
                        .map(|b| b.to_vec())
                        .unwrap_or_default();
                    return Ok(response);
                }
            }
        }
    }
}
