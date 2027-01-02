use super::*;
use temporal_persistence::store::NexusEndpointStore;

impl CassandraQueues {
    async fn mutate_endpoint(
        &self,
        version: i64,
        id: &str,
        endpoint: Option<&NexusEndpoint>,
    ) -> Result<()> {
        let mut batch = Batch::default();
        let mut values = Vec::new();
        let status = CqlValue::Uuid(Uuid::nil());
        if version == 0 && endpoint.is_some() {
            batch.append_statement("INSERT INTO nexus_endpoints (partition,type,id,version) VALUES (0,0,?,1) IF NOT EXISTS");
            values.push(vec![status]);
        } else {
            batch.append_statement("UPDATE nexus_endpoints SET version=? WHERE partition=0 AND type=0 AND id=? IF version=?");
            values.push(vec![
                BigInt(version.wrapping_add(1)),
                status,
                BigInt(version),
            ]);
        }
        let key = CqlValue::Uuid(namespace(id)?);
        if let Some(entry) = endpoint {
            let blob = Blob(entry.data.data.clone());
            let encoding = Text(entry.data.encoding_type.as_str().into());
            if entry.version == 0 {
                batch.append_statement("INSERT INTO nexus_endpoints (partition,type,id,data,data_encoding,version) VALUES (0,1,?,?,?,1) IF NOT EXISTS");
                values.push(vec![key, blob, encoding]);
            } else {
                batch.append_statement("UPDATE nexus_endpoints SET data=?,data_encoding=?,version=? WHERE partition=0 AND type=1 AND id=? IF version=?");
                values.push(vec![
                    blob,
                    encoding,
                    BigInt(entry.version.wrapping_add(1)),
                    key,
                    BigInt(entry.version),
                ]);
            }
        } else {
            batch.append_statement(
                "DELETE FROM nexus_endpoints WHERE partition=0 AND type=1 AND id=? IF EXISTS",
            );
            values.push(vec![key]);
        }
        let rows = self
            .session
            .batch(&batch, values)
            .await
            .map_err(driver_error)?
            .into_rows_result()
            .map_err(unavailable)?;
        let specs = rows.column_specs();
        let kind = specs.iter().position(|column| column.name() == "type");
        let current = specs.iter().position(|column| column.name() == "version");
        let mut table_version = 0;
        for row in rows.rows::<Row>().map_err(unavailable)? {
            let row = row.map_err(unavailable)?;
            if matches!(row.columns.first(), Some(Some(CqlValue::Boolean(true)))) {
                return Ok(());
            }
            if let (Some(kind), Some(current)) = (kind, current)
                && let (Some(Int(0)), Some(BigInt(stored))) =
                    (&row.columns[kind], &row.columns[current])
            {
                table_version = *stored;
            }
        }
        if table_version != version {
            return Err(PersistenceError::nexus_table_version_conflict());
        }
        if endpoint.is_some() {
            return Err(PersistenceError::nexus_endpoint_version_conflict());
        }
        Err(PersistenceError::NotFound(format!(
            "nexus endpoint not found for ID: {id}"
        )))
    }
}

#[async_trait]
impl NexusEndpointStore for CassandraQueues {
    fn name(&self) -> &str {
        "cassandra"
    }
    async fn create_or_update_nexus_endpoint(
        &self,
        version: i64,
        endpoint: &NexusEndpoint,
    ) -> Result<()> {
        self.mutate_endpoint(version, &endpoint.id, Some(endpoint))
            .await
    }
    async fn delete_nexus_endpoint(&self, version: i64, id: &str) -> Result<()> {
        self.mutate_endpoint(version, id, None).await
    }
    async fn get_nexus_endpoint(&self, id: &str) -> Result<NexusEndpoint> {
        let query = "SELECT data,data_encoding,version FROM nexus_endpoints WHERE partition=0 AND type=1 AND id=?";
        let result = self
            .session
            .query_unpaged(query, (namespace(id)?,))
            .await
            .map_err(driver_error)?;
        let (data, encoding, version) = result
            .into_rows_result()
            .map_err(unavailable)?
            .maybe_first_row::<(Vec<u8>, String, i64)>()
            .map_err(unavailable)?
            .ok_or_else(|| {
                PersistenceError::NotFound(format!("nexus endpoint not found for ID: {id}"))
            })?;
        Ok(NexusEndpoint {
            id: id.into(),
            version,
            data: DataBlob::from_row(data, &encoding),
        })
    }
    async fn list_nexus_endpoints(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse> {
        let first = request.last_known_table_version == 0 && request.next_page_token.is_empty();
        let suffix = if first {
            "ORDER BY type ASC"
        } else {
            "AND type=1"
        };
        let query = format!(
            "SELECT id,data,data_encoding,version FROM nexus_endpoints WHERE partition=0 {suffix}"
        );
        let (result, next_page_token) = self
            .page(
                query,
                vec![],
                request.page_size.saturating_add(i32::from(first)),
                &request.next_page_token,
            )
            .await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut endpoints = Vec::new();
        let mut table_version = 0;
        for (index, row) in rows
            .rows::<(Uuid, Option<Vec<u8>>, Option<String>, i64)>()
            .map_err(unavailable)?
            .enumerate()
        {
            let (id, data, encoding, version) = row.map_err(unavailable)?;
            if first && index == 0 {
                table_version = version;
                continue;
            }
            let (Some(data), Some(encoding)) = (data, encoding) else {
                return Err(PersistenceError::DataLoss(
                    "missing nexus endpoint payload".into(),
                ));
            };
            endpoints.push(NexusEndpoint {
                id: id.to_string(),
                version,
                data: DataBlob::from_row(data, &encoding),
            });
        }
        if !first {
            let result = self
                .session
                .query_unpaged(
                    "SELECT version FROM nexus_endpoints WHERE partition=0 AND type=0 AND id=?",
                    (Uuid::nil(),),
                )
                .await
                .map_err(driver_error)?;
            table_version = result
                .into_rows_result()
                .map_err(unavailable)?
                .maybe_first_row::<(i64,)>()
                .map_err(unavailable)?
                .unwrap_or_default()
                .0;
            if request.last_known_table_version != 0
                && request.last_known_table_version != table_version
            {
                return Err(PersistenceError::nexus_table_version_conflict());
            }
        }
        Ok(ListNexusEndpointsResponse {
            table_version,
            endpoints,
            next_page_token,
        })
    }
}
