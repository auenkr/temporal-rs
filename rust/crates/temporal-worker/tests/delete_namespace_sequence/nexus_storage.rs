use super::*;
use temporal_config::Sql;
use temporal_persistence::{
    manager::{Calls, NexusEndpointManager},
    sql::SqlFactory,
    store::DataStoreFactory,
};

struct Reader {
    manager: NexusEndpointManager,
    pages: Mutex<Vec<Value>>,
}

#[async_trait]
impl EndpointPages for Reader {
    async fn list(
        &self,
        req: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, ServiceError> {
        let res = self.manager.list(req).await?;
        let entries: Vec<_> = res
            .entries
            .iter()
            .map(|e| json!([e.id, e.version, e.endpoint.spec.as_ref().unwrap().name]))
            .collect();
        self.pages.lock().unwrap().push(json!([
            req.last_known_table_version,
            req.page_size,
            std::str::from_utf8(&req.next_page_token).unwrap(),
            res.table_version,
            entries,
            std::str::from_utf8(&res.next_page_token).unwrap()
        ]));
        Ok(res)
    }
}

#[tokio::test]
#[ignore = "isolated Actions PostgreSQL Nexus fixtures"]
async fn postgres_validation() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let mut rows = Vec::new();
    for db in ["worker_nexus_empty", "worker_nexus_seeded"] {
        let sql = Sql {
            plugin_name: "postgres12".into(),
            database_name: db.into(),
            connect_addr: "127.0.0.1:5432".into(),
            connect_protocol: "tcp".into(),
            user: "nexus_reader".into(),
            password: "reader".into(),
            max_conns: 3,
            max_idle_conns: 1,
            ..Default::default()
        };
        let factory = SqlFactory::new(&sql, "active").await.unwrap();
        let reader = Arc::new(Reader {
            manager: NexusEndpointManager::new(
                factory.new_nexus_endpoint_store().unwrap(),
                Calls::default(),
            ),
            pages: Mutex::default(),
        });
        let client = MemoryClient::new();
        let registry = probe(&client, reader.clone());
        let cases: &[(&str, i64, bool, usize)] = if db == "worker_nexus_empty" {
            &[("tenant-4", 2, false, 1)]
        } else {
            &[
                ("tenant-2", 2, false, 1),
                ("tenant-4", 1, false, 4),
                ("tenant-4", 2, false, 2),
                ("tenant-4", 3, false, 2),
                ("missing", 2, false, 3),
                ("missing", 3, false, 2),
                ("tenant-4", 1, true, 0),
            ]
        };
        for &(id, size, bypass, expected) in cases {
            let _allow = client.override_setting(
                &keys::ALLOW_DELETE_NAMESPACE_IF_NEXUS_ENDPOINT_TARGET,
                bypass,
            );
            let _size = client.override_setting(&keys::NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE, size);
            let chain = execute(&registry, id, "evals-source").await;
            let pages = std::mem::take(&mut *reader.pages.lock().unwrap());
            assert_eq!(pages.len(), expected);
            rows.push(json!([db, id, size, bypass, pages, chain]));
        }
    }
    assert_eq!(rows.len(), 8);
    let dir = std::env::var_os("RESULTS").unwrap();
    std::fs::write(
        std::path::PathBuf::from(dir).join("rust.json"),
        serde_json::to_vec(&rows).unwrap(),
    )
    .unwrap();
}
