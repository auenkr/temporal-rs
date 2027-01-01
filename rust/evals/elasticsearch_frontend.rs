//! Installed only in the isolated Actions checkout.
use super::{
    CURRENT, History, Matching, NAMESPACE, Services, WorkerStates, plain_handler, testing,
    visibility,
};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::Property;
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams,
    elasticsearch::{BulkProcessor, HttpBulkTransport, ProcessorConfig, new_workflow_manager},
    query::ChasmMapper,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowServiceServer;
use temporal_searchattribute::testing::{TestMapper, TestMapperProvider, TestProvider};
use tonic::transport::{Server, server::TcpIncoming};
struct Empty;
impl ChasmRegistry for Empty {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}
#[tokio::test]
async fn serve_visibility() {
    let dir = std::path::PathBuf::from(std::env::var_os("NODE_RESULTS").unwrap());
    let history = std::env::var_os("HISTORY_FRONTEND").is_some();
    let mut record = testing::namespace(NAMESPACE, CURRENT);
    record.namespace.info.as_mut().unwrap().id = if history {
        "07f740a0-f6bb-4157-a30f-22063109b9e6"
    } else {
        "bfd5c907-f899-4baf-a7b2-2ab85e623ebd"
    }
    .into();
    let registry = testing::Store::new(vec![record]).registry();
    let http = HttpBulkTransport::new(
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap(),
        "http://127.0.0.1:19200".parse().unwrap(),
        true,
    );
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: NonZeroUsize::MIN,
            actions: Some(NonZeroUsize::MIN),
            bytes: None,
            interval: Duration::ZERO,
        },
        Arc::new(http.clone()),
    );
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            types: Arc::new(if history {
                TestProvider::Sql
            } else {
                TestProvider::Elasticsearch
            }),
            mappers: Arc::new(TestMapperProvider::new(TestMapper::default())),
        },
        namespaces: registry.clone(),
        chasm: Arc::new(Empty),
        custom_store: None,
        metrics: Handler::noop(),
    };
    let config = ManagerConfig {
        max_read_qps: Property::fixed(1000),
        max_write_qps: Property::fixed(1000),
        operator_rps_ratio: Property::fixed(0.2),
        slow_query_threshold: Property::fixed(Duration::from_secs(5).into()),
        read_from_secondary: Property::fixed(false),
        shadow_read: Property::fixed(false),
        secondary_writing_mode: Property::fixed("off".into()),
    };
    let manager = new_workflow_manager(
        std::env::var("REMOVAL_INDEX").unwrap_or_else(|_| {
            if history {
                "temporal_visibility_v1_eval_history_rust"
            } else {
                "temporal_visibility_v1_eval_list"
            }
            .into()
        }),
        processor,
        Duration::from_secs(10).into(),
        http,
        &params,
        &config,
    )
    .await;
    let mut stores = visibility::stores();
    stores.visibility = manager.clone();
    let handler = plain_handler(
        &testing::config(&[]),
        registry,
        Services {
            history: Arc::new(History::default()),
            matching: Arc::new(Matching::default()),
            matching_routes: None,
            worker_states: Arc::new(WorkerStates::default()),
            stores,
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    std::fs::write(
        dir.join("frontend.addr"),
        listener.local_addr().unwrap().to_string(),
    )
    .unwrap();
    Server::builder()
        .add_service(WorkflowServiceServer::new(handler))
        .serve_with_incoming_shutdown(TcpIncoming::from(listener), async {
            while !dir.join("frontend.stop").exists() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
    manager.close().await;
}
