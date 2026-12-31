use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use temporal_common::metrics::Handler;
use temporal_persistence::{PersistenceError, time::to_rfc3339_nano};
use temporal_persistence_visibility::{
    elasticsearch::{BulkProcessor, HttpBulkTransport, ProcessorConfig, WorkflowList, WriteStore},
    store::{Division, Page, Query, SearchAttributeSources, Store},
};
use temporal_searchattribute::testing::{TestMapper, TestMapperProvider, TestProvider};

#[derive(Deserialize)]
struct Input {
    operation: Option<String>,
    query: String,
    size: i32,
    token: Option<Value>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let input: Input = serde_json::from_reader(std::io::stdin()).unwrap();
    let http = HttpBulkTransport::new(
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap(),
        "http://127.0.0.1:19200".parse().unwrap(),
        true,
    );
    let attributes = SearchAttributeSources {
        types: Arc::new(TestProvider::Elasticsearch),
        mappers: Arc::new(TestMapperProvider::new(TestMapper::default())),
    };
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: NonZeroUsize::MIN,
            actions: Some(NonZeroUsize::MIN),
            bytes: None,
            interval: Duration::ZERO,
        },
        Arc::new(http.clone()),
    );
    let store = WriteStore::start(
        "temporal_visibility_v1_eval_list".into(),
        attributes.types.clone(),
        processor,
        Duration::from_secs(10).into(),
    )
    .await
    .with_workflow_list(WorkflowList::new(http, attributes, Handler::noop()));
    let query = Query {
        operation: "ListWorkflowExecutions".into(),
        namespace_id: "bfd5c907-f899-4baf-a7b2-2ab85e623ebd".into(),
        namespace: "test-namespace".into(),
        division: Division::Workflows,
        query: input.query,
    };
    let token = input
        .token
        .map(|t| serde_json::to_vec(&t).unwrap())
        .unwrap_or_default();
    if input.operation.as_deref() == Some("count") {
        let result = store.count(&query).await;
        store.close().await;
        match result {
            Ok(count) => {
                let groups: Vec<_> = count
                    .groups
                    .iter()
                    .map(|(keys, n)| {
                        let key = &keys[0];
                        let metadata: std::collections::BTreeMap<_, _> = key
                            .metadata
                            .iter()
                            .map(|(k, v)| (k, STANDARD.encode(v)))
                            .collect();
                        json!([STANDARD.encode(&key.data), metadata, n])
                    })
                    .collect();
                println!("{}", json!({"count":count.count,"groups":groups}));
            }
            Err(PersistenceError::InvalidArgument(_)) => println!("{{\"invalid\":true}}"),
            Err(e) => panic!("{e}"),
        };
        return;
    }
    let result = if input.operation.as_deref() == Some("get") {
        store
            .get(
                &query.namespace_id,
                &query.query,
                &format!("wf-{}", query.query),
            )
            .await
            .map(|execution| Page {
                executions: vec![execution],
                ..Page::default()
            })
    } else {
        store.list(&query, input.size, &token).await
    };
    store.close().await;
    let page = match result {
        Ok(page) => page,
        Err(PersistenceError::Unavailable(message)) => {
            println!("{}", json!({"missing":message}));
            return;
        }
        Err(PersistenceError::InvalidArgument(_)) => {
            println!("{{\"invalid\":true}}");
            return;
        }
        Err(e) => panic!("{e}"),
    };
    let mut rows = Vec::new();
    for item in page.executions {
        let mut attributes = serde_json::Map::new();
        for (key, payload) in item.search_attributes.unwrap_or_default().indexed_fields {
            attributes.insert(key, json!(STANDARD.encode(&payload.data)));
        }
        rows.push(json!([
            item.run_id,
            item.workflow_id,
            item.namespace_id,
            item.type_name,
            item.status,
            to_rfc3339_nano(item.start_time),
            to_rfc3339_nano(item.execution_time),
            to_rfc3339_nano(item.close_time),
            item.execution_duration.as_nanos(),
            item.history_length,
            item.history_size_bytes,
            item.state_transition_count,
            item.task_queue,
            item.parent_workflow_id,
            item.parent_run_id,
            item.root_workflow_id,
            item.root_run_id,
            STANDARD.encode(&item.memo.data),
            item.memo.encoding_type.as_str(),
            attributes
        ]));
    }
    let token: Value = if page.next_page_token.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&page.next_page_token).unwrap()
    };
    println!("{}", json!({"rows":rows,"token":token}));
}
