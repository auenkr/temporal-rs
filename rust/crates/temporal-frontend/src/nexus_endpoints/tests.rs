use std::sync::Mutex;

use async_trait::async_trait;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::{
    api::common::v1::Payload,
    server::api::{clock::v1::HybridLogicalClock, persistence::v1::NexusEndpoint},
};
use tonic::Response;

use super::*;
use crate::chain::testing::{self, CURRENT, NAMESPACE, lock};

const ID: &str = "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b";

/// Matching and the database, with three endpoints.
#[derive(Default)]
struct Table {
    created: Mutex<Vec<NexusEndpointSpec>>,
    pages: Mutex<Vec<matching::ListNexusEndpointsRequest>>,
    fails: bool,
}

fn stored(name: &str, namespace_id: &str) -> NexusEndpointSpec {
    NexusEndpointSpec {
        name: name.into(),
        description: None,
        target: Some(NexusEndpointTarget {
            variant: Some(StoredVariant::Worker(nexus_endpoint_target::Worker {
                namespace_id: namespace_id.into(),
                task_queue: "queue".into(),
            })),
        }),
    }
}

fn entry(id: &str, version: i64) -> NexusEndpointEntry {
    let endpoint = NexusEndpoint {
        clock: Some(HybridLogicalClock {
            wall_clock: 5000,
            ..Default::default()
        }),
        spec: Some(stored(&format!("name-{id}"), "test-namespace-id")),
        created_time: Some(Default::default()),
    };
    NexusEndpointEntry {
        id: id.into(),
        version,
        endpoint: Some(endpoint),
    }
}

#[tonic::async_trait]
impl MatchingService for Table {
    async fn create_nexus_endpoint(
        &self,
        request: Request<matching::CreateNexusEndpointRequest>,
    ) -> Result<Response<matching::CreateNexusEndpointResponse>, Status> {
        lock(&self.created).push(request.into_inner().spec.unwrap());
        Ok(Response::new(matching::CreateNexusEndpointResponse {
            entry: Some(entry(ID, 1)),
        }))
    }

    async fn delete_nexus_endpoint(
        &self,
        request: Request<matching::DeleteNexusEndpointRequest>,
    ) -> Result<Response<matching::DeleteNexusEndpointResponse>, Status> {
        assert_eq!(request.into_inner().id, ID);
        Ok(Response::new(Default::default()))
    }
}

#[async_trait]
impl Endpoints for Table {
    async fn get(&self, id: &str) -> Result<NexusEndpointEntry, PersistenceError> {
        if self.fails {
            return Err(PersistenceError::Unavailable("secret".into()));
        }
        if id != ID {
            return Err(PersistenceError::NotFound("missing".into()));
        }
        Ok(entry(id, 2))
    }

    async fn list(
        &self,
        request: matching::ListNexusEndpointsRequest,
    ) -> Result<matching::ListNexusEndpointsResponse, PersistenceError> {
        lock(&self.pages).push(request.clone());
        if self.fails {
            return Err(PersistenceError::Unavailable("secret".into()));
        }
        let (id, next) = match &*request.next_page_token {
            b"" => ("a", "b"),
            b"b" => ("b", "c"),
            _ => ("c", ""),
        };
        Ok(matching::ListNexusEndpointsResponse {
            table_version: 1,
            entries: vec![entry(id, 1)],
            next_page_token: next.into(),
        })
    }
}

fn client_of(table: Table) -> (NexusEndpoints, Arc<Table>) {
    let table = Arc::new(table);
    let store = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]);
    let config = testing::config(&[]);
    let client = NexusEndpoints::new(&config, store.registry(), table.clone(), table.clone());
    (client, table)
}

fn worker(namespace: &str, task_queue: &str) -> Option<EndpointTarget> {
    Some(EndpointTarget {
        variant: Some(Variant::Worker(endpoint_target::Worker {
            namespace: namespace.into(),
            task_queue: task_queue.into(),
        })),
    })
}

fn external(url: &str) -> Option<EndpointTarget> {
    Some(EndpointTarget {
        variant: Some(Variant::External(endpoint_target::External {
            url: url.into(),
        })),
    })
}

fn spec(name: &str, target: Option<EndpointTarget>) -> EndpointSpec {
    EndpointSpec {
        name: name.into(),
        description: None,
        target,
    }
}

#[tokio::test]
async fn creates() {
    let (client, table) = client_of(Table::default());
    let request = CreateNexusEndpointRequest {
        spec: Some(spec("name", worker(NAMESPACE, "queue"))),
    };
    let endpoint = client.create(Request::new(request)).await.unwrap().endpoint;
    let endpoint = endpoint.unwrap();
    assert_eq!(
        endpoint.url_prefix,
        format!("/nexus/endpoints/{ID}/services")
    );
    assert_eq!(endpoint.last_modified_time, None);
    let name = format!("name-{ID}");
    assert_eq!(endpoint.spec, Some(spec(&name, worker(NAMESPACE, "queue"))));
    assert_eq!(*lock(&table.created), [stored("name", "test-namespace-id")]);
}

#[tokio::test]
async fn rejects_invalid_specifications() {
    let (client, _) = client_of(Table::default());
    let pattern = r#"endpoint name must match the regex: "^[a-zA-Z][a-zA-Z0-9\\-]*[a-zA-Z0-9]$""#;
    let valid = || worker(NAMESPACE, "queue");
    let long = "a".repeat(300);
    for (spec, message) in [
        (
            spec("", None),
            "endpoint name not set, empty target variant",
        ),
        (spec("a", valid()), pattern),
        (spec("a_b", valid()), pattern),
        (spec("a-", valid()), pattern),
        (spec("1a", valid()), pattern),
        (
            spec(&long, valid()),
            "endpoint name exceeds length limit of 200",
        ),
        (
            spec("ab", worker("", "")),
            r#"target namespace not set, invalid target task queue: "taskQueue is not set""#,
        ),
        (spec("ab", external("")), "empty target URL"),
        (
            spec("ab", external("ftp://host")),
            r#"invalid target URL scheme: "ftp", expected http or https"#,
        ),
        (
            spec("ab", external("http://a b")),
            r#"invalid target URL: parse "http://a b": invalid character " " in host name"#,
        ),
    ] {
        let error = client.validate(&spec).await.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(error.message(), message);
    }
    let missing = client
        .validate(&spec("ab", worker("missing", "queue")))
        .await;
    let missing = missing.unwrap_err();
    assert_eq!(missing.code(), tonic::Code::FailedPrecondition);
    let described = EndpointSpec {
        description: Some(Payload {
            data: vec![0; 30_000].into(),
            ..Default::default()
        }),
        ..spec("ab", external("https://host/path"))
    };
    let error = client.validate(&described).await.unwrap_err();
    assert!(
        error
            .message()
            .starts_with("description size exceeds limit of ")
    );
}

#[tokio::test]
async fn deletes() {
    let (client, _) = client_of(Table::default());
    let delete = |id: &str, version| {
        client.delete(Request::new(DeleteNexusEndpointRequest {
            id: id.into(),
            version,
        }))
    };
    delete(ID, 1).await.unwrap();
    let message = async |id, version| delete(id, version).await.unwrap_err().message().to_owned();
    assert_eq!(
        message("", 0).await,
        "endpoint ID not set, endpoint version is non-positive"
    );
    assert_eq!(
        message("x", 1).await,
        r#"malformed endpoint ID: "invalid UUID length: 1""#
    );
}

#[tokio::test]
async fn gets() {
    let (client, _) = client_of(Table::default());
    let request = |id: &str| Request::new(GetNexusEndpointRequest { id: id.into() });
    let endpoint = client.get(request(ID)).await.unwrap().endpoint.unwrap();
    assert_eq!((endpoint.version, &*endpoint.id), (2, ID));
    assert_eq!(endpoint.last_modified_time.unwrap().seconds, 5);
    let other = ID.replace('d', "e");
    let error = client.get(request(&other)).await.unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (tonic::Code::NotFound, "missing")
    );

    let (client, _) = client_of(Table {
        fails: true,
        ..Default::default()
    });
    let error = client.get(request(ID)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    let message = format!("error looking up Nexus endpoint with ID `{ID}`");
    assert_eq!(error.message(), message);
    let error = client.list(Request::new(Default::default())).await;
    let error = error.unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (tonic::Code::Internal, LIST_ERROR)
    );
}

#[tokio::test]
async fn lists() {
    let (client, table) = client_of(Table::default());
    let list = |name: &str, page_size, token: &'static str| {
        client.list(Request::new(ListNexusEndpointsRequest {
            page_size,
            next_page_token: token.into(),
            name: name.into(),
        }))
    };
    let page = list("", 7, "b").await.unwrap();
    assert_eq!(
        (&*page.endpoints[0].id, &*page.next_page_token),
        ("b", &b"c"[..])
    );
    assert_eq!(table.pages.lock().unwrap().pop().unwrap().page_size, 7);
    let page = list("name-c", -1, "ignored").await.unwrap();
    assert_eq!(page.endpoints[0].id, "c");
    assert!(page.next_page_token.is_empty());
    assert_eq!(lock(&table.pages).len(), 3);
    assert!(list("name-d", 0, "").await.unwrap().endpoints.is_empty());
    let error = list("", -1, "").await.unwrap_err();
    assert_eq!(error.message(), "page_size is negative");
    let error = list("", 1_000_000, "").await.unwrap_err();
    assert!(error.message().starts_with("page_size exceeds limit of "));
}
