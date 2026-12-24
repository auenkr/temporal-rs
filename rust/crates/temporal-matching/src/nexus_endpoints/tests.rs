use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use temporal_dynamicconfig::MemoryClient;
use temporal_persistence::manager::{Calls, RetryPolicy};
use temporal_persistence::store::NexusEndpointStore;
use temporal_persistence::types::{
    ListNexusEndpointsResponse as StoredPage, NexusEndpoint as Row,
};
use tonic::Code;

use super::*;
use crate::clock::EventTimeSource;

type Stored<T> = Result<T, PersistenceError>;

#[derive(Default)]
struct Rows {
    version: i64,
    rows: BTreeMap<String, Row>,
    /// Changes the table once, after the first page of a load.
    change_after_page: bool,
}

/// A table in memory that checks versions like the database.
#[derive(Default)]
struct Store(Mutex<Rows>);

impl Rows {
    fn check(&mut self, known: i64) -> Stored<()> {
        if known != self.version {
            return Err(PersistenceError::nexus_table_version_conflict());
        }
        self.version += 1;
        Ok(())
    }
}

#[async_trait]
impl NexusEndpointStore for Store {
    fn name(&self) -> &str {
        "memory"
    }

    async fn create_or_update_nexus_endpoint(&self, known: i64, row: &Row) -> Stored<()> {
        let mut rows = lock(&self.0);
        rows.check(known)?;
        let mut row = row.clone();
        row.version += 1;
        rows.rows.insert(row.id.clone(), row);
        Ok(())
    }

    async fn delete_nexus_endpoint(&self, known: i64, id: &str) -> Stored<()> {
        let mut rows = lock(&self.0);
        rows.check(known)?;
        rows.rows.remove(id);
        Ok(())
    }

    async fn get_nexus_endpoint(&self, _: &str) -> Stored<Row> {
        unimplemented!()
    }

    async fn list_nexus_endpoints(&self, request: &LoadRequest) -> Stored<StoredPage> {
        let mut rows = lock(&self.0);
        let known = request.last_known_table_version;
        if known != 0 && known != rows.version {
            return Err(PersistenceError::nexus_table_version_conflict());
        }
        let after = String::from_utf8(request.next_page_token.clone()).unwrap();
        let size = request.page_size as usize;
        let all = rows.rows.values().filter(|row| row.id > after);
        let endpoints: Vec<_> = all.take(size).cloned().collect();
        let last = endpoints.last().filter(|_| endpoints.len() == size);
        let response = StoredPage {
            table_version: rows.version,
            next_page_token: last.map(|row| row.id.clone().into()).unwrap_or_default(),
            endpoints,
        };
        if size > 0 && std::mem::take(&mut rows.change_after_page) {
            rows.version += 1;
        }
        Ok(response)
    }
}

struct Fixture {
    endpoints: Arc<NexusEndpoints>,
    store: Arc<Store>,
    is_owner: Arc<AtomicBool>,
}

fn node(store: &Arc<Store>) -> Fixture {
    let is_owner = Arc::new(AtomicBool::new(true));
    let owner = is_owner.clone();
    let time = Arc::new(EventTimeSource::default());
    let endpoints = NexusEndpoints::new(
        &Collection::new(MemoryClient::new()),
        NexusEndpointManager::new(store.clone(), Calls::new(RetryPolicy::NEVER, None)),
        7,
        time,
        Box::new(move || Ok(owner.load(Ordering::SeqCst))),
    );
    Fixture {
        endpoints: Arc::new(endpoints),
        store: store.clone(),
        is_owner,
    }
}

fn call() -> CallContext {
    CallContext::new(None, Default::default())
}

fn spec(name: &str) -> Option<NexusEndpointSpec> {
    Some(NexusEndpointSpec {
        name: name.into(),
        ..Default::default()
    })
}

fn request(page_size: i32, known: i64) -> ListNexusEndpointsRequest {
    ListNexusEndpointsRequest {
        page_size,
        last_known_table_version: known,
        ..Default::default()
    }
}

fn wait(known: i64) -> ListNexusEndpointsRequest {
    ListNexusEndpointsRequest {
        wait: true,
        ..request(10, known)
    }
}

impl Fixture {
    async fn create(&self, name: &str) -> NexusEndpointEntry {
        self.endpoints.create(spec(name), &call()).await.unwrap()
    }

    async fn update(&self, id: &str, version: i64, name: &str) -> Result<NexusEndpointEntry> {
        let request = UpdateNexusEndpointRequest {
            id: id.into(),
            version,
            spec: spec(name),
        };
        self.endpoints.update(request, &call()).await
    }

    async fn list(
        &self,
        request: ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse> {
        self.endpoints.list(&request, &call()).await
    }
}

#[test]
fn the_owner_is_found_as_in_go() {
    assert_eq!(routing_key(), "not-applicable:not-applicable:0");
}

#[tokio::test(start_paused = true)]
async fn creates_updates_and_deletes() {
    let f = node(&Arc::default());
    let a = f.create("a").await;
    assert_eq!(a.version, 1);
    let endpoint = a.endpoint.as_ref().unwrap();
    assert_eq!(endpoint.clock, Some(hlc::zero(7)));
    assert!(endpoint.created_time.is_some());

    let error = f.endpoints.create(spec("a"), &call()).await.unwrap_err();
    assert_eq!(error.code(), Code::AlreadyExists);
    assert_eq!(
        error.message(),
        "error creating Nexus endpoint. Endpoint with name a already registered"
    );

    let error = f.update(&a.id, 3, "b").await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "nexus endpoint version mismatch. received: 3 expected 1"
    );
    let error = f.update("other", 1, "b").await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);

    let b = f.update(&a.id, 1, "b").await.unwrap();
    assert_eq!((b.version, &b.id), (2, &a.id));
    let endpoint = b.endpoint.as_ref().unwrap();
    assert_eq!(endpoint.clock.unwrap().cluster_id, 7);
    assert_eq!(endpoint.created_time, None);

    f.endpoints.delete(&a.id, &call()).await.unwrap();
    let error = f.endpoints.delete(&a.id, &call()).await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    f.create("b").await;
    assert_eq!(f.list(request(10, 0)).await.unwrap().table_version, 4);
    assert_eq!(lock(&f.store.0).version, 4);
}

#[tokio::test(start_paused = true)]
async fn lists_in_pages() {
    let f = node(&Arc::default());
    for name in ["a", "b", "c"] {
        f.create(name).await;
    }
    let first = f.list(request(2, 0)).await.unwrap();
    assert_eq!((first.entries.len(), first.table_version), (2, 3));
    let next = ListNexusEndpointsRequest {
        next_page_token: first.next_page_token.clone(),
        ..request(2, 3)
    };
    let last = f.list(next.clone()).await.unwrap();
    assert_eq!(last.entries[0].id.as_bytes(), first.next_page_token);
    assert_eq!(last.entries.len(), 1);
    assert!(last.next_page_token.is_empty());
    assert!(first.entries[1].id < last.entries[0].id);

    let id = last.entries[0].id.clone();
    f.endpoints.delete(&id, &call()).await.unwrap();
    let error = f.list(next.clone()).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "nexus endpoints table version mismatch. received: 3 expected 4"
    );
    let gone = ListNexusEndpointsRequest {
        last_known_table_version: 0,
        ..next.clone()
    };
    let error = f.list(gone).await.unwrap_err();
    assert_eq!(
        error.message(),
        "could not find endpoint indicated by nexus list endpoints next page token"
    );
    let waiting = ListNexusEndpointsRequest { wait: true, ..next };
    let error = f.list(waiting).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
}

#[tokio::test(start_paused = true)]
async fn loads_all_pages_again_if_the_table_changes() {
    let f = node(&Arc::default());
    for i in 0..LOAD_PAGE_SIZE + 5 {
        f.create(&i.to_string()).await;
    }
    lock(&f.store.0).change_after_page = true;
    let other = node(&f.store);
    let all = other.list(request(1000, 0)).await.unwrap();
    assert_eq!(all.entries.len() as i32, LOAD_PAGE_SIZE + 5);
    assert_eq!(all.table_version, i64::from(LOAD_PAGE_SIZE) + 6);
}

#[tokio::test(start_paused = true)]
async fn long_polls_return_on_changes() {
    let f = node(&Arc::default());
    // A caller without a table gets it at once.
    f.create("a").await;
    assert_eq!(f.list(wait(0)).await.unwrap().entries.len(), 1);

    let endpoints = f.endpoints.clone();
    let poll = tokio::spawn(async move { endpoints.list(&wait(1), &call()).await });
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert!(!poll.is_finished());
    f.create("b").await;
    assert_eq!(poll.await.unwrap().unwrap().entries.len(), 2);

    // Without news, the answer comes before the deadline.
    let start = Instant::now();
    let deadline = start + std::time::Duration::from_secs(10);
    let limited = CallContext::new(Some(deadline), Default::default());
    let response = f.endpoints.list(&wait(2), &limited).await.unwrap();
    assert_eq!(response.table_version, 2);
    assert_eq!(start.elapsed().as_secs(), 9);
}

#[tokio::test(start_paused = true)]
async fn follows_the_owner() {
    let f = node(&Arc::default());
    f.create("a").await;
    let previous = node(&f.store);
    previous.create("b").await;
    // The write of the previous owner is not known yet.
    let error = f.endpoints.create(spec("c"), &call()).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);

    f.endpoints.check_ownership();
    let news = f.list(wait(1)).await.unwrap();
    assert_eq!((news.table_version, news.entries.len()), (2, 2));
    f.create("c").await;

    let endpoints = f.endpoints.clone();
    let poll = tokio::spawn(async move { endpoints.list(&wait(3), &call()).await });
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    f.is_owner.store(false, Ordering::SeqCst);
    f.endpoints.check_ownership();
    let error = poll.await.unwrap().unwrap_err();
    assert_eq!(error.code(), Code::Aborted);
    assert_eq!(error.message(), "Nexus endpoints table ownership lost");
    let error = f.list(request(1, 0)).await.unwrap_err();
    assert_eq!(
        error.message(),
        "matching node doesn't think it's the Nexus endpoints table owner"
    );
}
