use temporal_proto::temporal::server::api::persistence::v1::{NexusEndpoint, NexusEndpointSpec};
use tonic::{Response, Status};

use super::*;

/// A table with a page for each endpoint, in matching and in the database.
struct Cluster {
    names: watch::Sender<Vec<&'static str>>,
    matching_fails: bool,
    requests: Mutex<Vec<ListNexusEndpointsRequest>>,
}

fn cluster(names: &[&'static str], matching_fails: bool) -> Arc<Cluster> {
    Arc::new(Cluster {
        names: watch::Sender::new(names.to_vec()),
        matching_fails,
        requests: Mutex::default(),
    })
}

fn registry(cluster: &Arc<Cluster>) -> Arc<EndpointRegistry> {
    let config = Collection::noop();
    EndpointRegistry::new(&config, cluster.clone(), cluster.clone())
}

impl Cluster {
    /// The version is the number of endpoints.
    fn page(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, PersistenceError> {
        let names = self.names.borrow();
        let version = names.len() as i64;
        let known = request.last_known_table_version;
        if !request.wait && known != 0 && known != version {
            return Err(PersistenceError::nexus_table_version_conflict());
        }
        let index = request
            .next_page_token
            .first()
            .map_or(0, |i| usize::from(*i));
        let next = index + 1;
        Ok(ListNexusEndpointsResponse {
            next_page_token: (next < names.len())
                .then_some(next as u8)
                .into_iter()
                .collect(),
            table_version: version,
            entries: names[index..next.min(names.len())]
                .iter()
                .map(|name| NexusEndpointEntry {
                    version: 1,
                    id: format!("{name}-id"),
                    endpoint: Some(NexusEndpoint {
                        spec: Some(NexusEndpointSpec {
                            name: (*name).into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                })
                .collect(),
        })
    }
}

#[tonic::async_trait]
impl MatchingService for Cluster {
    async fn list_nexus_endpoints(
        &self,
        request: Request<ListNexusEndpointsRequest>,
    ) -> Result<Response<ListNexusEndpointsResponse>, Status> {
        let request = request.into_inner();
        lock(&self.requests).push(request.clone());
        if self.matching_fails {
            return Err(Status::unavailable("no matching"));
        }
        if request.wait {
            let known = request.last_known_table_version;
            let mut names = self.names.subscribe();
            let _ = names.wait_for(|names| names.len() as i64 != known).await;
        }
        let page = self.page(&request).map_err(ServiceError::from)?;
        Ok(Response::new(page))
    }
}

#[async_trait]
impl Endpoints for Cluster {
    async fn get(&self, _: &str) -> Result<NexusEndpointEntry, PersistenceError> {
        unreachable!("the registry has no lookup by ID")
    }

    async fn list(
        &self,
        request: ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, PersistenceError> {
        self.page(&request)
    }
}

#[tokio::test(start_paused = true)]
async fn follows_changes() {
    let cluster = cluster(&["a", "b", "c"], false);
    let registry = registry(&cluster);
    let error = registry.by_name("a").await.unwrap_err();
    assert_eq!(error.message(), "nexus is disabled");
    registry.start();
    for name in ["a", "b", "c"] {
        assert_eq!(
            registry.by_name(name).await.unwrap().id,
            format!("{name}-id")
        );
    }
    let error = registry.by_name("d").await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(error.message(), "could not find Nexus endpoint by name: d");

    cluster.names.send_replace(vec!["a", "d"]);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(registry.by_name("d").await.is_ok());
    assert!(registry.by_name("b").await.is_err());
    // Three pages, a long poll with two pages, and the next long poll.
    let waits: Vec<_> = lock(&cluster.requests).iter().map(|r| r.wait).collect();
    assert_eq!(waits, [false, false, false, true, false, true]);
    registry.stop();
    assert!(registry.by_name("a").await.is_err());
}

#[tokio::test(start_paused = true)]
async fn loads_from_the_database_without_matching() {
    let cluster = cluster(&["a", "b"], true);
    let registry = registry(&cluster);
    registry.start();
    assert!(registry.by_name("b").await.is_ok());
    registry.stop();
}

#[tokio::test]
async fn starts_again_if_the_table_changes_between_pages() {
    let cluster = cluster(&["a", "b"], false);
    let registry = registry(&cluster);
    let source = Source::Matching;
    let page = registry.page(source, 0, Bytes::new(), false).await.unwrap();
    cluster.names.send_replace(vec!["a", "b", "c"]);
    let next = registry.page(source, page.table_version, page.next_page_token, false);
    assert!(is_conflict(&next.await.unwrap_err()));
    assert_eq!(registry.all(source).await.unwrap().by_name.len(), 3);
}
