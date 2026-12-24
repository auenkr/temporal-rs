//! The client of the concurrency service, which batches requests for the same limiter. Port of
//! `go/chasm/lib/flowcontrol/concurrency/client.go`.

use std::sync::Arc;

use async_trait::async_trait;
use prost::Message;
use temporal_common::headers;
use temporal_dynamicconfig::keys::BatcherOptions;
use temporal_proto::temporal::server::api::persistence::v1::ChasmComponentRef;
use temporal_proto::temporal::server::api::taskqueue::v1::SlotOwner;
use temporal_streambatcher::{KeyedBatcher, Options};
use tokio::time::{Instant, timeout_at};
use tonic::metadata::MetadataMap;

pub use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::{
    ConcurrencyServiceBatchRequest as BatchRequest,
    ConcurrencyServiceBatchResponse as BatchResponse, ConcurrencyServiceWaitRequest as WaitRequest,
    ConcurrencyServiceWaitResponse as WaitResponse,
};

use crate::error::{Error, Result};

/// The service that owns the slots of concurrency limiters. Dropping a future cancels the call.
#[async_trait]
pub trait ConcurrencyClient: Send + Sync {
    async fn batch(
        &self,
        request: BatchRequest,
        deadline: Option<Instant>,
    ) -> Result<BatchResponse>;

    /// A long poll that returns when some waiters should try to reserve.
    async fn wait(&self, request: WaitRequest) -> Result<WaitResponse>;
}

/// Gets the namespace ID, key, generation and available slots of a limiter.
pub(super) type HintHandler = Box<dyn Fn(&str, &str, i64, i32) + Send + Sync>;

struct Item {
    request: BatchRequest,
    deadline: Option<Instant>,
    /// Of the request that the caller works on.
    headers: Arc<MetadataMap>,
}

/// Reports the limiter state in a response once, before any caller gets its result, so callers see
/// the updated state when their call returns. Callers get only the results of their own slots.
pub(super) struct BatchingClient {
    client: Arc<dyn ConcurrencyClient>,
    batchers: KeyedBatcher<(String, String), Item, Result<BatchResponse>>,
}

impl BatchingClient {
    pub(super) fn new(
        client: Arc<dyn ConcurrencyClient>,
        options: BatcherOptions,
        on_hint: HintHandler,
    ) -> Self {
        let options = Options {
            max_items: options.max_items.max(1) as usize,
            min_delay: options.min_delay.to_std(),
            max_delay: options.max_delay.to_std(),
            idle_time: options.idle_time.to_std(),
            clear_interval: options.clear_interval.to_std(),
        };
        let shared = Arc::new((client.clone(), on_hint));
        let process = move |(namespace_id, key), items| {
            let shared = shared.clone();
            async move { apply_batch(&*shared.0, &shared.1, namespace_id, key, items).await }
        };
        Self {
            client,
            batchers: KeyedBatcher::new(process, options),
        }
    }

    pub(super) async fn batch(
        &self,
        request: BatchRequest,
        deadline: Option<Instant>,
    ) -> Result<BatchResponse> {
        let key = (request.namespace_id.clone(), request.key.clone());
        let item = Item {
            request,
            deadline,
            headers: headers::current(),
        };
        let result = self.batchers.add(key, item);
        before(deadline, async {
            result
                .await
                .unwrap_or_else(|_| Err(Error::internal("nil response")))
        })
        .await
    }

    pub(super) async fn wait(&self, request: WaitRequest) -> Result<WaitResponse> {
        self.client.wait(request).await
    }
}

async fn before<T>(deadline: Option<Instant>, call: impl Future<Output = Result<T>>) -> Result<T> {
    let Some(deadline) = deadline else {
        return call.await;
    };
    timeout_at(deadline, call)
        .await
        .unwrap_or_else(|_| Err(Error::deadline_exceeded("context deadline exceeded")))
}

/// Merges the requests for one limiter into one call and splits its result again.
async fn apply_batch(
    client: &dyn ConcurrencyClient,
    on_hint: &HintHandler,
    namespace_id: String,
    key: String,
    items: Vec<Item>,
) -> Vec<Result<BatchResponse>> {
    // The call is made for the most patient caller.
    let callers = items.iter().map(|i| (i.deadline, i.headers.clone()));
    let (deadline, headers) = callers
        .reduce(|a, b| match (a.0, b.0) {
            (Some(first), Some(second)) if first >= second => a,
            (None, _) => a,
            _ => b,
        })
        .unwrap_or_default();

    let mut merged = BatchRequest {
        namespace_id,
        key,
        ..Default::default()
    };
    let mut counts = Vec::with_capacity(items.len());
    for Item { request, .. } in items {
        counts.push((request.reserve_slots.len(), request.commit_slots.len()));
        let is_newer = merged.config_update.is_none()
            || request.config_update_version > merged.config_update_version;
        if request.config_update.is_some() && is_newer {
            merged.config_update = request.config_update;
            merged.config_update_version = request.config_update_version;
        }
        // Owners belong to slots by index, so keep those of the next item in line.
        let mut owners = request.reserve_slot_owners;
        owners.resize_with(request.reserve_slots.len(), SlotOwner::default);
        merged.reserve_slot_owners.append(&mut owners);
        merged.reserve_slots.extend(request.reserve_slots);
        merged
            .cancel_reservation_slots
            .extend(request.cancel_reservation_slots);
        merged.commit_slots.extend(request.commit_slots);
        merged.release_slots.extend(request.release_slots);
    }

    let expected = (merged.reserve_slots.len(), merged.commit_slots.len());
    let (namespace_id, key) = (merged.namespace_id.clone(), merged.key.clone());
    let call = headers::scope::scope(headers, client.batch(merged, deadline));
    let result = before(deadline, call).await.and_then(|r| {
        if (r.reserve_success.len(), r.commit_success.len()) == expected {
            Ok(r)
        } else {
            Err(invalid_response())
        }
    });
    let response = match result {
        Ok(response) => response,
        Err(error) => return vec![Err(error); counts.len()],
    };
    on_hint(
        &namespace_id,
        &key,
        response.generation,
        response.available_slots_hint,
    );
    let mut reserved = response.reserve_success.into_iter();
    let mut committed = response.commit_success.into_iter();
    counts
        .into_iter()
        .map(|(reserve, commit)| {
            Ok(BatchResponse {
                reserve_success: reserved.by_ref().take(reserve).collect(),
                commit_success: committed.by_ref().take(commit).collect(),
                ..Default::default()
            })
        })
        .collect()
}

pub(super) fn invalid_response() -> Error {
    Error::internal("invalid concurrency batch response")
}

/// Removes the namespace from a serialized component ref, for a slot owner: the limiter has the
/// same one. The result is not a valid ref until [`restore_component_ref_namespace`].
pub fn strip_component_ref_namespace(data: &[u8]) -> Result<Vec<u8>> {
    set_component_ref_namespace(data, "")
}

pub fn restore_component_ref_namespace(data: &[u8], namespace_id: &str) -> Result<Vec<u8>> {
    set_component_ref_namespace(data, namespace_id)
}

fn set_component_ref_namespace(data: &[u8], namespace_id: &str) -> Result<Vec<u8>> {
    if data.is_empty() {
        return Err(Error::unknown("empty component ref"));
    }
    let mut component =
        ChasmComponentRef::decode(data).map_err(|e| Error::unknown(e.to_string()))?;
    component.namespace_id = namespace_id.to_owned();
    Ok(component.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use temporal_proto::temporal::api::taskqueue::v1::ConcurrencyLimit;
    use temporal_proto::temporal::server::api::persistence::v1::VersionedTransition;
    use temporal_proto::temporal::server::api::taskqueue::v1::slot_owner::Owner;

    use super::*;
    use crate::error::ErrorKind;
    use crate::lock;

    type Respond = Box<dyn Fn(&BatchRequest) -> Result<BatchResponse> + Send + Sync>;

    struct FakeClient {
        requests: Mutex<Vec<(BatchRequest, Option<Instant>)>>,
        /// The names of the callers of `requests`.
        callers: Mutex<Vec<String>>,
        respond: Respond,
    }

    #[async_trait]
    impl ConcurrencyClient for FakeClient {
        async fn batch(
            &self,
            request: BatchRequest,
            deadline: Option<Instant>,
        ) -> Result<BatchResponse> {
            let response = (self.respond)(&request);
            lock(&self.requests).push((request, deadline));
            lock(&self.callers).push(headers::current_caller().name);
            response
        }

        async fn wait(&self, _: WaitRequest) -> Result<WaitResponse> {
            std::future::pending().await
        }
    }

    fn fake(
        respond: impl Fn(&BatchRequest) -> Result<BatchResponse> + Send + Sync + 'static,
    ) -> Arc<FakeClient> {
        Arc::new(FakeClient {
            requests: Mutex::default(),
            callers: Mutex::default(),
            respond: Box::new(respond),
        })
    }

    fn succeed(request: &BatchRequest) -> Result<BatchResponse> {
        Ok(BatchResponse {
            generation: 42,
            available_slots_hint: 7,
            reserve_success: request
                .reserve_slots
                .iter()
                .map(|s| s == "reserve-1")
                .collect(),
            commit_success: request
                .commit_slots
                .iter()
                .map(|s| s == "commit-1")
                .collect(),
        })
    }

    fn options(max_items: i64) -> BatcherOptions {
        use temporal_common::go::Duration;
        BatcherOptions {
            max_items,
            min_delay: Duration::SECOND,
            max_delay: Duration::SECOND,
            idle_time: Duration::MINUTE,
            clear_interval: Duration::ZERO,
        }
    }

    fn strings<const N: usize>(values: [&str; N]) -> Vec<String> {
        values.map(str::to_owned).to_vec()
    }

    fn item(request: BatchRequest) -> Item {
        Item {
            request,
            deadline: None,
            headers: Arc::default(),
        }
    }

    async fn apply(client: &FakeClient, items: Vec<Item>) -> Vec<Result<BatchResponse>> {
        let ignore: HintHandler = Box::new(|_, _, _, _| {});
        apply_batch(client, &ignore, "ns".into(), "key".into(), items).await
    }

    #[tokio::test(start_paused = true)]
    async fn merges_requests_and_splits_results() {
        let fake = fake(succeed);
        let hints: Arc<Mutex<Vec<String>>> = Arc::default();
        let seen = hints.clone();
        let client = BatchingClient::new(
            fake.clone(),
            options(2),
            Box::new(move |ns, key, generation, slots| {
                lock(&seen).push(format!("{ns}/{key}/{generation}/{slots}"));
            }),
        );
        let base = BatchRequest {
            namespace_id: "ns".into(),
            key: "key".into(),
            ..Default::default()
        };
        let first = BatchRequest {
            reserve_slots: strings(["reserve-1"]),
            cancel_reservation_slots: strings(["cancel-1"]),
            config_update: Some(ConcurrencyLimit {
                concurrent_tasks: 10,
            }),
            config_update_version: 1,
            ..base.clone()
        };
        let second = BatchRequest {
            reserve_slots: strings(["reserve-2"]),
            commit_slots: strings(["commit-1"]),
            release_slots: strings(["release-1"]),
            config_update: Some(ConcurrencyLimit {
                concurrent_tasks: 20,
            }),
            config_update_version: 2,
            ..base
        };
        let (a, b) = tokio::join!(client.batch(first, None), client.batch(second, None));

        let requests = std::mem::take(&mut *lock(&fake.requests));
        let [(request, None)] = requests.as_slice() else {
            panic!("{requests:?}");
        };
        assert_eq!((&*request.namespace_id, &*request.key), ("ns", "key"));
        assert_eq!(request.reserve_slots, ["reserve-1", "reserve-2"]);
        assert_eq!(request.cancel_reservation_slots, ["cancel-1"]);
        assert_eq!(request.commit_slots, ["commit-1"]);
        assert_eq!(request.release_slots, ["release-1"]);
        assert_eq!(request.config_update_version, 2);
        assert_eq!(request.config_update.unwrap().concurrent_tasks, 20);
        assert_eq!(*lock(&hints), ["ns/key/42/7"]);
        // The state of the limiter is not returned to callers.
        let response = |reserve: &[bool], commit: &[bool]| BatchResponse {
            reserve_success: reserve.to_vec(),
            commit_success: commit.to_vec(),
            ..Default::default()
        };
        assert_eq!(a, Ok(response(&[true], &[])));
        assert_eq!(b, Ok(response(&[false], &[true])));
    }

    #[tokio::test]
    async fn rejects_responses_with_wrong_lengths() {
        for (reserve, commit) in [(1, 1), (3, 1), (2, 0), (2, 2)] {
            let client = fake(move |_| {
                Ok(BatchResponse {
                    reserve_success: vec![true; reserve],
                    commit_success: vec![true; commit],
                    ..Default::default()
                })
            });
            let items = vec![
                item(BatchRequest {
                    reserve_slots: strings(["first"]),
                    commit_slots: strings(["first"]),
                    ..Default::default()
                }),
                item(BatchRequest {
                    reserve_slots: strings(["second"]),
                    ..Default::default()
                }),
            ];
            let results = apply(&client, items).await;
            assert_eq!(results.len(), 2);
            for result in results {
                assert_eq!(result.unwrap_err().kind(), &ErrorKind::Internal);
            }
        }
    }

    #[tokio::test]
    async fn every_caller_gets_the_error() {
        let error = Error::unavailable("batch failed");
        let returned = error.clone();
        let client = fake(move |_| Err(returned.clone()));
        let items = vec![item(BatchRequest::default()), item(BatchRequest::default())];
        assert_eq!(
            apply(&client, items).await,
            [Err(error.clone()), Err(error)]
        );
    }

    #[tokio::test]
    async fn acts_for_the_caller_with_the_latest_deadline() {
        let now = Instant::now();
        let early = Some(now + Duration::from_secs(60));
        let late = Some(now + Duration::from_secs(3600));
        for (deadlines, expected) in [
            ([early, late], (late, "second")),
            ([late, early], (late, "first")),
            ([early, None], (None, "second")),
            ([None, late], (None, "first")),
        ] {
            let client = fake(succeed);
            let names = deadlines.iter().zip(["first", "second"]);
            let items = names.map(|(deadline, name)| {
                let mut headers = MetadataMap::new();
                headers::set(&mut headers, headers::CALLER_NAME, name);
                Item {
                    request: BatchRequest::default(),
                    deadline: *deadline,
                    headers: headers.into(),
                }
            });
            let results = apply(&client, items.collect()).await;
            assert!(results.iter().all(Result::is_ok));
            assert_eq!(lock(&client.requests)[0].1, expected.0);
            assert_eq!(*lock(&client.callers), [expected.1]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_combine_different_limiters() {
        let fake = fake(succeed);
        let client = BatchingClient::new(fake.clone(), options(2), Box::new(|_, _, _, _| {}));
        let request = |ns: &str, key: &str| BatchRequest {
            namespace_id: ns.into(),
            key: key.into(),
            ..Default::default()
        };
        let results = tokio::join!(
            client.batch(request("ns", "first"), None),
            client.batch(request("ns", "second"), None),
            client.batch(request("other", "first"), None),
        );
        assert!(results.0.is_ok() && results.1.is_ok() && results.2.is_ok());
        let requests = lock(&fake.requests);
        let mut keys: Vec<_> = requests
            .iter()
            .map(|(r, _)| (&*r.namespace_id, &*r.key))
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [("ns", "first"), ("ns", "second"), ("other", "first")]
        );
    }

    #[tokio::test]
    async fn keeps_owners_in_line_with_slots() {
        let owner = |id: &str| SlotOwner {
            owner: Some(Owner::ComponentRef(id.to_owned().into())),
        };
        let client = fake(succeed);
        let items = vec![
            item(BatchRequest {
                reserve_slots: strings(["a"]),
                // The second owner has no slot.
                reserve_slot_owners: vec![owner("a"), owner("c")],
                ..Default::default()
            }),
            item(BatchRequest {
                reserve_slots: strings(["b"]),
                ..Default::default()
            }),
            item(BatchRequest {
                reserve_slots: strings(["c", "d"]),
                reserve_slot_owners: vec![owner("c")],
                ..Default::default()
            }),
        ];
        assert!(apply(&client, items).await.iter().all(Result::is_ok));
        let requests = lock(&client.requests);
        assert_eq!(requests[0].0.reserve_slots, ["a", "b", "c", "d"]);
        let none = SlotOwner::default();
        assert_eq!(
            requests[0].0.reserve_slot_owners,
            [owner("a"), none.clone(), owner("c"), none]
        );
    }

    #[test]
    fn strips_and_restores_the_namespace_of_component_refs() {
        assert!(strip_component_ref_namespace(b"").is_err());
        assert!(strip_component_ref_namespace(b"not a ref").is_err());
        let component = ChasmComponentRef {
            namespace_id: "ns".into(),
            business_id: "activity-id".into(),
            run_id: "activity-run".into(),
            archetype_id: 5,
            component_path: strings(["activities", "a"]),
            execution_versioned_transition: Some(VersionedTransition {
                namespace_failover_version: 1,
                transition_count: 3,
            }),
            ..Default::default()
        };
        let stripped = strip_component_ref_namespace(&component.encode_to_vec()).unwrap();
        let decoded = ChasmComponentRef::decode(&*stripped).unwrap();
        assert_eq!(decoded.namespace_id, "");
        let restored = restore_component_ref_namespace(&stripped, "ns").unwrap();
        assert_eq!(ChasmComponentRef::decode(&*restored), Ok(component));
    }
}
