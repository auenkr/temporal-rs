//! The headers of the request that a task works on.
//!
//! Go keeps them in the context as incoming metadata. Here they belong to the Tokio task: a server
//! handles each request inside [`scope`], and code below it reads them with [`current`] and
//! [`current_caller`]. Clients add them to outgoing requests with [`propagate_current`].
//!
//! All headers of the request are kept, not only the caller, because Go forwards the client
//! version and the principal the same way. Only the headers that [`propagate`] knows are sent on.
//!
//! # New tasks
//!
//! `tokio::spawn` starts without the headers. Use
//!
//! - [`spawn`] for work that is part of the request, such as calls made in parallel, where Go
//!   hands the context to a goroutine;
//! - [`background`] inside `tokio::spawn` for work of the service itself, such as queue
//!   processors, timers and caches that refresh. It must not count towards the limits of the
//!   request that happened to start it.
//!
//! `tokio::task::spawn_blocking` and threads do not have the headers either. Read what is needed
//! before starting them.

use std::{sync::Arc, time::Duration};

use temporal_proto::temporal::api::common::v1::Principal;
use tokio::{task::JoinHandle, time::Instant};
use tonic::metadata::MetadataMap;

use super::{CallerInfo, propagate, set_principal};

tokio::task_local! {
    static CURRENT: Arc<MetadataMap>;
    static DEADLINE: Option<Instant>;
}

/// The headers of the current request. Empty outside of any scope.
pub fn current() -> Arc<MetadataMap> {
    CURRENT.try_with(Arc::clone).unwrap_or_default()
}

/// Who made the current request. All fields are empty outside of any scope, as with Go's
/// `GetCallerInfo`.
pub fn current_caller() -> CallerInfo {
    CURRENT
        .try_with(|headers| CallerInfo::from_metadata(headers))
        .unwrap_or_default()
}

/// When the client of the current request stops waiting (`ctx.Deadline`).
pub fn deadline() -> Option<Instant> {
    DEADLINE.try_with(|deadline| *deadline).ok().flatten()
}

/// The time that the client gives a request, from the header `grpc-timeout`.
fn grpc_timeout(headers: &MetadataMap) -> Option<Duration> {
    let value = headers.get("grpc-timeout")?.to_str().ok()?;
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(count * 3600),
        "M" => Duration::from_secs(count * 60),
        "S" => Duration::from_secs(count),
        "m" => Duration::from_millis(count),
        "u" => Duration::from_micros(count),
        "n" => Duration::from_nanos(count),
        _ => return None,
    })
}

/// Runs the future that `start` returns with this deadline, or none, for what [`deadline`] returns.
/// It does not stop the future.
pub fn with_deadline<F: Future>(
    deadline: Option<Instant>,
    start: impl FnOnce() -> F,
) -> impl Future<Output = F::Output> {
    // `scope` looks for a deadline when it is called.
    let future = DEADLINE.sync_scope(deadline, start);
    DEADLINE.scope(deadline, future)
}

/// Runs `future` for a request with these headers. They replace those of an outer scope, which keeps
/// its deadline. Without one, the deadline is that of the headers, counted from now.
pub fn scope<F: Future>(
    headers: impl Into<Arc<MetadataMap>>,
    future: F,
) -> impl Future<Output = F::Output> {
    let headers = headers.into();
    let deadline =
        deadline().or_else(|| Instant::now().checked_add(grpc_timeout(&headers)?));
    DEADLINE.scope(deadline, CURRENT.scope(headers, future))
}

/// Like [`scope`], for code that does not wait.
pub fn sync_scope<T>(headers: impl Into<Arc<MetadataMap>>, f: impl FnOnce() -> T) -> T {
    CURRENT.sync_scope(headers.into(), f)
}

/// Runs `future` with the headers that are current when it first runs, and this caller
/// (`SetCallerInfo`). Empty fields keep the value of the outer scope.
pub async fn with_caller<F: Future>(caller: CallerInfo, future: F) -> F::Output {
    let mut headers = MetadataMap::clone(&current());
    caller.apply(&mut headers);
    scope(headers, future).await
}

/// Runs `future` with the current headers and this principal, or none (`SetPrincipal`).
pub async fn with_principal<F: Future>(principal: Option<Principal>, future: F) -> F::Output {
    let mut headers = MetadataMap::clone(&current());
    set_principal(&mut headers, principal.as_ref());
    scope(headers, future).await
}

/// Runs `future` as `caller` and without any other header or the deadline of the current request.
pub async fn background<F: Future>(caller: CallerInfo, future: F) -> F::Output {
    let mut headers = MetadataMap::new();
    caller.apply(&mut headers);
    with_deadline(None, || scope(headers, future)).await
}

/// `tokio::spawn` for work that belongs to the current request.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    tokio::spawn(with_deadline(deadline(), || scope(current(), future)))
}

/// Copies the current headers to a request to another service. Existing headers stay.
pub fn propagate_current(outgoing: &mut MetadataMap) {
    propagate(&current(), outgoing);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headers::{CALLER_NAME_SYSTEM, caller_type, get_principal, set};

    fn caller(name: &str) -> CallerInfo {
        CallerInfo::new(name, caller_type::API, "StartWorkflowExecution")
    }

    #[tokio::test]
    async fn empty_without_a_scope() {
        assert_eq!(current_caller(), CallerInfo::default());
        assert!(current().is_empty());
        let mut outgoing = MetadataMap::new();
        propagate_current(&mut outgoing);
        assert!(outgoing.is_empty());
        // Outside of a runtime too.
        let caller = std::thread::spawn(current_caller).join().unwrap();
        assert_eq!(caller, CallerInfo::default());
    }

    #[tokio::test]
    async fn scopes_nest() {
        with_caller(caller("ns"), async {
            assert_eq!(current_caller(), caller("ns"));
            let background_kind = CallerInfo::background("", caller_type::BACKGROUND_LOW);
            with_caller(background_kind, async {
                // It survives waiting.
                tokio::task::yield_now().await;
                let expected = CallerInfo {
                    kind: caller_type::BACKGROUND_LOW.into(),
                    ..caller("ns")
                };
                assert_eq!(current_caller(), expected);
            })
            .await;
            let system = CallerInfo::system(caller_type::PREEMPTABLE);
            background(system, async {
                assert_eq!(current_caller().name, CALLER_NAME_SYSTEM);
                assert_eq!(current_caller().origin, "");
            })
            .await;
            assert_eq!(current_caller(), caller("ns"));
        })
        .await;
        assert_eq!(current_caller(), CallerInfo::default());
    }

    #[tokio::test]
    async fn only_the_helper_carries_the_scope_to_new_tasks() {
        with_caller(caller("ns"), async {
            let plain = tokio::spawn(async { current_caller() });
            assert_eq!(plain.await.unwrap(), CallerInfo::default());
            let nested = spawn(async { spawn(async { current_caller() }).await.unwrap() });
            assert_eq!(nested.await.unwrap(), caller("ns"));
        })
        .await;
    }

    #[tokio::test]
    async fn sends_on_what_go_propagates() {
        let principal = Principal {
            r#type: "user".into(),
            name: "me".into(),
            ..Default::default()
        };
        let mut incoming = MetadataMap::new();
        set(&mut incoming, "authorization", "secret");
        set(&mut incoming, "client-name", "temporal-go");
        scope(
            incoming,
            with_principal(Some(principal.clone()), async {
                assert!(current().get("authorization").is_some());
                let mut outgoing = MetadataMap::new();
                propagate_current(&mut outgoing);
                assert!(outgoing.get("authorization").is_none());
                assert_eq!(outgoing.get("client-name").unwrap(), "temporal-go");
                assert_eq!(get_principal(&outgoing), Some(principal));
            }),
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_belongs_to_the_request() {
        let request = |timeout: &str| {
            let mut headers = MetadataMap::new();
            set(&mut headers, "grpc-timeout", timeout);
            headers
        };
        assert_eq!(deadline(), None);
        scope(request("3S"), async {
            let expected = Instant::now() + Duration::from_secs(3);
            assert_eq!(deadline(), Some(expected));
            tokio::time::sleep(Duration::from_secs(1)).await;
            // Later scopes of the request do not start the time again.
            with_caller(caller("ns"), async {
                assert_eq!(deadline(), Some(expected));
                assert_eq!(spawn(async { deadline() }).await.unwrap(), Some(expected));
            })
            .await;
            let system = CallerInfo::system(caller_type::PREEMPTABLE);
            background(system, async { assert_eq!(deadline(), None) }).await;
        })
        .await;
        scope(request("3x"), async { assert_eq!(deadline(), None) }).await;
        // What the server measured on receipt takes precedence.
        let received = Some(Instant::now());
        with_deadline(received, || {
            scope(request("3S"), async { assert_eq!(deadline(), received) })
        })
        .await;
    }
}
