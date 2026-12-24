use temporal_common::baggage::Baggage;
use temporal_common::headers::scope::with_caller;
use temporal_common::headers::{CALLER_NAME, CallerInfo};
use temporal_common::metrics::Capture;
use tokio::time::Instant;
use tonic::service::interceptor::InterceptorLayer;
use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};

use super::*;
use crate::testing::{Server, check};

fn members(addresses: &[String]) -> (watch::Sender<Vec<String>>, Target) {
    let (sender, addresses) = watch::channel(addresses.to_vec());
    let name = "frontend".to_owned();
    (sender, Target::Members { name, addresses })
}

fn connect(target: Target) -> Connection {
    Connection::new(target, Options::default()).unwrap()
}

/// Waits until requests reach `server`, for at most ten seconds.
async fn reaches(connection: &Connection, server: &Server) {
    let before = server.count();
    for _ in 0..200 {
        let _ = check(connection).await;
        if server.count() > before {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no request arrived");
}

#[tokio::test]
async fn sends_the_headers_of_the_caller() {
    let server = Server::start(None).await;
    let capture = Arc::new(Capture::default());
    let options = Options {
        metrics: capture.handler(),
        ..Options::default()
    };
    let target = Target::Host(format!("dns:///localhost:{}", server.address.port()));
    let connection = Connection::new(target, options).unwrap();
    let caller = CallerInfo::new("ns", "api", "Start");
    with_caller(caller, check(&connection)).await.unwrap();
    check(&connection).await.unwrap();
    let seen = server.seen.lock().unwrap();
    assert_eq!(seen[0].0.get(CALLER_NAME).unwrap(), "ns");
    assert!(seen[1].0.get(CALLER_NAME).is_none());
    assert!(seen[0].1.certificates.is_none());
    assert_eq!(seen[0].1.address, seen[1].1.address);
    assert_eq!(capture.named("service_dial_success").len(), 1);
    assert!(!capture.named("service_dial_latency").is_empty());
}

#[tokio::test]
async fn spreads_requests_and_follows_members() {
    let (a, b) = (Server::start(None).await, Server::start(None).await);
    let (sender, target) = members(&[]);
    let connection = connect(target);
    // Without any member so far, requests wait.
    let waiting = {
        let connection = connection.clone();
        tokio::spawn(async move { check(&connection).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());
    sender.send_replace(vec![a.address.to_string(), b.address.to_string()]);
    waiting.await.unwrap().unwrap();
    reaches(&connection, &a).await;
    reaches(&connection, &b).await;
    let before = (a.count(), b.count());
    for _ in 0..10 {
        check(&connection).await.unwrap();
    }
    assert_eq!((a.count(), b.count()), (before.0 + 5, before.1 + 5));

    sender.send_replace(vec![b.address.to_string()]);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let before = a.count();
    // No members at all is taken for a hiccup.
    sender.send_replace(Vec::new());
    for _ in 0..10 {
        check(&connection).await.unwrap();
    }
    assert_eq!(a.count(), before);
}

#[tokio::test]
async fn avoids_hosts_that_are_gone() {
    let (gone, alive) = (Server::start(None).await, Server::start(None).await);
    let address = gone.address;
    gone.stop().await;
    let (_sender, target) = members(&[address.to_string(), alive.address.to_string()]);
    let connection = connect(target);
    // The first request may wait for the address that fails.
    let _ = check(&connection).await;
    reaches(&connection, &alive).await;
    for _ in 0..10 {
        check(&connection).await.unwrap();
    }
}

#[tokio::test]
async fn fails_fast_and_recovers() {
    let server = Server::start(None).await;
    let address = server.address;
    server.stop().await;
    let connection = connect(Target::Host(address.to_string()));
    for _ in 0..3 {
        let error = check(&connection).await.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert!(error.message().contains("Error while dialing"), "{error}");
    }
    let server = Server::start_at(address, None).await;
    reaches(&connection, &server).await;
}

#[tokio::test]
async fn retries_at_once_when_asked() {
    let server = Server::start(None).await;
    let address = server.address;
    server.stop().await;
    let connection = connect(Target::Host(address.to_string()));
    // Until the delay is at least two seconds.
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        check(&connection).await.unwrap_err();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let server = Server::start_at(address, None).await;
    let mut attempts = 0;
    while server.count() == 0 {
        connection.reset_connect_backoff();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = check(&connection).await;
        attempts += 1;
        assert!(attempts < 30);
    }
}

#[tokio::test]
async fn closes() {
    let server = Server::start(None).await;
    let connection = connect(Target::Host(server.address.to_string()));
    check(&connection).await.unwrap();
    assert!(!connection.is_closed());
    connection.close();
    assert!(connection.is_closed());
    let error = check(&connection).await.unwrap_err();
    assert_eq!(error.code(), Code::Cancelled);
}

#[tokio::test]
async fn pools_open_several_connections() {
    let server = Server::start(None).await;
    let options = Options {
        connections: 3,
        ..Options::default()
    };
    let connection = Connection::new(Target::Host(server.address.to_string()), options).unwrap();
    for _ in 0..6 {
        check(&connection).await.unwrap();
    }
    let seen = server.seen.lock().unwrap();
    let peers: std::collections::HashSet<_> = seen.iter().map(|(_, p)| p.address).collect();
    assert_eq!(peers.len(), 3);
}

#[tokio::test]
async fn deadlines() {
    // Accepts connections, but never answers.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let connection = connect(Target::Host(address));
    let mut client = HealthClient::new(connection);
    let mut request = tonic::Request::new(tonic_health::pb::HealthCheckRequest::default());
    request.set_timeout(Duration::from_millis(100));
    let error = client.check(request).await.unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
}

#[test]
fn ports() {
    assert_eq!(with_port("host"), "host:443");
    assert_eq!(with_port("host:1"), "host:1");
    assert_eq!(with_port("[::1]"), "[::1]:443");
    assert_eq!(with_port("[::1]:1"), "[::1]:1");
}

#[test]
fn tokens_need_tls() {
    let options = Options {
        token: Some(Token {
            provider: None,
            header: http::header::AUTHORIZATION,
            required: true,
        }),
        ..Options::default()
    };
    let error = Connection::new(Target::Host("host:1".into()), options).err();
    assert!(error.unwrap().contains("transport level security"));
}

#[tokio::test]
async fn receives_baggage() {
    let handler = InterceptorLayer::new(|request: tonic::Request<()>| {
        baggage::add_counter("calls", 1);
        baggage::set_metadata(baggage::WORKFLOW_TYPE, "type");
        Ok::<_, Status>(request)
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (_, health) = tonic_health::server::health_reporter();
    let server = tonic::transport::Server::builder()
        .layer(trailers::BaggageLayer)
        .layer(handler)
        .add_service(health)
        .serve_with_incoming(crate::server::incoming(listener, None));
    let server = tokio::spawn(async move { server.await.unwrap() });
    let (_sender, target) = members(&[address]);
    let connection = connect(target);
    let received = Arc::new(Baggage::default());
    baggage::scope(received.clone(), async {
        check(&connection).await.unwrap();
        // Errors have it too.
        let request = HealthCheckRequest {
            service: "unknown".into(),
        };
        let mut client = HealthClient::new(connection.clone());
        let status = client.check(request).await.unwrap_err();
        assert_eq!(status.code(), Code::NotFound);
    })
    .await;
    assert_eq!(received.counter("calls"), Some(2));
    assert_eq!(received.metadata(baggage::WORKFLOW_TYPE).unwrap(), "type");
    server.abort();
}

#[tokio::test]
async fn closed_dispatch_is_unavailable_but_rpc_cancellation_is_preserved() {
    use hyper::client::conn::http2;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    let (io, _peer) = tokio::io::duplex(4096);
    let (mut sender, connection) =
        http2::handshake::<_, _, Body>(TokioExecutor::new(), TokioIo::new(io))
            .await
            .unwrap();
    drop(connection);
    let error = sender
        .send_request(Request::new(Body::empty()))
        .await
        .unwrap_err();
    assert!(error.is_canceled() || error.is_closed());
    assert_eq!(to_status(Box::new(error)).code(), Code::Unavailable);
    let cancelled = Status::cancelled("operation was canceled");
    assert_eq!(to_status(Box::new(cancelled)).code(), Code::Cancelled);
}
