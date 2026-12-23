use std::{sync::Arc, time::Duration};

use serde_json::{Value, json};
use temporal_tchannel::{Channel, ChannelOptions, Error, ErrorCode, JsonError, TlsOptions};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_rustls::rustls::{
    self, ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer,
};

mod limit;

const LIMIT: Duration = Duration::from_secs(10);

async fn listen(options: ChannelOptions) -> Channel {
    let channel = Channel::new("test", options);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    channel.serve(listener).unwrap();
    channel.register_json("svc", "echo", |body: Value| async move { Ok(body) });
    channel.register_json("svc", "fail", |_: Value| async move {
        Err::<Value, _>("no luck".to_owned())
    });
    channel.register_json("svc", "slow", |_: Value| async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        Ok(json!("done"))
    });
    channel.register_json("svc", "panic", |fail: bool| async move {
        assert!(!fail, "handler panics on purpose");
        Ok(json!(null))
    });
    channel
}

async fn call(from: &Channel, to: &Channel, method: &str, body: Value) -> Result<Value, JsonError> {
    from.call_json(to.host_port(), "svc", method, &body, LIMIT)
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn calls_in_both_directions_share_a_connection() {
    let _limit = limit::seconds(60);
    let (a, b) = (
        listen(Default::default()).await,
        listen(Default::default()).await,
    );
    let body = json!({"k": [1, 2, 3]});
    assert_eq!(call(&a, &b, "echo", body.clone()).await.unwrap(), body);
    // Without a listener on `a`'s side of the connection this only works by reusing it.
    assert_eq!(call(&b, &a, "echo", body.clone()).await.unwrap(), body);
    a.ping(b.host_port(), LIMIT).await.unwrap();

    let calls = (0..100).map(|i| {
        let (a, b) = (a.clone(), b.clone());
        tokio::spawn(async move { call(&a, &b, "echo", json!(i)).await.unwrap() == json!(i) })
    });
    for call in calls.collect::<Vec<_>>() {
        assert!(call.await.unwrap());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reaches_a_caller_that_no_longer_accepts_through_its_connection() {
    let _limit = limit::seconds(60);
    let b = listen(Default::default()).await;
    // A raw client that advertises an address nobody listens on.
    let mut socket = TcpStream::connect(b.host_port()).await.unwrap();
    let mut params = Vec::new();
    for text in ["host_port", "127.0.0.1:1", "process_name", "raw"] {
        params.extend((text.len() as u16).to_be_bytes());
        params.extend(text.as_bytes());
    }
    let mut init = ((16 + 4 + params.len()) as u16).to_be_bytes().to_vec();
    init.extend([1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 2]);
    init.extend(params);
    socket.write_all(&init).await.unwrap();
    let mut header = [0; 16];
    socket.read_exact(&mut header).await.unwrap();
    assert_eq!((header[2], header[7]), (2, 1));
    let rest = usize::from(u16::from_be_bytes([header[0], header[1]])) - 16;
    socket.read_exact(&mut vec![0; rest]).await.unwrap();

    // Having the init response is enough: the connection must be usable from here on.
    let answer = tokio::spawn(async move {
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!((header[2], header[7]), (0xd0, 1));
        header[2] = 0xd1;
        socket.write_all(&header).await.unwrap();
        socket
    });
    // Waiting for this first reports a failed ping instead of waiting for a frame that never comes.
    b.ping("127.0.0.1:1", LIMIT).await.unwrap();
    answer.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn large_messages_are_fragmented() {
    let _limit = limit::seconds(60);
    let (a, b) = (
        listen(Default::default()).await,
        listen(Default::default()).await,
    );
    let body = json!("x".repeat(3_000_000));
    assert_eq!(call(&a, &b, "echo", body.clone()).await.unwrap(), body);

    let options = ChannelOptions {
        max_message_size: 1000,
        ..Default::default()
    };
    let small = listen(options).await;
    let err = call(&a, &small, "echo", body).await.unwrap_err();
    assert!(
        matches!(&err, JsonError::Call(Error::System(err)) if err.code == ErrorCode::Protocol),
        "{err}"
    );
    // The connection was given up, and the next call opens another.
    assert_eq!(call(&a, &small, "echo", json!(1)).await.unwrap(), json!(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_reach_the_caller() {
    let _limit = limit::seconds(60);
    let (a, b) = (
        listen(Default::default()).await,
        listen(Default::default()).await,
    );
    let err = call(&a, &b, "fail", json!(null)).await.unwrap_err();
    assert!(matches!(err, JsonError::Application(message) if message == "no luck"));

    let bad_request = |err: JsonError| matches!(err, JsonError::Call(Error::System(err)) if err.code == ErrorCode::BadRequest);
    assert!(bad_request(
        call(&a, &b, "nope", json!(null)).await.unwrap_err()
    ));
    assert!(bad_request(
        call(&a, &b, "panic", json!("text")).await.unwrap_err()
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn timeouts_and_panics_leave_the_connection_usable() {
    let _limit = limit::seconds(60);
    let (a, b) = (
        listen(Default::default()).await,
        listen(Default::default()).await,
    );
    let limit = Duration::from_millis(100);
    for (method, body) in [("slow", json!(null)), ("panic", json!(true))] {
        let result: Result<Value, _> = a
            .call_json(b.host_port(), "svc", method, &body, limit)
            .await;
        assert!(matches!(result, Err(JsonError::Call(Error::Timeout))));
    }
    assert_eq!(call(&a, &b, "echo", json!(1)).await.unwrap(), json!(1));

    // A peer that accepts and then says nothing.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = silent.local_addr().unwrap().to_string();
    assert!(matches!(a.ping(&address, limit).await, Err(Error::Timeout)));
}

#[tokio::test(flavor = "multi_thread")]
async fn close_finishes_calls_in_progress() {
    let _limit = limit::seconds(60);
    let (a, b) = (
        listen(Default::default()).await,
        listen(Default::default()).await,
    );
    let pending = tokio::spawn({
        let (a, b) = (a.clone(), b.clone());
        async move { call(&a, &b, "slow", json!(null)).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    b.close();
    assert_eq!(pending.await.unwrap().unwrap(), json!("done"));
    assert!(!b.is_listening());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(call(&a, &b, "echo", json!(1)).await.is_err());
    assert!(matches!(
        call(&b, &a, "echo", json!(1)).await,
        Err(JsonError::Call(Error::ChannelClosed))
    ));
}

fn tls_options() -> TlsOptions {
    let cert = rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).unwrap();
    let key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key.into())
        .unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsOptions {
        server: Arc::new(server),
        client: Arc::new(client),
        server_name: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tls() {
    let _limit = limit::seconds(60);
    let options = ChannelOptions {
        tls: Some(tls_options()),
        ..Default::default()
    };
    let (a, b) = (listen(options.clone()).await, listen(options).await);
    let body = json!("x".repeat(200_000));
    assert_eq!(call(&a, &b, "echo", body.clone()).await.unwrap(), body);

    // Neither plain text nor a certificate from elsewhere gets through.
    let limit = Duration::from_secs(1);
    let plain = listen(Default::default()).await;
    assert!(plain.ping(b.host_port(), limit).await.is_err());
    let options = ChannelOptions {
        tls: Some(tls_options()),
        ..Default::default()
    };
    let stranger = listen(options).await;
    assert!(stranger.ping(b.host_port(), limit).await.is_err());
}
