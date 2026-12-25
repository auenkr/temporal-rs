use super::*;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
    service::TowerToHyperService,
};
use temporal_rpc::tls::ServerSide;
use tokio::{sync::Semaphore, task::JoinSet};

pub(super) async fn serve(
    listener: TcpListener,
    router: Router,
    tls: ServerSide,
    stop: CancellationToken,
) {
    let handshakes = Arc::new(Semaphore::new(256));
    let mut tasks = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            _ = stop.cancelled() => break,
            _ = tasks.join_next(), if !tasks.is_empty() => continue,
            result = listener.accept() => result,
        };
        let Ok((socket, _)) = accepted else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok(permit) = handshakes.clone().try_acquire_owned() else {
            continue;
        };
        let tls = tls.clone();
        let mut router = router.clone();
        let stop = stop.clone();
        tasks.spawn(async move {
            let stream = tokio::select! {
                _ = stop.cancelled() => return,
                result = tokio::time::timeout(Duration::from_secs(10),tls.accept(socket)) => {
                    let Ok(Ok(stream)) = result else {return};
                    stream
                }
            };
            drop(permit);
            let session = stream.get_ref().1;
            if let Some(cert) = session.peer_certificates().and_then(|chain| chain.first()) {
                router = router.layer(axum::Extension(ClientCertificate(Arc::from(cert.as_ref()))));
            }
            let builder = Builder::new(TokioExecutor::new());
            let builder = if session.alpn_protocol() == Some(b"h2") {
                builder.http2_only()
            } else {
                builder.http1_only()
            };
            let connection =
                builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(router));
            tokio::pin!(connection);
            tokio::select! {
                _ = stop.cancelled() => {
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                }
                _ = &mut connection => {}
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}
