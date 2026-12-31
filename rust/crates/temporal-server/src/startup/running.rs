use std::ops::ControlFlow;
use std::sync::{Mutex, PoisonError};

use temporal_common::metrics::defs;
use temporal_dynamicconfig::keys;
use temporal_membership::ServiceName;
use temporal_rpc::server::listen;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::serve::GrpcServer;
use super::{Listener, Process, Service, Services, Shared, fatal};

/// One service of the process.
pub(super) struct Running {
    shared: Shared,
    service: Box<dyn Service>,
    state: Mutex<State>,
    stopping: CancellationToken,
}

enum State {
    /// The port is open, so that a port in use is noticed early.
    Listening(TcpListener),
    Serving(GrpcServer),
    Stopped,
}

impl Running {
    pub(super) async fn build(
        name: ServiceName,
        process: &Process,
        services: &dyn Services,
    ) -> Result<Self, String> {
        let shared = Shared::new(name, process).await?;
        let service = services.build(&shared).await?;
        let listener = listen(shared.rpc_settings()).await?;
        Ok(Self {
            shared,
            service,
            state: Mutex::new(State::Listening(listener)),
            stopping: CancellationToken::new(),
        })
    }

    pub(super) fn name(&self) -> ServiceName {
        self.shared.name
    }

    fn span(&self) -> tracing::Span {
        tracing::error_span!("service", service = self.name().as_str())
    }

    fn replace(&self, state: State) -> State {
        let mut current = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::replace(&mut *current, state)
    }

    pub(super) async fn start(
        &self,
        stop: impl Future<Output = ()>,
    ) -> Result<ControlFlow<()>, String> {
        async {
            let name = self.name();
            tracing::info!("{name} starting");
            defs::RESTART_COUNT.with(&self.shared.metrics).record(1);
            // Registry reads can block. Once service-specific hooks begin,
            // let them finish before trying to drain their background work.
            tokio::select! {
                biased;
                _ = stop => {
                    tracing::info!("Stopping during shared service startup");
                    return Ok(ControlFlow::Break(()));
                }
                result = self.shared.start() => result?,
            }
            self.service.start().await?;
            self.serve()?;
            self.join();
            tracing::info!("{name} started");
            Ok(ControlFlow::Continue(()))
        }
        .instrument(self.span())
        .await
    }

    fn serve(&self) -> Result<(), String> {
        let tls = &self.shared.tls;
        let internode = self.service.listener() == Listener::Internode;
        let tls = if internode {
            tls.internode_server()
        } else {
            tls.frontend_server()
        };
        let tls = tls.map_err(|e| format!("creating grpc server options failed: {e}"))?;
        let keep_alive = internode
            && keys::ENABLE_INTERNODE_SERVER_KEEP_ALIVE
                .get(&self.shared.dynamic_config)
                .get();
        let settings = &self.shared.rpc_settings().keep_alive_server_config;
        let settings = keep_alive.then(|| settings.resolve());
        let State::Listening(listener) = self.replace(State::Stopped) else {
            return Err("the service was started before".into());
        };
        self.replace(State::Serving(GrpcServer::start(
            self.name().as_str(),
            listener,
            tls,
            settings.as_ref(),
            self.service.routes(),
        )));
        Ok(())
    }

    /// Joins the membership in the background, because it can take long.
    fn join(&self) {
        let monitor = self.shared.monitor.clone();
        let stopping = self.stopping.clone();
        let delay = self.service.join_delay();
        let join = async move {
            tokio::select! {
                () = stopping.cancelled() => return,
                () = tokio::time::sleep(delay) => {}
            }
            // Returns without an error if the service stops meanwhile.
            if let Err(error) = monitor.start().await {
                fatal("failed to start ringpop", &error);
            }
        };
        tokio::spawn(join.instrument(self.span()));
    }

    // Service drain and stop hooks require a successful start.
    pub(super) async fn close_unstarted(&self) {
        drop(self.replace(State::Stopped));
        self.shared.stop().await;
        tracing::info!(service = self.name().as_str(), "Closed unstarted service");
    }

    pub(super) async fn stop(&self) {
        let serving = matches!(
            *self.state.lock().unwrap_or_else(PoisonError::into_inner),
            State::Serving(_)
        );
        if !serving {
            return self.close_unstarted().await;
        }
        async {
            let name = self.name();
            tracing::info!("{name} stopping");
            self.stopping.cancel();
            self.service.drain().await;
            if let State::Serving(server) = self.replace(State::Stopped) {
                server.stop(self.service.grace()).await;
            }
            self.service.stop().await;
            self.shared.stop().await;
            tracing::info!("{name} stopped");
        }
        .instrument(self.span())
        .await;
    }
}
