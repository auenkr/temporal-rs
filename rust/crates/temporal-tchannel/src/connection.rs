//! One TCP connection carrying calls in both directions.

use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::{
    io::{AsyncWriteExt, BufReader, BufWriter, ReadHalf, WriteHalf},
    sync::{mpsc, oneshot},
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use crate::{
    ChecksumType, Error, ErrorCode, InboundCall, Response, SystemError,
    channel::Inner,
    fragment::{Args, Assembler, split},
    frame::{Frame, kind},
    handshake::Stream,
    message::{CallReq, CallRes, Reader, Tracing, read_error, write_error},
};

const WRITE_QUEUE: usize = 512;
/// How long a closing connection may take to flush what is queued.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a graceful close waits for calls in progress.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

type BoxStream = Box<dyn Stream>;

pub struct Connection {
    channel: Arc<Inner>,
    remote: String,
    state: Mutex<State>,
    writer: mpsc::Sender<Frame>,
    closed: CancellationToken,
}

struct State {
    phase: Phase,
    next_id: u32,
    outbound: HashMap<u32, Outbound>,
    inbound: HashMap<u32, Inbound>,
}

#[derive(PartialEq)]
enum Phase {
    Active,
    /// Finishing the calls in progress and accepting no others.
    Draining,
    Closed,
}

/// How a connection came about.
pub enum Origin<'a> {
    /// The peer connected and is waiting for this init response.
    Accepted { init_res: Frame },
    /// We connected to this host:port.
    Dialled { host_port: &'a str },
}

enum Outbound {
    Call {
        assembler: Assembler,
        application_error: bool,
        reply: oneshot::Sender<Result<Response, Error>>,
    },
    Ping(oneshot::Sender<Result<(), Error>>),
}

enum Inbound {
    /// Waiting for more fragments.
    Partial {
        request: CallReq,
        assembler: Box<Assembler>,
        deadline: Instant,
    },
    Running,
}

/// An outbound exchange. Dropping it forgets the message id.
pub struct Exchange<T> {
    connection: Arc<Connection>,
    id: u32,
    reply: oneshot::Receiver<Result<T, Error>>,
}

impl<T> Drop for Exchange<T> {
    fn drop(&mut self) {
        self.connection.finish(|state| {
            state.outbound.remove(&self.id);
        });
    }
}

impl<T> Exchange<T> {
    /// Sends the request and waits for the outcome.
    async fn run(self, frames: Vec<Frame>) -> Result<T, Error> {
        for frame in frames {
            if self.connection.send(frame).await.is_err() {
                // The connection closed. The reply has the reason, such as an error the peer sent before
                // it had the whole request.
                break;
            }
        }
        self.reply().await
    }

    async fn reply(mut self) -> Result<T, Error> {
        match (&mut self.reply).await {
            Ok(result) => result,
            Err(_) => Err(Error::ConnectionClosed),
        }
    }
}

impl Exchange<Response> {
    pub async fn call(self, request: &CallReq, args: [&[u8]; 3]) -> Result<Response, Error> {
        let kinds = (kind::CALL_REQ, kind::CALL_REQ_CONTINUE);
        let header = request.write()?;
        let frames = split(kinds, self.id, &header, ChecksumType::default(), args);
        self.run(frames).await
    }
}

impl Exchange<()> {
    pub async fn ping(self) -> Result<(), Error> {
        let frame = Frame::new(kind::PING_REQ, self.id, Vec::new());
        self.run(vec![frame]).await
    }
}

/// Marks an inbound call as finished, even if its handler panics.
struct RunningCall {
    connection: Arc<Connection>,
    id: u32,
}

impl Drop for RunningCall {
    fn drop(&mut self) {
        self.connection.finish(|state| {
            state.inbound.remove(&self.id);
        });
    }
}

impl Connection {
    /// Registers a connection with its channel and starts serving it.
    ///
    /// The order matters: once a peer has the init response it may expect calls over this connection, so the
    /// response is sent only after the connection can be found.
    pub fn start(
        channel: Arc<Inner>,
        stream: BoxStream,
        remote: String,
        origin: Origin<'_>,
    ) -> Arc<Self> {
        let (reader, writer) = tokio::io::split(stream);
        let (sender, queue) = mpsc::channel(WRITE_QUEUE);
        // The side that connected has already used message id 1.
        let (first_id, dialled) = match origin {
            Origin::Accepted { init_res } => {
                // Cannot fail: the queue is empty and its receiver is alive.
                let _ = sender.try_send(init_res);
                (1, None)
            }
            Origin::Dialled { host_port } => (2, Some(host_port)),
        };
        let connection = Arc::new(Self {
            channel,
            remote,
            state: Mutex::new(State {
                phase: Phase::Active,
                next_id: first_id,
                outbound: HashMap::new(),
                inbound: HashMap::new(),
            }),
            writer: sender,
            closed: CancellationToken::new(),
        });
        connection.channel.add(&connection, dialled);
        tokio::spawn(connection.clone().write_loop(writer, queue));
        tokio::spawn(connection.clone().read_loop(reader));
        connection
    }

    /// The host:port the peer advertised, or its socket address if it does not listen.
    pub fn remote(&self) -> &str {
        &self.remote
    }

    pub fn is_active(&self) -> bool {
        self.state().phase == Phase::Active
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn begin_call(self: &Arc<Self>) -> Option<Exchange<Response>> {
        self.begin(|reply| Outbound::Call {
            assembler: Assembler::new(self.channel.max_message_size()),
            application_error: false,
            reply,
        })
    }

    pub fn begin_ping(self: &Arc<Self>) -> Option<Exchange<()>> {
        self.begin(Outbound::Ping)
    }

    /// Reserves a message id, unless the connection is closing.
    fn begin<T>(
        self: &Arc<Self>,
        outbound: impl FnOnce(oneshot::Sender<Result<T, Error>>) -> Outbound,
    ) -> Option<Exchange<T>> {
        let (sender, reply) = oneshot::channel();
        let mut state = self.state();
        if state.phase != Phase::Active {
            return None;
        }
        while state.outbound.contains_key(&state.next_id) {
            state.next_id = state.next_id.wrapping_add(1);
        }
        let id = state.next_id;
        state.next_id = id.wrapping_add(1);
        state.outbound.insert(id, outbound(sender));
        Some(Exchange {
            connection: self.clone(),
            id,
            reply,
        })
    }

    async fn send(&self, frame: Frame) -> Result<(), Error> {
        tokio::select! {
            result = self.writer.send(frame) => result.map_err(|_| Error::ConnectionClosed),
            () = self.closed.cancelled() => Err(Error::ConnectionClosed),
        }
    }

    /// Queues a frame from the read loop, which must not wait for the write loop: two peers doing so would
    /// block each other.
    fn send_now(&self, frame: Frame) {
        if self.writer.try_send(frame).is_err() {
            tracing::warn!(remote = %self.remote, "dropping tchannel reply, write queue is full");
        }
    }

    fn send_error(&self, id: u32, err: &SystemError, tracing: Tracing) {
        self.send_now(Frame::new(kind::ERROR, id, write_error(err, tracing)));
    }

    /// Applies a change to the exchanges, then closes the connection if that was the last one it waited for.
    fn finish(&self, change: impl FnOnce(&mut State)) {
        let drained = {
            let mut state = self.state();
            change(&mut state);
            state.phase == Phase::Draining && state.outbound.is_empty() && state.inbound.is_empty()
        };
        if drained {
            self.close(Error::ConnectionClosed);
        }
    }

    /// Stops accepting calls and closes once those in progress are done.
    pub fn close_gracefully(self: &Arc<Self>) {
        self.finish(|state| {
            if state.phase == Phase::Active {
                state.phase = Phase::Draining;
            }
        });
        let connection = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = connection.closed.cancelled() => {}
                () = sleep(DRAIN_TIMEOUT) => connection.close(Error::ConnectionClosed),
            }
        });
    }

    /// Closes now, failing outbound calls with `err`. Frames already queued are still written.
    fn close(&self, err: Error) {
        let outbound = {
            let mut state = self.state();
            if state.phase == Phase::Closed {
                return;
            }
            state.phase = Phase::Closed;
            state.inbound.clear();
            std::mem::take(&mut state.outbound)
        };
        for exchange in outbound.into_values() {
            match exchange {
                Outbound::Call { reply, .. } => drop(reply.send(Err(err.clone()))),
                Outbound::Ping(reply) => drop(reply.send(Err(err.clone()))),
            }
        }
        self.closed.cancel();
        self.channel.forget(self);
    }

    async fn write_loop(
        self: Arc<Self>,
        writer: WriteHalf<BoxStream>,
        mut queue: mpsc::Receiver<Frame>,
    ) {
        let mut writer = BufWriter::new(writer);
        let expired = async {
            self.closed.cancelled().await;
            sleep(FLUSH_TIMEOUT).await;
        };
        let result = tokio::select! {
            result = write_frames(&mut writer, &mut queue, &self.closed) => result,
            () = expired => Ok(()),
        };
        if let Err(err) = result {
            tracing::debug!(remote = %self.remote, %err, "tchannel write failed");
            self.close(err.into());
        }
    }

    async fn read_loop(self: Arc<Self>, reader: ReadHalf<BoxStream>) {
        let mut reader = BufReader::new(reader);
        loop {
            let frame = tokio::select! {
                frame = Frame::read(&mut reader) => frame,
                () = self.closed.cancelled() => return,
            };
            let result = match frame {
                Ok(frame) => self.receive(frame),
                Err(err) if err.kind() == std::io::ErrorKind::InvalidData => {
                    Err(Error::Protocol(err.to_string()))
                }
                Err(err) => {
                    tracing::debug!(remote = %self.remote, %err, "tchannel connection ended");
                    return self.close(err.into());
                }
            };
            if let Err(err) = result {
                tracing::warn!(remote = %self.remote, %err, "closing tchannel connection");
                if let Error::Protocol(message) = &err {
                    let err = SystemError::new(ErrorCode::Protocol, message);
                    self.send_error(u32::MAX, &err, Tracing::default());
                }
                self.close(err);
                // Closing a socket with unread input resets it, which could discard the error just sent.
                let mut sink = tokio::io::sink();
                let discard = tokio::io::copy(&mut reader, &mut sink);
                let _ = timeout(FLUSH_TIMEOUT, discard).await;
                return;
            }
        }
    }

    /// Handles one frame. An error is fatal to the connection.
    fn receive(self: &Arc<Self>, frame: Frame) -> Result<(), Error> {
        match frame.kind {
            kind::CALL_REQ => self.receive_request(&frame),
            kind::CALL_REQ_CONTINUE => self.continue_request(&frame),
            kind::CALL_RES | kind::CALL_RES_CONTINUE => self.receive_response(&frame),
            kind::PING_REQ => {
                self.send_now(Frame::new(kind::PING_RES, frame.id, Vec::new()));
                Ok(())
            }
            kind::PING_RES => {
                let mut state = self.state();
                if let Entry::Occupied(entry) = state.outbound.entry(frame.id)
                    && matches!(entry.get(), Outbound::Ping(_))
                    && let Outbound::Ping(reply) = entry.remove()
                {
                    let _ = reply.send(Ok(()));
                }
                Ok(())
            }
            kind::ERROR => self.receive_error(&frame),
            other => {
                tracing::warn!(remote = %self.remote, kind = other, "unexpected tchannel frame");
                Ok(())
            }
        }
    }

    fn receive_error(&self, frame: &Frame) -> Result<(), Error> {
        let err = read_error(&frame.payload)?;
        if err.code == ErrorCode::Protocol {
            return Err(err.into());
        }
        // The exchange removes itself when its future ends.
        match self.state().outbound.remove(&frame.id) {
            Some(Outbound::Call { reply, .. }) => drop(reply.send(Err(err.into()))),
            Some(Outbound::Ping(reply)) => drop(reply.send(Err(err.into()))),
            None => tracing::debug!(remote = %self.remote, %err, "error for unknown tchannel call"),
        }
        Ok(())
    }

    fn receive_response(&self, frame: &Frame) -> Result<(), Error> {
        let mut state = self.state();
        let Entry::Occupied(mut entry) = state.outbound.entry(frame.id) else {
            // The caller gave up.
            return Ok(());
        };
        let Outbound::Call {
            assembler,
            application_error,
            ..
        } = entry.get_mut()
        else {
            return Err(Error::Protocol("call response to a ping".into()));
        };
        let mut r = Reader(&frame.payload);
        let flags = r.u8()?;
        if frame.kind == kind::CALL_RES {
            *application_error = CallRes::read(&mut r)?.code != 0;
        }
        let Some([_, arg2, arg3]) = assembler.add(flags, r)? else {
            return Ok(());
        };
        let response = Response {
            application_error: *application_error,
            arg2,
            arg3,
        };
        if let Outbound::Call { reply, .. } = entry.remove() {
            let _ = reply.send(Ok(response));
        }
        Ok(())
    }

    fn receive_request(self: &Arc<Self>, frame: &Frame) -> Result<(), Error> {
        let mut r = Reader(&frame.payload);
        let flags = r.u8()?;
        let request = CallReq::read(&mut r)?;
        let now = Instant::now();
        let deadline = now + Duration::from_millis(request.ttl_ms.into());

        let mut state = self.state();
        if state.phase != Phase::Active {
            drop(state);
            let err = SystemError::new(ErrorCode::Declined, "closed channel");
            self.send_error(frame.id, &err, request.tracing);
            return Ok(());
        }
        // Callers that gave up half way never send the rest.
        state.inbound.retain(
            |_, call| !matches!(call, Inbound::Partial { deadline, .. } if *deadline < now),
        );
        if state.inbound.contains_key(&frame.id) {
            return Err(Error::Protocol(format!(
                "message id {} is already in use",
                frame.id
            )));
        }
        let mut assembler = Box::new(Assembler::new(self.channel.max_message_size()));
        match assembler.add(flags, r)? {
            Some(args) => {
                state.inbound.insert(frame.id, Inbound::Running);
                drop(state);
                self.serve(frame.id, request, deadline, args, assembler.checksum_type());
            }
            None => {
                let call = Inbound::Partial {
                    request,
                    assembler,
                    deadline,
                };
                state.inbound.insert(frame.id, call);
            }
        }
        Ok(())
    }

    fn continue_request(self: &Arc<Self>, frame: &Frame) -> Result<(), Error> {
        let mut state = self.state();
        let Some(call) = state.inbound.get_mut(&frame.id) else {
            // Rejected or expired earlier.
            return Ok(());
        };
        let Inbound::Partial { assembler, .. } = call else {
            return Err(Error::Protocol("fragment after the end of a call".into()));
        };
        let mut r = Reader(&frame.payload);
        let flags = r.u8()?;
        let Some(args) = assembler.add(flags, r)? else {
            return Ok(());
        };
        if let Inbound::Partial {
            request,
            assembler,
            deadline,
        } = std::mem::replace(call, Inbound::Running)
        {
            drop(state);
            self.serve(frame.id, request, deadline, args, assembler.checksum_type());
        }
        Ok(())
    }

    /// Runs the handler. It is not cancelled at the deadline, but a late response is not sent.
    fn serve(
        self: &Arc<Self>,
        id: u32,
        request: CallReq,
        deadline: Instant,
        [method, arg2, arg3]: Args,
        checksum: ChecksumType,
    ) {
        let running = RunningCall {
            connection: self.clone(),
            id,
        };
        tokio::spawn(async move {
            let connection = &running.connection;
            let method = String::from_utf8_lossy(&method).into_owned();
            let result = match connection.channel.handler(&request.service, &method) {
                Some(handler) => {
                    let call = InboundCall {
                        method,
                        arg2,
                        arg3,
                        remote: connection.remote.clone(),
                        deadline,
                    };
                    handler.handle(call).await
                }
                None => Err(SystemError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "no handler for service {:?} and method {method:?}",
                        request.service
                    ),
                )),
            };
            if Instant::now() >= deadline {
                return;
            }
            let frames = result.and_then(|response| {
                let scheme = request.headers.into_iter().filter(|(key, _)| key == "as");
                let header = CallRes {
                    code: response.application_error.into(),
                    tracing: request.tracing,
                    headers: scheme.collect(),
                }
                .write()
                .map_err(|err| SystemError::new(ErrorCode::Unexpected, err.to_string()))?;
                Ok(split(
                    (kind::CALL_RES, kind::CALL_RES_CONTINUE),
                    id,
                    &header,
                    checksum,
                    [b"", &response.arg2, &response.arg3],
                ))
            });
            let frames = frames.unwrap_or_else(|err| {
                let payload = write_error(&err, request.tracing);
                vec![Frame::new(kind::ERROR, id, payload)]
            });
            for frame in frames {
                if connection.send(frame).await.is_err() {
                    return;
                }
            }
        });
    }
}

/// Writes frames until the connection closes and the queue is empty.
async fn write_frames(
    writer: &mut BufWriter<WriteHalf<BoxStream>>,
    queue: &mut mpsc::Receiver<Frame>,
    closed: &CancellationToken,
) -> std::io::Result<()> {
    loop {
        let frame = tokio::select! {
            frame = queue.recv() => frame,
            () = closed.cancelled(), if !queue.is_closed() => {
                queue.close();
                continue;
            }
        };
        let Some(frame) = frame else {
            return writer.shutdown().await;
        };
        frame.write(writer).await?;
        while let Ok(frame) = queue.try_recv() {
            frame.write(writer).await?;
        }
        writer.flush().await?;
    }
}
