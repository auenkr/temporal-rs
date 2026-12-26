use super::{
    BrokenConnectionError, BrokenConnectionErrorKind, SerializedRequest, StreamSlots,
    WriteCoalescingDelay,
};
use std::io;
use std::time::Duration;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

const MAX_FRAMES: usize = 32;
const MAX_BYTES: usize = 256 * 1024;

#[cfg(test)]
mod tests;

pub(super) struct Outbound {
    pub(super) frame: SerializedRequest,
    pub(super) stream: i16,
    flushed: Option<oneshot::Sender<Instant>>,
}

impl Outbound {
    pub(super) fn new(
        frame: SerializedRequest,
        budget: Option<Duration>,
    ) -> (Self, Option<(Duration, oneshot::Receiver<Instant>)>) {
        let mut request = Self {
            frame,
            stream: 0,
            flushed: None,
        };
        let signal = budget.map(|limit| {
            let (sender, receiver) = oneshot::channel();
            request.flushed = Some(sender);
            (limit, receiver)
        });
        (request, signal)
    }
}

pub(super) async fn write_batches(
    mut writer: impl AsyncWrite + Unpin,
    receiver: &mut mpsc::Receiver<Outbound>,
    delay: Option<WriteCoalescingDelay>,
    limit: Duration,
    streams: &StreamSlots,
) -> Result<(), BrokenConnectionError> {
    let mut batch = Vec::with_capacity(MAX_FRAMES);
    let mut pending = None;
    loop {
        let first = match pending.take() {
            Some(frame) => frame,
            None => match receiver.recv().await {
                Some(frame) => frame,
                None => return Ok(()),
            },
        };
        let mut bytes = first.frame.get_data().len();
        batch.push(first);
        if let Some(delay) = &delay
            && bytes < MAX_BYTES
        {
            match delay {
                WriteCoalescingDelay::SmallNondeterministic => tokio::task::yield_now().await,
                WriteCoalescingDelay::Milliseconds(ms) => {
                    tokio::time::sleep(Duration::from_millis(ms.get())).await
                }
            }
            while batch.len() < MAX_FRAMES && bytes < MAX_BYTES {
                let Ok(next) = receiver.try_recv() else { break };
                bytes += next.frame.get_data().len();
                if bytes > MAX_BYTES {
                    pending = Some(next);
                    break;
                }
                batch.push(next);
            }
        }
        batch.retain(|entry| !streams.discard_unsent(entry.stream));
        if batch.is_empty() {
            continue;
        }
        let deadline = Instant::now() + limit;
        timeout_at(deadline, async {
            for entry in &batch {
                writer.write_all(entry.frame.get_data()).await?;
            }
            writer.flush().await
        })
        .await
        .unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "CQL socket write deadline",
            ))
        })
        .map_err(BrokenConnectionErrorKind::WriteError)?;
        let sent = Instant::now();
        for entry in batch.drain(..) {
            if let Some(signal) = entry.flushed {
                let _ = signal.send(sent);
            }
        }
    }
}
