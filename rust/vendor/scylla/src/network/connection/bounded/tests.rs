use super::*;
use crate::frame::request::options::Options;
use tokio::io::{AsyncReadExt, BufWriter, duplex};

fn frame() -> SerializedRequest {
    SerializedRequest::make(&Options, None, false).unwrap()
}

#[tokio::test(start_paused = true)]
async fn full_batch_is_acknowledged_before_the_next_flush_stalls() {
    let streams = StreamSlots::new();
    let (sender, mut receiver) = mpsc::channel(MAX_FRAMES + 1);
    let mut responses = Vec::new();
    let mut signals = Vec::new();
    let limit = Duration::from_millis(200);
    for _ in 0..=MAX_FRAMES {
        let (request, signal) = Outbound::new(frame(), Some(limit));
        responses.push(
            streams
                .submit(sender.try_reserve().unwrap(), request)
                .unwrap(),
        );
        signals.push(signal.unwrap().1);
    }
    drop(sender);
    let capacity = MAX_FRAMES * frame().get_data().len();
    let (socket, mut peer) = duplex(capacity);
    let result = write_batches(
        BufWriter::new(socket),
        &mut receiver,
        Some(WriteCoalescingDelay::SmallNondeterministic),
        limit,
        &streams,
    )
    .await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("CQL socket write deadline")
    );
    assert!(signals.pop().unwrap().await.is_err());
    for signal in signals {
        assert!(signal.await.is_ok());
    }
    let mut bytes = Vec::new();
    peer.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes.len(), capacity);
    drop(responses);
}

#[tokio::test]
async fn cancellation_before_dequeue_releases_unsent_stream() {
    let streams = StreamSlots::new();
    let (sender, mut receiver) = mpsc::channel(1);
    let limit = Duration::from_millis(200);
    let (request, signal) = Outbound::new(frame(), Some(limit));
    drop(
        streams
            .submit(sender.try_reserve().unwrap(), request)
            .unwrap(),
    );
    drop(sender);
    let mut bytes = Vec::new();
    write_batches(&mut bytes, &mut receiver, None, limit, &streams)
        .await
        .unwrap();
    assert!(bytes.is_empty());
    assert!(signal.unwrap().1.await.is_err());
    let (sender, mut receiver) = mpsc::channel(1);
    let (request, _) = Outbound::new(frame(), None);
    let _response = streams
        .submit(sender.try_reserve().unwrap(), request)
        .unwrap();
    assert_eq!(receiver.try_recv().unwrap().stream, 0);
}
