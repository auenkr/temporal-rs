//! Hosts that compete for a shard while the store fails at random.

use std::collections::BTreeSet;

use super::*;
use crate::error::Error;

const CATEGORIES: [Category; 2] = [Category::TRANSFER, Category::TIMER];

#[derive(Default)]
struct Seen {
    /// Each watermark, with the tasks below it at that time.
    reads: Vec<(Category, Key, i64, BTreeSet<Key>)>,
    /// Tasks of writes that succeeded.
    written: usize,
    failed: usize,
}

/// Reads like a queue does: the watermark first, and then the tasks below it.
fn read(shard: &ShardImpl, store: &FakeStore, seen: &mut Seen) {
    for category in CATEGORIES {
        let watermark = shard.queue_exclusive_high_read_watermark(category);
        let keys = store.keys(category).into_iter();
        let range = shard.range_id();
        let keys = keys
            .filter(|key| *key < watermark && (key.task_id >> 5) <= range)
            .collect();
        seen.reads.push((category, watermark, range, keys));
    }
}

async fn write_and_read(host: Arc<Host>, seen: Arc<Mutex<Seen>>, seed: u64) {
    let mut random = Random(seed);
    let mut shard = host.start_shard(&format!("host-{seed}"));
    for _ in 0..60 {
        tokio::time::sleep(random.millis(30).to_std()).await;
        host.time.advance(random.millis(5));
        if !shard.is_valid() {
            // Not at once, or else the hosts only take the shard from each other.
            tokio::time::sleep(random.millis(2000).to_std()).await;
            shard = host.start_shard(&format!("host-{seed}"));
        }
        if shard.engine().await.is_err() {
            continue;
        }
        read(&shard, &host.store, &mut lock(&seen));
        let writes = (0..random.next(6)).map(|_| {
            let count = random.next(4) as usize;
            let delay = Duration::from_millis(random.next(40) as i64 - 20);
            let time = add(start_time(), delay);
            let transfers = std::iter::repeat_with(transfer_task).take(count);
            let request = add_request(transfers.chain([timer_task(time)]));
            let shard = shard.clone();
            async move { (count + 1, shard.add_tasks(request).await) }
        });
        for (count, result) in futures_util::future::join_all(writes).await {
            let mut seen = lock(&seen);
            match result {
                Ok(()) => seen.written += count,
                Err(Error::Service(_) | Error::Persistence(_)) => seen.failed += 1,
                Err(error) => panic!("{error}"),
            }
        }
        read(&shard, &host.store, &mut lock(&seen));
    }
    shard.finish_stop().await;
}

/// No later write from this or an older range can appear below an observed watermark.
/// A new owner resumes from the persisted cursor, not another host's in-memory timer cursor.
#[tokio::test(start_paused = true)]
async fn queues_miss_no_tasks() {
    let (mut reads, mut failed) = (0, 0);
    for seed in 1..=30 {
        let store = FakeStore::new();
        let seen = Arc::new(Mutex::new(Seen::default()));
        let mut hosts = tokio::task::JoinSet::new();
        store.rows().chaos = Some(Random(seed));
        for host_seed in 0..3 {
            let host = Host::with(store.clone(), |services| {
                services.config.range_size_bits = 5;
                services.config.shard_io_concurrency = Property::fixed(4);
            })
            .await;
            let seen = seen.clone();
            hosts.spawn(write_and_read(Arc::new(host), seen, seed * 100 + host_seed));
        }
        while let Some(result) = hosts.join_next().await {
            result.unwrap();
        }
        // Late writes reach the store.
        tokio::time::sleep(Duration::MINUTE.to_std()).await;

        let seen = lock(&seen);
        let total: usize = CATEGORIES
            .map(|category| store.keys(category).len())
            .iter()
            .sum();
        assert!(total >= seen.written, "seed {seed}: a written task is gone");
        for (category, watermark, range, keys) in &seen.reads {
            let stored = store.keys(*category).into_iter();
            let below: BTreeSet<_> = stored
                .filter(|key| key < watermark && (key.task_id >> 5) <= *range)
                .collect();
            assert_eq!(
                &below, keys,
                "seed {seed}: {category} tasks below {watermark:?}"
            );
        }
        assert!(seen.written > 0);
        reads += seen.reads.len();
        failed += seen.failed;
    }
    assert!(
        reads > 1000 && failed > 100,
        "{reads} reads, {failed} failures"
    );
}
