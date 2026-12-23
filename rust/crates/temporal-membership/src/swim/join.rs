use std::{sync::Arc, time::Duration};

use rand::seq::SliceRandom;
use tokio::{
    task::JoinSet,
    time::{Instant, sleep},
};

use super::{
    messages::{Join, Joined},
    node::{Node, SwimError},
};

/// How many hosts are asked at once.
const PARALLELISM: usize = 10;
const INITIAL_DELAY: Duration = Duration::from_millis(100);
const MAX_DELAY: Duration = Duration::from_secs(60);

fn host(address: &str) -> &str {
    address.rsplit_once(':').map_or(address, |(host, _)| host)
}

impl Node {
    pub(super) async fn send_join(&self, target: &str) -> Result<Joined, SwimError> {
        let timeout = self.options().join_timeout;
        let request = {
            let core = self.core();
            Join {
                app: self.app().to_owned(),
                source: self.address().to_owned(),
                incarnation: core.local().incarnation,
                timeout: i64::try_from(timeout.as_nanos()).unwrap_or(i64::MAX),
                labels: core.local().labels.clone(),
            }
        };
        self.call(target, "/protocol/join", &request, timeout).await
    }

    /// Learns the membership from any of `hosts`. One answer is enough, which is what Temporal configures;
    /// ringpop-go can wait for several.
    pub(super) async fn join(
        self: &Arc<Self>,
        hosts: &[String],
        max_duration: Duration,
    ) -> Result<(), SwimError> {
        let mut others: Vec<_> = hosts.iter().filter(|h| *h != self.address()).collect();
        if others.is_empty() {
            tracing::info!("no other membership hosts, starting a new cluster");
            return Ok(());
        }
        let start = Instant::now();
        let mut round = Vec::new();
        let mut delays = Delays::default();
        loop {
            if self.is_destroyed() {
                return Err(SwimError::Destroyed);
            }
            if round.is_empty() {
                // Taken from the end. Hosts on other machines go first: this host's own machine is more
                // likely to list processes that are gone.
                others.shuffle(&mut rand::rng());
                others.sort_by_key(|other| host(other) != host(self.address()));
                round.clone_from(&others);
            }
            let group = round.split_off(round.len().saturating_sub(PARALLELISM));
            let mut joins = JoinSet::new();
            for target in group {
                let (node, target) = (self.clone(), target.clone());
                joins.spawn(async move {
                    match node.send_join(&target).await {
                        Ok(joined) => {
                            node.apply(|core| core.update_from_join(joined.membership));
                            Ok(())
                        }
                        Err(err) => {
                            tracing::debug!(%target, %err, "joining membership failed");
                            Err(format!("{target}: {err}"))
                        }
                    }
                });
            }
            let mut last = String::new();
            for result in joins.join_all().await {
                match result {
                    Ok(()) => return Ok(()),
                    Err(err) => last = err,
                }
            }
            if start.elapsed() > max_duration {
                let limit = max_duration;
                return Err(SwimError::JoinTimeout { limit, last });
            }
            sleep(delays.next_delay()).await;
        }
    }
}

/// Exponential delays. Each is random between the previous limit and its own, which is twice as high.
#[derive(Default)]
struct Delays {
    count: u32,
    previous: Duration,
}

impl Delays {
    fn next_delay(&mut self) -> Duration {
        let limit = INITIAL_DELAY
            .saturating_mul(1 << self.count.min(16))
            .min(MAX_DELAY);
        let delay = rand::random_range(self.previous..=limit);
        self.count += 1;
        self.previous = limit;
        delay
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_grow_to_a_limit() {
        let mut delays = Delays::default();
        assert!(delays.next_delay() <= INITIAL_DELAY);
        let second = delays.next_delay();
        assert!(second >= INITIAL_DELAY && second <= 2 * INITIAL_DELAY);
        for _ in 0..50 {
            delays.next_delay();
        }
        assert_eq!(delays.next_delay(), MAX_DELAY);
    }
}
