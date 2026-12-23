//! Merging a cluster that fell apart.
//!
//! Once each side has declared the other faulty, nobody pings across any more. Every now and then a node
//! therefore tries hosts of its bootstrap list that it believes to be gone.

use std::sync::Arc;

use rand::seq::SliceRandom;

use super::{
    member::{Change, Status},
    node::{Node, SwimError},
};

const MAX_FAILURES: usize = 10;

impl Node {
    pub(super) async fn heal_loop(self: Arc<Self>) {
        let mut hosts = 1;
        loop {
            tokio::time::sleep(self.options().heal_period).await;
            hosts = hosts.max(self.reachable_members().len());
            // On average the whole cluster makes a fixed number of attempts per period.
            if rand::random::<f64>() < self.options().heal_base_probability / hosts as f64 {
                self.heal().await;
                hosts = self.hosts().len().max(1);
            }
        }
    }

    /// Tries to merge with every partition that a host of the bootstrap list is in. Returns the hosts that
    /// were reached.
    pub(super) async fn heal(&self) -> Vec<String> {
        let mut targets = self.hosts();
        {
            let core = self.core();
            targets.retain(|address| {
                let status = core.member(address).map(|m| m.status.precedence());
                status.is_none_or(|status| status >= Status::Faulty.precedence())
            });
        }
        targets.shuffle(&mut rand::rng());
        let mut reached = Vec::new();
        let mut failures = 0;
        while failures < MAX_FAILURES
            && let Some(target) = targets.pop()
        {
            match self.heal_with(&target).await {
                Ok(other_side) => {
                    targets.retain(|target| !other_side.contains(target));
                    reached.push(target);
                }
                Err(err) => {
                    tracing::warn!(%target, %err, "membership heal attempt failed");
                    failures += 1;
                }
            }
        }
        reached
    }

    /// Returns the reachable members of the other side.
    async fn heal_with(&self, target: &str) -> Result<Vec<String>, SwimError> {
        tracing::info!(target, "attempting to heal a membership partition");
        let theirs = self.send_join(target).await?.membership;
        let ours = self.core().membership();
        let other_side = theirs
            .iter()
            .filter(|change| change.status.is_reachable())
            .map(|change| change.address.clone())
            .collect();
        let (for_us, for_them) = to_reincarnate(&ours, &theirs);
        if for_us.is_empty() && for_them.is_empty() {
            self.apply(|core| core.update(theirs));
            let ours = self.core().membership();
            self.send_ping_with(target, ours, self.options().join_timeout)
                .await?;
        } else {
            // Merging now would spread the news that these members are faulty. Suspecting them on the side
            // that can reach them makes them refute it, and a later attempt merges.
            self.apply(|core| core.update(for_us));
            if !for_them.is_empty() {
                self.send_ping_with(target, for_them, self.options().join_timeout)
                    .await?;
            }
        }
        Ok(other_side)
    }
}

/// Finds members that one side can reach while the other side's view, that they are gone, would win. Returns
/// the suspicions to raise on our side and on theirs.
fn to_reincarnate(ours: &[Change], theirs: &[Change]) -> (Vec<Change>, Vec<Change>) {
    let suspicion = |change: &Change| Change {
        source: String::new(),
        source_incarnation: 0,
        status: Status::Suspect,
        ..change.clone()
    };
    let must_refute = |reachable: &Change, gone: &Change| {
        reachable.status.is_reachable() && !gone.status.is_reachable() && gone.overrides(reachable)
    };
    let (mut for_us, mut for_them) = (Vec::new(), Vec::new());
    for their in theirs {
        let Some(our) = ours.iter().find(|our| our.address == their.address) else {
            continue;
        };
        if must_refute(their, our) {
            for_them.push(suspicion(our));
        }
        if must_refute(our, their) {
            for_us.push(suspicion(their));
        }
    }
    (for_us, for_them)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::swim::Member;

    fn change(address: &str, status: Status, incarnation: i64) -> Change {
        let member = Member {
            address: address.into(),
            status,
            incarnation,
            labels: Default::default(),
        };
        Change::new(&member, &member)
    }

    #[test]
    fn finds_members_to_reincarnate() {
        let ours = [
            change("us", Status::Alive, 1),
            change("them", Status::Faulty, 1),
            change("back", Status::Faulty, 1),
            change("gone", Status::Faulty, 1),
        ];
        let theirs = [
            change("us", Status::Faulty, 1),
            change("them", Status::Alive, 1),
            change("back", Status::Alive, 2),
            change("gone", Status::Leave, 1),
            change("new", Status::Alive, 1),
        ];
        let (for_us, for_them) = to_reincarnate(&ours, &theirs);
        let suspect = |address| Change {
            source: String::new(),
            source_incarnation: 0,
            ..change(address, Status::Suspect, 1)
        };
        assert_eq!(for_us, [suspect("us")]);
        assert_eq!(for_them, [suspect("them")]);
    }
}
