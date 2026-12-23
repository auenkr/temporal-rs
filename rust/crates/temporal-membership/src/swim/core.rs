//! What a node knows about the cluster and what it still has to tell others. No I/O happens here.

use std::{
    collections::{BTreeMap, HashMap},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rand::seq::{IndexedRandom, SliceRandom};
use tokio::time::Instant;

use super::{
    member::{Change, Labels, Member, Status},
    node::SwimError,
};
use crate::farm::fingerprint32;

const MAX_MEMBERS: usize = 100_000;
const MAX_LABELS: usize = 10;
const MAX_LABEL_KEY: usize = 32;
const MAX_LABEL_VALUE: usize = 128;
/// Labels in ringpop's own namespace, which applications may not touch.
const INTERNAL_LABEL: &str = "__";
/// How often a change is sent, per decimal digit of the cluster's size.
const PROPAGATION_FACTOR: u32 = 15;

/// How long members stay in a state before they move on to the next.
#[derive(Clone, Copy, Debug)]
pub struct StateTimeouts {
    /// From suspect to faulty.
    pub suspect: Duration,
    /// From faulty to tombstone.
    pub faulty: Duration,
    /// From tombstone to forgotten.
    pub tombstone: Duration,
}

pub struct Core {
    address: String,
    /// Includes the local member and the unreachable ones.
    members: HashMap<String, Member>,
    /// The order in which members are pinged, shuffled after every round.
    order: Vec<String>,
    cursor: usize,
    checksum: u32,
    gossip: HashMap<String, Gossip>,
    max_propagations: u32,
    timeouts: StateTimeouts,
    timers: HashMap<String, Timer>,
    stopped: bool,
}

struct Gossip {
    change: Change,
    sent: u32,
}

struct Timer {
    status: Status,
    incarnation: i64,
    at: Instant,
}

/// The effect of an operation.
#[derive(Debug, Default)]
#[must_use]
pub struct Outcome {
    pub applied: Vec<Change>,
    /// Whether a member that is or was reachable changed.
    pub reachable_changed: bool,
}

impl Core {
    pub fn new(address: String, timeouts: StateTimeouts) -> Self {
        let local = Member {
            address: address.clone(),
            status: Status::Alive,
            incarnation: unix_millis(),
            labels: Labels::new(),
        };
        let mut announcement = Change::new(&local, &local);
        // Without a source, the receiver of the first ping does not take it for something it told us.
        announcement.source = String::new();
        announcement.source_incarnation = 0;
        let mut core = Self {
            members: HashMap::from([(address.clone(), local)]),
            order: vec![address.clone()],
            address,
            cursor: 0,
            checksum: 0,
            gossip: HashMap::new(),
            max_propagations: PROPAGATION_FACTOR,
            timeouts,
            timers: HashMap::new(),
            stopped: false,
        };
        core.record(announcement);
        core.update_checksum();
        core
    }

    pub fn local(&self) -> &Member {
        &self.members[&self.address]
    }

    pub fn checksum(&self) -> u32 {
        self.checksum
    }

    pub fn member(&self, address: &str) -> Option<&Member> {
        self.members.get(address)
    }

    pub fn members(&self) -> impl Iterator<Item = &Member> {
        self.members.values()
    }

    pub fn max_propagations(&self) -> usize {
        self.max_propagations as usize
    }

    fn is_pingable(&self, member: &Member) -> bool {
        member.address != self.address && member.status.is_reachable()
    }

    pub fn pingable_count(&self) -> usize {
        self.members().filter(|m| self.is_pingable(m)).count()
    }

    pub fn random_pingable(&self, n: usize, excluding: Option<&str>) -> Vec<String> {
        let candidates: Vec<_> = self
            .members()
            .filter(|m| self.is_pingable(m) && Some(m.address.as_str()) != excluding)
            .collect();
        candidates
            .choose_multiple(&mut rand::rng(), n)
            .map(|member| member.address.clone())
            .collect()
    }

    /// The next member to ping. Every member is visited once before any is visited again.
    pub fn next_pingable(&mut self) -> Option<Member> {
        for _ in 0..=self.order.len() {
            if self.cursor >= self.order.len() {
                self.cursor = 0;
                self.order.shuffle(&mut rand::rng());
            }
            let member = &self.members[&self.order[self.cursor]];
            self.cursor += 1;
            if self.is_pingable(member) {
                return Some(member.clone());
            }
        }
        None
    }

    /// Applies gossip that is newer than what is known.
    pub fn update(&mut self, changes: Vec<Change>) -> Outcome {
        let mut outcome = Outcome::default();
        if self.stopped {
            return outcome;
        }
        if changes.len() > MAX_MEMBERS {
            tracing::warn!(
                count = changes.len(),
                "ignoring an oversized set of changes"
            );
            return outcome;
        }
        for change in changes {
            let mut change = change.received();
            let known = self.members.get(&change.address);
            if !are_acceptable(&change.labels) {
                tracing::warn!(address = %change.address, "ignoring labels over the limit");
                // The rest of the change still counts.
                change.labels = known.map(|m| m.labels.clone()).unwrap_or_default();
            }
            match known {
                Some(member) if !member.is_superseded_by(&change) => continue,
                None if change.status == Status::Tombstone => continue,
                None if self.members.len() >= MAX_MEMBERS => {
                    tracing::warn!(address = %change.address, "ignoring a member, there are too many");
                    continue;
                }
                _ => {}
            }
            if change.address == self.address {
                // Someone holds an outdated or wrong view of us. A new incarnation overrules it.
                outcome.applied.push(self.reincarnate(change.incarnation));
                continue;
            }
            let was_reachable = known.is_some_and(|m| m.status.is_reachable());
            outcome.reachable_changed |= was_reachable || change.status.is_reachable();
            if known.is_none() {
                // A random position keeps the time until the first ping short on average.
                let position = rand::random_range(0..self.order.len());
                self.order.insert(position, change.address.clone());
            }
            self.members
                .insert(change.address.clone(), change.to_member());
            outcome.applied.push(change);
        }
        self.applied(&outcome.applied);
        outcome
    }

    /// Like `update`, but does not pass the news on: everyone else knows it already.
    pub fn update_from_join(&mut self, membership: Vec<Change>) -> Outcome {
        let outcome = self.update(membership);
        for change in &outcome.applied {
            if change.address != self.address {
                self.gossip.remove(&change.address);
            }
        }
        outcome
    }

    /// Declares a state of another member.
    pub fn declare(&mut self, address: &str, incarnation: i64, status: Status) -> Outcome {
        let labels = self.member(address).map(|m| m.labels.clone());
        let member = Member {
            address: address.to_owned(),
            status,
            incarnation,
            labels: labels.unwrap_or_default(),
        };
        let mut change = Change::new(&member, self.local());
        change.timestamp = unix_millis() / 1000;
        self.update(vec![change])
    }

    pub fn set_local_status(&mut self, status: Status) -> Outcome {
        self.update_local(|local| local.status = status)
    }

    pub fn set_local_label(&mut self, key: &str, value: &str) -> Result<Outcome, SwimError> {
        if key.starts_with(INTERNAL_LABEL) {
            return Err(SwimError::InternalLabel);
        }
        let labels = &self.local().labels;
        if labels.get(key).is_some_and(|old| old == value) {
            return Ok(Outcome::default());
        }
        let public = labels.keys().filter(|k| !k.starts_with(INTERNAL_LABEL));
        if key.len() > MAX_LABEL_KEY
            || value.len() > MAX_LABEL_VALUE
            || (!labels.contains_key(key) && public.count() >= MAX_LABELS)
        {
            return Err(SwimError::LabelLimit);
        }
        Ok(self.update_local(|local| {
            local.labels.insert(key.to_owned(), value.to_owned());
        }))
    }

    pub fn remove_local_label(&mut self, key: &str) -> Result<Outcome, SwimError> {
        if key.starts_with(INTERNAL_LABEL) {
            return Err(SwimError::InternalLabel);
        }
        if !self.local().labels.contains_key(key) {
            return Ok(Outcome::default());
        }
        Ok(self.update_local(|local| {
            local.labels.remove(key);
        }))
    }

    fn update_local(&mut self, change: impl FnOnce(&mut Member)) -> Outcome {
        let was_reachable = self.local().status.is_reachable();
        if let Some(local) = self.members.get_mut(&self.address) {
            change(local);
        }
        let applied = vec![self.reincarnate(0)];
        self.applied(&applied);
        Outcome {
            reachable_changed: was_reachable || self.local().status.is_reachable(),
            applied,
        }
    }

    /// Gives the local member an incarnation above both its own and `above`.
    ///
    /// Go uses the current time alone. When that is not higher, because two changes fall into the same
    /// millisecond or a clock is behind, other nodes ignore the change and never converge.
    fn reincarnate(&mut self, above: i64) -> Change {
        if let Some(local) = self.members.get_mut(&self.address) {
            let above = above.max(local.incarnation);
            local.incarnation = unix_millis().max(above.saturating_add(1));
        }
        Change::new(self.local(), self.local())
    }

    /// Follows up on changes to `members`.
    fn applied(&mut self, changes: &[Change]) {
        if changes.is_empty() {
            return;
        }
        self.update_checksum();
        let digits = (self.pingable_count() as f64 + 1.0).ln() / 10f64.ln();
        self.max_propagations = PROPAGATION_FACTOR * digits.ceil() as u32;
        for change in changes {
            self.record(change.clone());
            self.schedule(change);
        }
    }

    fn update_checksum(&mut self) {
        // Tombstones are left out so that full syncs do not bring them back.
        let listed = self.members().filter(|m| m.status != Status::Tombstone);
        let mut texts: Vec<_> = listed.map(Member::checksum_text).collect();
        texts.sort_unstable();
        self.checksum = fingerprint32((texts.join(";") + ";").as_bytes());
    }

    fn schedule(&mut self, change: &Change) {
        let timeout = match change.status {
            Status::Suspect => self.timeouts.suspect,
            Status::Faulty => self.timeouts.faulty,
            Status::Tombstone => self.timeouts.tombstone,
            Status::Alive | Status::Leave => {
                self.timers.remove(&change.address);
                return;
            }
            Status::Unknown(_) => return,
        };
        if self.stopped || change.address == self.address {
            return;
        }
        // Go keeps the timer of an older incarnation in the same state. Its verdict would then be about that
        // incarnation, and a dead host could stay suspect forever.
        let running = self.timers.get(&change.address);
        if running.is_some_and(|t| t.status == change.status && t.incarnation >= change.incarnation)
        {
            return;
        }
        let timer = Timer {
            status: change.status.clone(),
            incarnation: change.incarnation,
            at: Instant::now() + timeout,
        };
        self.timers.insert(change.address.clone(), timer);
    }

    pub fn next_timer(&self) -> Option<Instant> {
        self.timers.values().map(|timer| timer.at).min()
    }

    /// Moves members on whose time in a state is over.
    pub fn expire(&mut self, now: Instant) -> Outcome {
        let mut outcome = Outcome::default();
        let expired = self.timers.extract_if(|_, timer| timer.at <= now);
        for (address, timer) in expired.collect::<Vec<_>>() {
            tracing::info!(%address, status = timer.status.as_str(), "membership state timed out");
            let result = match timer.status {
                Status::Suspect => self.declare(&address, timer.incarnation, Status::Faulty),
                Status::Faulty => self.declare(&address, timer.incarnation, Status::Tombstone),
                _ => {
                    self.forget(&address);
                    continue;
                }
            };
            outcome.applied.extend(result.applied);
            outcome.reachable_changed |= result.reachable_changed;
        }
        outcome
    }

    fn forget(&mut self, address: &str) {
        self.members.remove(address);
        if let Some(position) = self.order.iter().position(|other| other == address) {
            self.order.remove(position);
            if position < self.cursor {
                self.cursor -= 1;
            }
        }
        self.update_checksum();
    }

    pub fn stop(&mut self) {
        self.stopped = true;
        self.timers.clear();
    }

    fn record(&mut self, change: Change) {
        let address = change.address.clone();
        self.gossip.insert(address, Gossip { change, sent: 0 });
    }

    /// The changes to send along with a request. Call [`Core::delivered`] once it succeeded.
    pub fn pending_changes(&self) -> Vec<Change> {
        let changes = self.gossip.values();
        changes.map(|g| g.change.clone().into_wire()).collect()
    }

    /// Counts a transmission of these changes, dropping those that have been sent often enough.
    pub fn delivered(&mut self, changes: &[Change]) {
        for change in changes {
            if let Some(gossip) = self.gossip.get_mut(&change.address) {
                gossip.sent += 1;
                if gossip.sent >= self.max_propagations {
                    self.gossip.remove(&change.address);
                }
            }
        }
    }

    /// The changes to send in response to a request, and whether they are the full membership. That is the
    /// case if there is nothing new to tell although the two views differ.
    pub fn changes_for(
        &mut self,
        sender: &str,
        incarnation: i64,
        checksum: u32,
    ) -> (Vec<Change>, bool) {
        let mut changes = self.pending_changes();
        changes.retain(|c| c.source != sender || c.source_incarnation != incarnation);
        // Whether the response arrives is unknown. Assume so.
        self.delivered(&changes);
        if !changes.is_empty() || self.checksum == checksum {
            return (changes, false);
        }
        tracing::info!(remote = sender, "membership full sync");
        (self.membership(), true)
    }

    pub fn membership(&self) -> Vec<Change> {
        self.members()
            .map(|member| Change::new(member, self.local()).into_wire())
            .collect()
    }

    pub fn sorted_members(&self) -> Vec<Member> {
        let sorted: BTreeMap<_, _> = self.members.iter().collect();
        sorted.into_values().cloned().collect()
    }
}

/// Whether labels received from elsewhere are within limits. Internal labels have their own allowance.
fn are_acceptable(labels: &Labels) -> bool {
    let fits = |(k, v): (&String, &String)| k.len() <= MAX_LABEL_KEY && v.len() <= MAX_LABEL_VALUE;
    let internal = labels.keys().filter(|k| k.starts_with(INTERNAL_LABEL));
    let internal = internal.count();
    labels.iter().all(fits) && internal <= MAX_LABELS && labels.len() - internal <= MAX_LABELS
}

pub fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIMEOUTS: StateTimeouts = StateTimeouts {
        suspect: Duration::from_secs(5),
        faulty: Duration::from_secs(60),
        tombstone: Duration::from_secs(1),
    };

    fn core() -> Core {
        Core::new("local:1".into(), TIMEOUTS)
    }

    fn change(address: &str, status: Status, incarnation: i64) -> Change {
        let member = Member {
            address: address.into(),
            status,
            incarnation,
            labels: Labels::new(),
        };
        Change::new(&member, &member)
    }

    fn status(core: &Core, address: &str) -> Option<Status> {
        core.member(address).map(|m| m.status.clone())
    }

    #[test]
    fn applies_only_news() {
        let mut core = core();
        let before = core.checksum();
        let outcome = core.update(vec![change("a:1", Status::Alive, 5)]);
        assert!(outcome.reachable_changed);
        assert_ne!(core.checksum(), before);
        for (stale, incarnation) in [(Status::Alive, 5), (Status::Leave, 4)] {
            let outcome = core.update(vec![change("a:1", stale, incarnation)]);
            assert!(outcome.applied.is_empty() && !outcome.reachable_changed);
        }
        let outcome = core.update(vec![change("a:1", Status::Faulty, 5)]);
        assert!(outcome.reachable_changed);
        // Already unreachable, so nobody outside cares.
        let outcome = core.update(vec![change("a:1", Status::Leave, 5)]);
        assert!(!outcome.reachable_changed && outcome.applied.len() == 1);
        let outcome = core.update(vec![change("b:1", Status::Tombstone, 5)]);
        assert!(outcome.applied.is_empty());
    }

    #[test]
    fn refutes_gossip_about_itself() {
        let mut core = core();
        let old = core.local().incarnation;
        let far = old + 1_000_000;
        for incarnation in [old, far] {
            let outcome = core.update(vec![change("local:1", Status::Suspect, incarnation)]);
            assert_eq!(outcome.applied[0].status, Status::Alive);
            assert!(core.local().incarnation > incarnation);
        }
        // Outdated gossip needs no answer.
        let outcome = core.update(vec![change("local:1", Status::Faulty, old)]);
        assert!(outcome.applied.is_empty());
    }

    #[test]
    fn local_changes_always_raise_the_incarnation() {
        let mut core = core();
        for i in 0..100 {
            let before = core.local().incarnation;
            let _ = core.set_local_label("k", &i.to_string()).unwrap();
            assert!(core.local().incarnation > before);
        }
        let unchanged = core.set_local_label("k", "99").unwrap();
        assert!(unchanged.applied.is_empty());
        assert_eq!(core.remove_local_label("k").unwrap().applied.len(), 1);
        assert!(core.remove_local_label("k").unwrap().applied.is_empty());
    }

    #[test]
    fn label_limits() {
        let mut core = core();
        assert!(core.set_local_label("__identity", "x").is_err());
        assert!(core.set_local_label(&"k".repeat(33), "x").is_err());
        assert!(core.set_local_label("k", &"v".repeat(129)).is_err());
        for i in 0..10 {
            assert!(core.set_local_label(&i.to_string(), "x").is_ok());
        }
        assert!(core.set_local_label("10", "x").is_err());
        assert!(core.set_local_label("9", "y").is_ok());

        let mut incoming = change("a:1", Status::Alive, 1);
        incoming.labels.insert("ok".into(), "1".into());
        let _ = core.update(vec![incoming.clone()]);
        incoming.labels.insert("k".repeat(33), "1".into());
        incoming.incarnation = 2;
        let _ = core.update(vec![incoming]);
        let member = core.member("a:1").unwrap();
        assert_eq!((member.incarnation, member.labels.len()), (2, 1));
    }

    #[test]
    fn dissemination_is_bounded_and_skips_the_sender() {
        let mut core = core();
        let changes: Vec<_> = (0..10)
            .map(|i| change(&format!("{i}:1"), Status::Alive, 1))
            .collect();
        let _ = core.update(changes);
        assert_eq!(core.max_propagations(), 30);
        assert_eq!(core.pending_changes().len(), 11);
        let checksum = core.checksum();
        let (changes, full) = core.changes_for("3:1", 1, checksum);
        assert_eq!((changes.len(), full), (10, false));
        for _ in 0..30 {
            let pending = core.pending_changes();
            core.delivered(&pending);
        }
        assert!(core.pending_changes().is_empty());
        assert_eq!(core.changes_for("3:1", 1, checksum), (vec![], false));
        let (changes, full) = core.changes_for("3:1", 1, checksum ^ 1);
        assert_eq!((changes.len(), full), (11, true));
    }

    #[test]
    fn join_lists_are_not_passed_on() {
        let mut core = core();
        let _ = core.update_from_join(vec![
            change("a:1", Status::Alive, 1),
            change("local:1", Status::Faulty, i64::MAX / 2),
        ]);
        let pending = core.pending_changes();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].address, "local:1");
    }

    #[test]
    fn pings_everyone_once_per_round() {
        let mut core = core();
        assert!(core.next_pingable().is_none());
        for (i, status) in [
            Status::Alive,
            Status::Suspect,
            Status::Alive,
            Status::Faulty,
        ]
        .into_iter()
        .enumerate()
        {
            let _ = core.update(vec![change(&format!("{i}:1"), status, 1)]);
        }
        core.cursor = core.order.len();
        for _ in 0..20 {
            let mut round: Vec<_> = (0..3)
                .map(|_| core.next_pingable().unwrap().address)
                .collect();
            round.sort();
            assert_eq!(round, ["0:1", "1:1", "2:1"]);
        }
        assert_eq!(core.random_pingable(9, Some("0:1")).len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn unreachable_members_expire() {
        let mut core = core();
        let _ = core.update(vec![change("a:1", Status::Alive, 1)]);
        let _ = core.declare("a:1", 1, Status::Suspect);
        // A later incarnation starts over.
        tokio::time::advance(Duration::from_secs(3)).await;
        let _ = core.update(vec![change("a:1", Status::Suspect, 2)]);
        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(core.expire(Instant::now()).applied.is_empty());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(core.expire(Instant::now()).reachable_changed);
        assert_eq!(status(&core, "a:1"), Some(Status::Faulty));

        tokio::time::advance(Duration::from_secs(60)).await;
        let before = core.checksum();
        assert_eq!(core.expire(Instant::now()).applied.len(), 1);
        assert_eq!(status(&core, "a:1"), Some(Status::Tombstone));
        assert_ne!(core.checksum(), before);
        tokio::time::advance(Duration::from_secs(1)).await;
        let _ = core.expire(Instant::now());
        assert_eq!(status(&core, "a:1"), None);
        assert_eq!((core.order.len(), core.next_timer()), (1, None));
    }

    #[tokio::test(start_paused = true)]
    async fn alive_cancels_the_suspicion() {
        let mut core = core();
        let _ = core.update(vec![change("a:1", Status::Suspect, 1)]);
        assert!(core.next_timer().is_some());
        let _ = core.update(vec![change("a:1", Status::Alive, 2)]);
        assert!(core.next_timer().is_none());
        core.stop();
        let outcome = core.update(vec![change("a:1", Status::Faulty, 3)]);
        assert!(outcome.applied.is_empty());
    }
}
