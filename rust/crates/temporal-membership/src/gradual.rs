//! Gradual membership changes: during a window, a joining or leaving host is present for some keys only.

use temporal_common::farm::fingerprint64;

use crate::HostInfo;

/// Nanoseconds since the Unix epoch.
pub type Nanos = i128;

pub const SECOND: Nanos = 1_000_000_000;
/// Windows are capped, as a sanity check and to bound how long a leaving host has to wait.
pub const MAX_WINDOW_SECONDS: i64 = 4 * 60;

pub const START_AT: &str = "startAt";
pub const STOP_AT: &str = "stopAt";
pub const START_WINDOW: &str = "startWin";
pub const STOP_WINDOW: &str = "stopWin";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub start: Nanos,
    pub end: Nanos,
}

impl Window {
    fn from_labels(host: &HostInfo, at: &str, window: &str) -> Option<Self> {
        let parse = |label| host.label(label)?.parse::<i64>().ok();
        // An unusable time means no time at all.
        let start = Nanos::from(parse(at)?) * SECOND;
        let window = parse(window).unwrap_or(0).clamp(0, MAX_WINDOW_SECONDS);
        Some(Self {
            start,
            end: start + Nanos::from(window) * SECOND,
        })
    }

    /// When a key switches. Uniform over the window, and in integers so that all hosts agree exactly.
    pub fn switch_time(self, key_hash: u32) -> Nanos {
        let window = self.end - self.start;
        if window <= 0 {
            return self.start;
        }
        self.start + ((window * (Nanos::from(key_hash) + 1)) >> 32)
    }
}

/// When a joining or leaving host is in the ring for a given key. Other hosts always are.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Presence {
    pub join: Option<Window>,
    pub leave: Option<Window>,
}

impl Presence {
    pub fn present(&self, key_hash: u32, now: Nanos) -> bool {
        self.join.is_none_or(|w| now >= w.switch_time(key_hash))
            && self.leave.is_none_or(|w| now < w.switch_time(key_hash))
    }

    /// The earliest time after `now` at which the presence for this key changes. A change without a window is
    /// left out: it coincides with a refresh, which notifies listeners.
    pub fn next_switch(&self, key_hash: u32, now: Nanos) -> Option<Nanos> {
        [self.join, self.leave]
            .into_iter()
            .flatten()
            .filter(|window| window.end > window.start)
            .map(|window| window.switch_time(key_hash))
            .filter(|switch| *switch > now)
            .min()
    }
}

/// The hash that picks a key's switch time. It is unrelated to the ring's hash on purpose: the keys that move
/// lie on a few short arcs of the ring, and would otherwise all switch in short bursts.
pub fn key_hash(key: &str) -> u32 {
    (fingerprint64(key.as_bytes()) >> 32) as u32
}

/// Applies the hosts' `startAt` and `stopAt` labels. Returns the hosts that belong in the ring, with a
/// presence for those joining or leaving, and the next time at which the result changes.
pub fn filter_by_time(
    hosts: Vec<HostInfo>,
    now: Nanos,
) -> (Vec<(HostInfo, Presence)>, Option<Nanos>) {
    let mut next: Option<Nanos> = None;
    let mut changes_at = |time: Nanos| {
        if time > now {
            next = Some(next.map_or(time, |next| next.min(time)));
        }
    };
    let mut kept = Vec::with_capacity(hosts.len());
    for host in hosts {
        let mut presence = Presence::default();
        if let Some(join) = Window::from_labels(&host, START_AT, START_WINDOW) {
            if now < join.start {
                changes_at(join.start);
                continue;
            }
            if now < join.end {
                changes_at(join.end);
                presence.join = Some(join);
            }
        }
        if let Some(leave) = Window::from_labels(&host, STOP_AT, STOP_WINDOW) {
            if now >= leave.end {
                continue;
            }
            changes_at(leave.end);
            presence.leave = Some(leave);
        }
        kept.push((host, presence));
    }
    (kept, next)
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: Nanos = 1_700_000_000 * SECOND;

    fn window(from: Nanos, seconds: Nanos) -> Window {
        Window {
            start: START + from * SECOND,
            end: START + (from + seconds) * SECOND,
        }
    }

    fn host(address: &str, labels: &[(&str, Nanos)]) -> HostInfo {
        let labels = labels.iter().map(|(k, v)| ((*k).into(), v.to_string()));
        HostInfo::new(address, labels.collect())
    }

    #[test]
    fn switch_time_spans_the_window() {
        assert_eq!(window(0, 0).switch_time(5), START);
        assert_eq!(window(0, 10).switch_time(0), START + 2);
        assert_eq!(window(0, 10).switch_time(u32::MAX), START + 10 * SECOND);
        assert_eq!(window(0, 10).switch_time((1 << 31) - 1), START + 5 * SECOND);
        assert_eq!(
            window(0, 240).switch_time(u32::MAX / 4),
            START + 60 * SECOND
        );
    }

    #[test]
    fn presence_and_next_switch() {
        let half = (1 << 31) - 1;
        let presence = Presence {
            join: Some(window(0, 10)),
            leave: Some(window(20, 10)),
        };
        for (at, present, next) in [
            (-1, false, Some(5)),
            (4, false, Some(5)),
            (5, true, Some(25)),
            (24, true, Some(25)),
            (25, false, None),
            (99, false, None),
        ] {
            let now = START + at * SECOND;
            assert_eq!(presence.present(half, now), present, "{at}");
            let next = next.map(|next| START + next * SECOND);
            assert_eq!(presence.next_switch(half, now), next, "{at}");
        }
        assert!(Presence::default().present(half, START));
        let instant = Presence {
            join: None,
            leave: Some(window(10, 0)),
        };
        assert_eq!(instant.next_switch(half, START), None);
        assert!(instant.present(half, START + 9 * SECOND));
        assert!(!instant.present(half, START + 10 * SECOND));
    }

    #[test]
    fn filters_by_time() {
        let at = |seconds: Nanos| START / SECOND + seconds;
        let hosts = vec![
            host("plain:1", &[]),
            host("joined:1", &[(START_AT, at(-9))]),
            host("joining-later:1", &[(START_AT, at(7))]),
            host("joining:1", &[(START_AT, at(-5)), (START_WINDOW, 10)]),
            host("left:1", &[(STOP_AT, at(0))]),
            host("leaving:1", &[(STOP_AT, at(-5)), (STOP_WINDOW, 9999)]),
            host("leaving-later:1", &[(STOP_AT, at(6))]),
        ];
        let (kept, next) = filter_by_time(hosts, START);
        let kept: Vec<_> = kept
            .iter()
            .map(|(host, presence)| (host.address(), *presence))
            .collect();
        let join = |join| Presence {
            join: Some(join),
            leave: None,
        };
        let leave = |leave| Presence {
            join: None,
            leave: Some(leave),
        };
        assert_eq!(
            kept,
            [
                ("plain:1", Presence::default()),
                ("joined:1", Presence::default()),
                ("joining:1", join(window(-5, 10))),
                ("leaving:1", leave(window(-5, 240))),
                ("leaving-later:1", leave(window(6, 0))),
            ]
        );
        assert_eq!(next, Some(START + 5 * SECOND));
    }

    #[test]
    fn unusable_labels_are_ignored() {
        let text = |key: &str| [(key.to_owned(), "soon".to_owned())].into();
        let hosts = vec![
            HostInfo::new("a:1", text(START_AT)),
            HostInfo::new("b:1", text(STOP_AT)),
        ];
        let (kept, next) = filter_by_time(hosts, START);
        assert_eq!((kept.len(), next), (2, None));
        assert!(kept.iter().all(|(_, p)| *p == Presence::default()));
        // Far beyond any calendar, but no overflow.
        let hosts = vec![host("a:1", &[(START_AT, Nanos::from(i64::MAX))])];
        assert!(filter_by_time(hosts, START).0.is_empty());
    }
}
