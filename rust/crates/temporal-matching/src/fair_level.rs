//! The order in which the fairness backlog dispatches tasks.

use std::fmt;

use temporal_proto::temporal::server::api::persistence::v1::AllocatedTaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::FairLevel as FairLevelProto;

/// A pass, which is assigned so that ordering by it is fair, and a unique task ID.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FairLevel {
    // The derived ordering compares the fields in this order.
    pub pass: i64,
    pub id: i64,
}

impl FairLevel {
    /// Higher than any real level: a trim point meaning that nothing is trimmed.
    pub const MAX: Self = Self {
        pass: i64::MAX,
        id: i64::MAX,
    };

    pub const fn new(pass: i64, id: i64) -> Self {
        Self { pass, id }
    }

    /// The next highest level. The ID wraps, as in Go.
    pub fn next(self) -> Self {
        Self::new(self.pass, self.id.wrapping_add(1))
    }

    pub fn of_task(task: &AllocatedTaskInfo) -> Self {
        Self::new(task.task_pass, task.task_id)
    }

    pub fn from_proto(level: Option<&FairLevelProto>) -> Self {
        level.map_or_else(Self::default, |l| Self::new(l.task_pass, l.task_id))
    }

    /// The zero level is stored as an absent message.
    pub fn to_proto(self) -> Option<FairLevelProto> {
        (self != Self::default()).then_some(FairLevelProto {
            task_pass: self.pass,
            task_id: self.id,
        })
    }
}

impl fmt::Display for FairLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{},{}>", self.pass, self.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn l(pass: i64, id: i64) -> FairLevel {
        FairLevel::new(pass, id)
    }

    #[test]
    fn less() {
        assert!(l(10, 100) < l(10, 105));
        assert!(l(10, 100) >= l(10, 100));
        assert!(l(10, 100) < l(11, 100));
        assert!(l(10, 100) > l(5, 105));
    }

    #[test]
    fn sorts_by_pass_then_id() {
        let mut levels = [l(10, 105), l(10, 100), l(11, 100), l(5, 105)];
        levels.sort();
        assert_eq!(levels, [l(5, 105), l(10, 100), l(10, 105), l(11, 100)]);
    }

    #[test]
    fn max() {
        assert_eq!(l(10, 100).max(l(10, 105)), l(10, 105));
        assert_eq!(l(10, 100).max(l(10, 100)), l(10, 100));
        assert_eq!(l(10, 100).max(l(11, 100)), l(11, 100));
        assert_eq!(l(10, 100).max(l(5, 105)), l(10, 100));
    }

    #[test]
    fn proto_round_trip() {
        assert_eq!(l(0, 0).to_proto(), None);
        assert_eq!(FairLevel::from_proto(None), l(0, 0));
        assert_eq!(FairLevel::from_proto(l(3, 4).to_proto().as_ref()), l(3, 4));
    }
}
