//! The flags of the Go SDK (`internal_flags.go`): changes of its behaviour that would break replay. A
//! history lists the flags that its worker used. A worker turns one on when it first gets to the code in
//! question outside of a replay.

use std::{collections::BTreeSet, sync::LazyLock};

pub(crate) const LIMIT_CHANGE_VERSION_SIZE: u32 = 1;
pub(crate) const CHILD_WORKFLOW_ERROR_EXECUTION: u32 = 2;
pub(crate) const PROTOCOL_MESSAGE_COMMAND: u32 = 3;
pub(crate) const PRIORITY_UPDATE_HANDLING: u32 = 4;
pub(crate) const BLOCKED_SELECTOR_SIGNAL_RECEIVE: u32 = 5;
const CANCEL_AWAIT_TIMER_ON_CONDITION: u32 = 6;
pub(crate) const MEMO_USER_CONVERTER: u32 = 7;
pub(crate) const NEW_CHANNEL_LOST_MESSAGES: u32 = 8;
pub(crate) const ORDERED_CHILD_CANCEL: u32 = 9;
const LAST: u32 = ORDERED_CHILD_CANCEL;

/// The flags that new histories may get.
static ALLOWED: LazyLock<BTreeSet<u32>> = LazyLock::new(|| {
    (1..=LAST)
        .filter(
            |flag| match std::env::var(format!("TEMPORAL_SDK_FLAG_{flag}")).as_deref() {
                Ok("1") => true,
                Ok("0") => false,
                _ => *flag != CANCEL_AWAIT_TIMER_ON_CONDITION,
            },
        )
        .collect()
});

pub(crate) fn is_known(flag: u32) -> bool {
    (1..=LAST).contains(&flag)
}

#[derive(Debug, Default)]
pub(crate) struct Flags {
    /// Whether the server keeps flags.
    pub supported: bool,
    current: BTreeSet<u32>,
    new: BTreeSet<u32>,
}

impl Flags {
    pub fn new(supported: bool) -> Self {
        Self {
            supported,
            ..Default::default()
        }
    }

    /// Whether the behaviour of a flag applies. `record` is false during a replay.
    pub fn try_use(&mut self, flag: u32, record: bool) -> bool {
        if self.current.contains(&flag) || self.new.contains(&flag) {
            return true;
        }
        let used = self.supported && record && ALLOWED.contains(&flag);
        if used {
            self.new.insert(flag);
        }
        used
    }

    pub fn set(&mut self, flags: impl IntoIterator<Item = u32>) {
        self.current.extend(flags);
    }

    pub fn mark_sent(&mut self) {
        self.current.append(&mut self.new);
    }

    pub fn new_flags(&self) -> Vec<u32> {
        self.new.iter().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_are_only_turned_on_outside_of_a_replay() {
        let mut flags = Flags::default();
        assert!(!flags.try_use(ORDERED_CHILD_CANCEL, true));
        flags.supported = true;
        assert!(!flags.try_use(ORDERED_CHILD_CANCEL, false));
        assert!(!flags.try_use(CANCEL_AWAIT_TIMER_ON_CONDITION, true));
        assert!(flags.try_use(ORDERED_CHILD_CANCEL, true));
        assert_eq!(flags.new_flags(), [ORDERED_CHILD_CANCEL]);
        flags.mark_sent();
        assert!(flags.new_flags().is_empty());
        assert!(flags.try_use(ORDERED_CHILD_CANCEL, false));
    }
}
