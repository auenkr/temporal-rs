//! Storage used by an execution over time, for billing (`storage_usage.go`).

use temporal_proto::temporal::server::api::persistence::v1::StorageUsage;

use crate::time::{Time, is_zero};

/// Usage between two transactions. `last` is zero if there was no earlier transaction.
pub fn delta(mutable_state_bytes: i64, history_bytes: i64, last: Time, now: Time) -> StorageUsage {
    if is_zero(last) || now <= last {
        return StorageUsage::default();
    }
    // Go's `Duration.Seconds`: whole seconds and the rest are converted separately, which decides
    // the rounding. Durations are limited to 64-bit nanoseconds.
    let nanos = (now - last).num_nanoseconds().unwrap_or(i64::MAX);
    let seconds = (nanos / 1_000_000_000) as f64 + (nanos % 1_000_000_000) as f64 / 1e9;
    StorageUsage {
        mutable_state_byte_seconds: (mutable_state_bytes as f64 * seconds) as i64,
        history_byte_seconds: (history_bytes as f64 * seconds) as i64,
    }
}

pub fn add(usage: Option<&StorageUsage>, delta: &StorageUsage) -> StorageUsage {
    let usage = usage.copied().unwrap_or_default();
    StorageUsage {
        mutable_state_byte_seconds: usage.mutable_state_byte_seconds
            + delta.mutable_state_byte_seconds,
        history_byte_seconds: usage.history_byte_seconds + delta.history_byte_seconds,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::ZERO;
    use chrono::{TimeDelta, TimeZone, Utc};

    fn usage(mutable_state: i64, history: i64) -> StorageUsage {
        StorageUsage {
            mutable_state_byte_seconds: mutable_state,
            history_byte_seconds: history,
        }
    }

    #[test]
    fn deltas() {
        let base = Utc.with_ymd_and_hms(2026, 10, 26, 0, 0, 0).unwrap();
        let after = |millis| base + TimeDelta::milliseconds(millis);
        assert_eq!(delta(1000, 5000, ZERO, base), usage(0, 0));
        assert_eq!(
            delta(1000, 5000, base, after(10_000)),
            usage(10_000, 50_000)
        );
        assert_eq!(delta(1000, 0, base, after(1500)), usage(1500, 0));
        assert_eq!(delta(1000, 5000, base, after(-5000)), usage(0, 0));
        assert_eq!(delta(0, 0, base, after(3_600_000)), usage(0, 0));
    }

    #[test]
    fn sums() {
        assert_eq!(add(None, &usage(1, 2)), usage(1, 2));
        assert_eq!(
            add(Some(&usage(100, 200)), &usage(1500, 0)),
            usage(1600, 200)
        );
    }
}
