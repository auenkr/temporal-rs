use crate::time::{Time, add, time_value};
use prost_types::Timestamp;
use temporal_common::go::Duration;
use tonic::metadata::MetadataMap;

/// Resolve grpc-timeout at receipt, before waiting for the shard or workflow lock.
pub(crate) fn deadline(headers: &MetadataMap, now: Time) -> Option<Time> {
    let value = headers.get("grpc-timeout")?.to_str().ok()?;
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: i64 = digits.parse().ok()?;
    let unit = match unit {
        "H" => Duration::HOUR,
        "M" => Duration::MINUTE,
        "S" => Duration::SECOND,
        "m" => Duration::MILLISECOND,
        "u" => Duration::MICROSECOND,
        "n" => Duration::NANOSECOND,
        _ => return None,
    };
    let timeout = Duration::from_nanos(unit.as_nanos().saturating_mul(count));
    Some(add(now, timeout))
}

/// How long the caller still waits. Zero if it has given up.
pub(crate) fn remaining(deadline: Option<Time>, now: Time) -> Option<std::time::Duration> {
    deadline.map(|end| (end - now).to_std().unwrap_or_default())
}

/// Execution time is start time plus first workflow task backoff, including retries and cron.
pub(crate) fn can_wait(execution: Option<&Timestamp>, deadline: Option<Time>) -> bool {
    deadline.is_some_and(|end| time_value(execution) <= end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::{EPOCH, to_proto_timestamp};

    #[test]
    fn query_may_wait_until_the_exact_first_task_time() {
        let mut headers = MetadataMap::new();
        let start = to_proto_timestamp(add(EPOCH, Duration::SECOND));
        assert!(!can_wait(Some(&start), deadline(&headers, EPOCH)));
        headers.insert("grpc-timeout", "999m".parse().unwrap());
        assert!(!can_wait(Some(&start), deadline(&headers, EPOCH)));
        headers.insert("grpc-timeout", "1S".parse().unwrap());
        assert!(can_wait(Some(&start), deadline(&headers, EPOCH)));
        headers.insert("grpc-timeout", "123456789S".parse().unwrap());
        assert_eq!(deadline(&headers, EPOCH), None);
        assert_eq!(remaining(None, EPOCH), None);
        let end = add(EPOCH, Duration::SECOND);
        let second = std::time::Duration::from_secs(1);
        assert_eq!(remaining(Some(end), EPOCH), Some(second));
        assert_eq!(remaining(Some(EPOCH), end), Some(Default::default()));
    }
}
