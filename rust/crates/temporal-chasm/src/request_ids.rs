//! Contents of the root's reserved request ID data node (go/chasm/request_ids.go).

use prost_types::Timestamp;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::server::api::persistence::v1::ChasmRequestIDs;

pub const NODE_NAME: &str = "__chasm_requestIDs";

fn nanos(t: &Timestamp) -> i128 {
    i128::from(t.seconds) * 1_000_000_000 + i128::from(t.nanos)
}

/// A read never sweeps expired entries. Go durations are signed nanoseconds.
pub fn has(ids: &ChasmRequestIDs, id: &str, now: Timestamp, max_age_ns: i64) -> bool {
    ids.request_ids.get(id).is_some_and(|recorded| {
        max_age_ns <= 0 || nanos(&now) - nanos(recorded) <= i128::from(max_age_ns)
    })
}

/// Mark the data node dirty only on success.
pub fn attach(
    ids: &mut ChasmRequestIDs,
    id: String,
    now: Timestamp,
    max_count: i64,
    max_age_ns: i64,
) -> Result<(), ServiceError> {
    if has(ids, &id, now, max_age_ns) {
        return Err(ServiceError::internal("request ID is already recorded"));
    }
    let entries = &mut ids.request_ids;
    entries.remove(&id);
    if let Ok(limit) = usize::try_from(max_count)
        && limit > 0
        && entries.len() >= limit
    {
        // Trim before inserting. The new ID must survive even if all times tie.
        let keep = (limit / 2).saturating_sub(1);
        let mut ordered: Vec<_> = entries.iter().map(|(k, t)| (nanos(t), k.clone())).collect();
        ordered.sort_unstable();
        for (_, key) in ordered.into_iter().take(entries.len() - keep) {
            entries.remove(&key);
        }
    }
    entries.insert(id, Timestamp { nanos: 0, ..now });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn expiration_is_strict_and_duplicate_is_atomic() {
        let mut ids = ChasmRequestIDs::default();
        let mut now = Timestamp {
            seconds: 5,
            nanos: 1,
        };
        attach(&mut ids, "x".into(), now, 1, 0).unwrap();
        assert_eq!(ids.request_ids["x"].nanos, 0);
        let before = ids.clone();
        assert!(attach(&mut ids, "x".into(), now, 1, 1).is_err());
        assert_eq!(ids, before);
        now.nanos += 1;
        assert!(!has(&ids, "x", now, 1));
        assert!(has(&ids, "x", now, -1));
        attach(&mut ids, "x".into(), now, 1, 1).unwrap();
    }

    #[test]
    #[ignore = "needs the Go node fixture from evals/chasm"]
    fn go_request_ids() {
        let mut ids = ChasmRequestIDs::default();
        for (id, seconds) in [("b", 10), ("d", 10), ("c", 10), ("e", 9), ("a", 10)] {
            let now = Timestamp {
                seconds,
                nanos: 123,
            };
            attach(&mut ids, id.into(), now, 4, 0).unwrap();
        }
        let data = std::fs::read(std::env::var_os("CHASM_IDS").unwrap()).unwrap();
        assert_eq!(ids, ChasmRequestIDs::decode(data.as_slice()).unwrap());
    }
}
