//! Weights and starting passes of fairness keys. Port of `fairness_util.go`.

use std::collections::BTreeMap;
use std::hash::BuildHasher;

use temporal_proto::temporal::api::common::v1::Priority;

use crate::error::{Error, Result};

/// `MIN_WEIGHT * STRIDE_FACTOR` must be at least 1.
pub const STRIDE_FACTOR: i64 = 1000;
pub const MIN_WEIGHT: f32 = 0.001;

pub type WeightOverrides = BTreeMap<String, f32>;

pub fn effective_weight(overrides: &WeightOverrides, priority: Option<&Priority>) -> f32 {
    let key = priority.map_or("", |p| p.fairness_key.as_str());
    let weight = overrides
        .get(key)
        .copied()
        .unwrap_or_else(|| priority.map_or(0.0, |p| p.fairness_weight));
    // Zero means the default weight; a negative one makes no sense and is treated the same.
    if weight <= 0.0 {
        1.0
    } else if weight < MIN_WEIGHT {
        MIN_WEIGHT
    } else {
        // This keeps NaN, as Go does, for which the stride is 1.
        weight
    }
}

/// How far the pass of a key moves for each of its tasks.
pub fn stride(weight: f32) -> i64 {
    ((STRIDE_FACTOR as f32 / weight) as i64).max(1)
}

/// Spreads the first pass of a new key over its first stride.
///
/// Otherwise keys with a low weight would all start at the ack level after the counters are lost,
/// and block keys with a higher weight. Established keys are not affected, because their next pass
/// is higher than any result of this.
pub fn dither_pass(hasher: &impl BuildHasher, key: &str, base: i64, inc: i64) -> i64 {
    base.wrapping_add((hasher.hash_one(key) % inc.max(1) as u64) as i64)
}

/// Applies changes to the overrides. The caller has checked that `set` and `unset` are disjoint.
pub fn merge_weight_overrides(
    existing: &WeightOverrides,
    set: &WeightOverrides,
    unset: &[String],
    max_overrides: usize,
) -> Result<WeightOverrides> {
    if existing.is_empty() {
        return Ok(set.clone());
    }
    let mut merged = existing.clone();
    for key in unset {
        merged.remove(key);
    }
    merged.extend(set.iter().map(|(key, weight)| (key.clone(), *weight)));
    if merged.len() > max_overrides {
        return Err(Error::invalid_argument(
            "fairness weight overrides update rejected: exceeding maximum key size",
        ));
    }
    Ok(merged)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::counter::{Counter, MapCounter};
    use crate::error::ErrorKind;
    use std::collections::HashSet;
    use std::hash::RandomState;

    fn w<const N: usize>(entries: [(&str, f32); N]) -> WeightOverrides {
        entries.map(|(k, v)| (k.to_owned(), v)).into()
    }

    fn keys<const N: usize>(keys: [&str; N]) -> Vec<String> {
        keys.map(str::to_owned).to_vec()
    }

    #[test]
    fn effective_weights() {
        let priority = |key: &str, weight| Priority {
            fairness_key: key.into(),
            fairness_weight: weight,
            ..Default::default()
        };
        let overrides = w([("a", 5.0)]);
        assert_eq!(effective_weight(&overrides, None), 1.0);
        assert_eq!(effective_weight(&overrides, Some(&priority("a", 2.0))), 5.0);
        assert_eq!(effective_weight(&overrides, Some(&priority("b", 2.0))), 2.0);
        assert_eq!(
            effective_weight(&overrides, Some(&priority("b", -2.0))),
            1.0
        );
        assert_eq!(
            effective_weight(&overrides, Some(&priority("b", 1e-9))),
            MIN_WEIGHT
        );
        assert_eq!(stride(1.0), 1000);
        assert_eq!(stride(1e9), 1);
        let nan = effective_weight(&overrides, Some(&priority("b", f32::NAN)));
        assert!(nan.is_nan());
        assert_eq!(stride(nan), 1);
    }

    #[test]
    fn merge_applies_upserts_and_deletes() {
        let merged = merge_weight_overrides(
            &w([("a", 1.0), ("b", 2.0)]),
            &w([("a", 3.0), ("c", 4.0)]),
            &keys(["b", "x"]),
            10,
        );
        assert_eq!(merged, Ok(w([("a", 3.0), ("c", 4.0)])));
    }

    #[test]
    fn merge_without_changes() {
        let existing = w([("a", 1.2), ("b", 3.4)]);
        for (set, unset) in [
            (w([]), vec![]),
            (w([]), keys(["does-not-exist"])),
            (w([("a", 1.2)]), vec![]),
        ] {
            let merged = merge_weight_overrides(&existing, &set, &unset, 2);
            assert_eq!(merged.as_ref(), Ok(&existing));
        }
    }

    #[test]
    fn merge_into_nothing_returns_the_set() {
        let set = w([("a", 1.2), ("b", 3.4)]);
        assert_eq!(merge_weight_overrides(&w([]), &set, &[], 10), Ok(set));
    }

    #[test]
    fn merge_enforces_the_limit_after_deletes() {
        let set = w([("a", 3.0), ("c", 4.0)]);
        let error = merge_weight_overrides(&w([("e", 1.0), ("b", 2.0)]), &set, &keys(["b"]), 2);
        assert_eq!(error.unwrap_err().kind(), &ErrorKind::InvalidArgument);
        let merged = merge_weight_overrides(
            &w([("a", 1.0), ("b", 2.0)]),
            &w([("c", 5.0)]),
            &keys(["b"]),
            2,
        );
        assert_eq!(merged, Ok(w([("a", 1.0), ("c", 5.0)])));
    }

    const BASE: i64 = 1_000_000;
    const INC: i64 = 2000;

    #[test]
    fn dither_spreads_keys_over_the_first_stride() {
        let hasher = RandomState::new();
        let mut buckets = HashSet::new();
        for i in 0..10_000 {
            let key = format!("spread-{i}");
            let pass = dither_pass(&hasher, &key, BASE, INC);
            assert!((BASE..BASE + INC).contains(&pass));
            assert_eq!(pass, dither_pass(&hasher, &key, BASE, INC));
            buckets.insert((pass - BASE) / 100);
        }
        assert!(buckets.len() > 10);
        assert_eq!(dither_pass(&hasher, "anything", BASE, 1), BASE);
    }

    #[test]
    fn dither_leaves_established_keys_alone() {
        let hasher = RandomState::new();
        let mut counter = MapCounter::new(100);
        let base = dither_pass(&hasher, "established", BASE, INC);
        let first = counter.get_pass("established", base, INC);
        assert!((BASE..BASE + INC).contains(&first));
        assert_eq!(counter.get_pass("established", base, INC), first + INC);
    }
}
