//! Priority and fairness (`common/priorities`).

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::common::v1::Priority;

const FAIRNESS_KEY_MAX_LENGTH: usize = 64;

/// Fills the fields that are not set in `overriding` with those of `base`.
pub fn merge(base: Option<&Priority>, overriding: Option<&Priority>) -> Option<Priority> {
    let (Some(base), Some(overriding)) = (base, overriding) else {
        return overriding.or(base).cloned();
    };
    let mut merged = overriding.clone();
    if merged.priority_key == 0 {
        merged.priority_key = base.priority_key;
    }
    if merged.fairness_key.is_empty() {
        merged.fairness_key.clone_from(&base.fairness_key);
    }
    if merged.fairness_weight == 0.0 {
        merged.fairness_weight = base.fairness_weight;
    }
    Some(merged)
}

pub fn validate_fairness_key(key: &str) -> Result<(), ServiceError> {
    if key.len() > FAIRNESS_KEY_MAX_LENGTH {
        return Err(ServiceError::invalid_argument(
            "fairness key length exceeds limit",
        ));
    }
    Ok(())
}

fn invalid_weight() -> ServiceError {
    ServiceError::invalid_argument("must be greater than zero")
}

pub fn validate_fairness_weight(weight: f32) -> Result<(), ServiceError> {
    if weight <= 0.0 {
        return Err(invalid_weight());
    }
    Ok(())
}

/// Unlike [`validate_fairness_weight`], accepts a weight of zero, which means that it is not set.
pub fn validate(priority: Option<&Priority>) -> Result<(), ServiceError> {
    let Some(priority) = priority else {
        return Ok(());
    };
    if priority.priority_key < 0 {
        return Err(ServiceError::invalid_argument(
            "priority key can't be negative",
        ));
    }
    validate_fairness_key(&priority.fairness_key)?;
    if priority.fairness_weight < 0.0 {
        return Err(invalid_weight());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn priority(priority_key: i32, fairness_key: &str, fairness_weight: f32) -> Priority {
        Priority {
            priority_key,
            fairness_key: fairness_key.into(),
            fairness_weight,
        }
    }

    #[test]
    fn merges_field_by_field() {
        let default = Priority::default();
        assert_eq!(merge(None, None), None);
        assert_eq!(merge(Some(&default), None), Some(default.clone()));
        assert_eq!(merge(None, Some(&default)), Some(default.clone()));
        for set in [
            priority(5, "", 0.0),
            priority(0, "one", 0.0),
            priority(0, "", 3.0),
        ] {
            assert_eq!(merge(Some(&default), Some(&set)).as_ref(), Some(&set));
            assert_eq!(merge(Some(&set), Some(&default)).as_ref(), Some(&set));
        }
        let merged = merge(
            Some(&priority(1, "base", 1.0)),
            Some(&priority(2, "", 3.0)),
        );
        assert_eq!(merged, Some(priority(2, "base", 3.0)));
    }

    #[test]
    fn validates_each_field() {
        let check = |p: Priority| validate(Some(&p)).map_err(|e| e.message().to_owned());
        for valid in [
            Priority::default(),
            priority(5, "", 0.0),
            priority(0, "abcdefg", 0.0),
            priority(0, "", 0.1),
            priority(0, "", 1e10),
        ] {
            assert_eq!(check(valid), Ok(()));
        }
        for (invalid, message) in [
            (priority(-5, "", 0.0), "priority key can't be negative"),
            (
                priority(0, &"abcdefg".repeat(10), 0.0),
                "fairness key length exceeds limit",
            ),
            (priority(0, "", -3.0), "must be greater than zero"),
        ] {
            assert_eq!(check(invalid), Err(message.into()));
        }
        validate(None).unwrap();
        validate_fairness_weight(0.0).unwrap_err();
    }
}
