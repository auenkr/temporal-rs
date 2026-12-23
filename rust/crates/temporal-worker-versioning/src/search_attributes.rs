//! Values of the `BuildIds` search attribute.

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::common::v1::WorkerVersionStamp;

pub const PINNED_PREFIX: &str = "pinned";
pub const DELIMITER: &str = ":";
pub const ESCAPE: &str = "|";
/// Marks all unversioned workflows.
pub const UNVERSIONED: &str = "unversioned";

/// The version is `name:build`, from the override if there is one.
pub fn pinned(version: &str) -> String {
    format!("{PINNED_PREFIX}{DELIMITER}{version}")
}

pub fn assigned(build_id: &str) -> String {
    format!("assigned{DELIMITER}{build_id}")
}

pub fn versioned(build_id: &str) -> String {
    format!("versioned{DELIMITER}{build_id}")
}

pub fn unversioned(build_id: &str) -> String {
    format!("{UNVERSIONED}{DELIMITER}{build_id}")
}

pub fn is_unversioned_or_assigned(value: &str) -> bool {
    value == UNVERSIONED || value.starts_with("assigned:")
}

pub fn from_stamp(stamp: Option<&WorkerVersionStamp>) -> String {
    match stamp {
        Some(stamp) if !stamp.build_id.is_empty() => {
            if stamp.use_versioning {
                versioned(&stamp.build_id)
            } else {
                unversioned(&stamp.build_id)
            }
        }
        _ => UNVERSIONED.to_owned(),
    }
}

/// Counts workflows in visibility. A stand-in until the visibility manager is ported.
#[async_trait]
pub trait WorkflowCounter: Send + Sync {
    async fn count_workflows(
        &self,
        namespace_id: &str,
        namespace: &str,
        query: &str,
    ) -> Result<i64, ServiceError>;
}

/// A string literal the way `sqlparser` writes it.
fn sql_string(s: &str) -> String {
    let mut quoted = String::from("'");
    for c in s.chars() {
        match c {
            '\0' => quoted.push_str("\\0"),
            '\'' => quoted.push_str("\\'"),
            '"' => quoted.push_str("\\\""),
            '\u{8}' => quoted.push_str("\\b"),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            '\u{1a}' => quoted.push_str("\\Z"),
            '\\' => quoted.push_str("\\\\"),
            c => quoted.push(c),
        }
    }
    quoted.push('\'');
    quoted
}

/// Whether a workflow of the task queue ever used this build ID with versioning.
pub async fn workflows_exist_for_build_id(
    counter: &dyn WorkflowCounter,
    namespace_id: &str,
    namespace: &str,
    task_queue: &str,
    build_id: &str,
) -> Result<bool, ServiceError> {
    let query = format!(
        "TaskQueue = {} AND BuildIds = {}",
        sql_string(task_queue),
        sql_string(&versioned(build_id))
    );
    let count = counter
        .count_workflows(namespace_id, namespace, &query)
        .await?;
    Ok(count > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn value_of_a_stamp() {
        let stamp = |build_id: &str, use_versioning| WorkerVersionStamp {
            build_id: build_id.to_owned(),
            use_versioning,
        };
        assert_eq!(from_stamp(None), "unversioned");
        assert_eq!(from_stamp(Some(&stamp("", true))), "unversioned");
        assert_eq!(from_stamp(Some(&stamp("b", true))), "versioned:b");
        assert_eq!(from_stamp(Some(&stamp("b", false))), "unversioned:b");
        assert!(is_unversioned_or_assigned("unversioned"));
        assert!(is_unversioned_or_assigned(&assigned("b")));
        assert!(!is_unversioned_or_assigned("unversioned:b"));
    }

    struct Expect(&'static str, i64);

    #[async_trait]
    impl WorkflowCounter for Expect {
        async fn count_workflows(&self, _: &str, _: &str, q: &str) -> Result<i64, ServiceError> {
            assert_eq!(q, self.0);
            Ok(self.1)
        }
    }

    #[tokio::test]
    async fn queries_visibility() {
        let query = r"TaskQueue = 'it\'s' AND BuildIds = 'versioned:b'";
        for (count, want) in [(0, false), (2, true)] {
            let counter = Expect(query, count);
            let exist = workflows_exist_for_build_id(&counter, "id", "ns", "it's", "b").await;
            assert_eq!(exist, Ok(want));
        }
    }
}
