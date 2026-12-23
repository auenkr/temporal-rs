//! Names of search attributes and what they may be used for (`common/searchattribute/sadefs`).

use std::{collections::BTreeMap, sync::LazyLock};

use temporal_common::enums::GoEnum;
use temporal_proto::temporal::{
    api::{common::v1::Payload, enums::v1::IndexedValueType},
    server::api::persistence::v1::IndexSearchAttributes,
};

use crate::TypeMap;

/// Payload metadata key with the name of the type.
pub const METADATA_TYPE: &str = "type";

pub const NAMESPACE_ID: &str = "NamespaceId";
pub const WORKFLOW_ID: &str = "WorkflowId";
pub const RUN_ID: &str = "RunId";
pub const WORKFLOW_TYPE: &str = "WorkflowType";
pub const START_TIME: &str = "StartTime";
pub const EXECUTION_TIME: &str = "ExecutionTime";
pub const CLOSE_TIME: &str = "CloseTime";
pub const EXECUTION_STATUS: &str = "ExecutionStatus";
pub const TASK_QUEUE: &str = "TaskQueue";
pub const HISTORY_LENGTH: &str = "HistoryLength";
pub const EXECUTION_DURATION: &str = "ExecutionDuration";
pub const STATE_TRANSITION_COUNT: &str = "StateTransitionCount";
pub const TEMPORAL_CHANGE_VERSION: &str = "TemporalChangeVersion";
pub const BINARY_CHECKSUMS: &str = "BinaryChecksums";
pub const BATCHER_NAMESPACE: &str = "BatcherNamespace";
pub const BATCHER_USER: &str = "BatcherUser";
pub const HISTORY_SIZE_BYTES: &str = "HistorySizeBytes";
pub const PARENT_WORKFLOW_ID: &str = "ParentWorkflowId";
pub const PARENT_RUN_ID: &str = "ParentRunId";
pub const ROOT_WORKFLOW_ID: &str = "RootWorkflowId";
pub const ROOT_RUN_ID: &str = "RootRunId";
pub const TEMPORAL_NAMESPACE_DIVISION: &str = "TemporalNamespaceDivision";
// Memo, its encoding and the task key are not indexed in Elasticsearch.
pub const MEMO_ENCODING: &str = "MemoEncoding";
pub const MEMO: &str = "Memo";
pub const VISIBILITY_TASK_KEY: &str = "VisibilityTaskKey";
pub const TEMPORAL_SCHEDULED_START_TIME: &str = "TemporalScheduledStartTime";
pub const TEMPORAL_SCHEDULED_BY_ID: &str = "TemporalScheduledById";
pub const TEMPORAL_SCHEDULE_PAUSED: &str = "TemporalSchedulePaused";
/// Users cannot define search attributes that start with this.
pub const RESERVED_PREFIX: &str = "Temporal";
/// Usable in queries even where it is not defined. A custom attribute with this name wins.
pub const SCHEDULE_ID: &str = "ScheduleId";
pub const ACTIVITY_ID: &str = "ActivityId";
/// Entries are `<key>:<value>`, for example `Activity:MyType` or `Reason:ManualWorkflowPause`.
pub const TEMPORAL_PAUSE_INFO: &str = "TemporalPauseInfo";
/// Deprecated in Go in favor of the attributes about worker deployments.
pub const BUILD_IDS: &str = "BuildIds";
pub const TEMPORAL_WORKER_DEPLOYMENT_VERSION: &str = "TemporalWorkerDeploymentVersion";
pub const TEMPORAL_WORKER_DEPLOYMENT: &str = "TemporalWorkerDeployment";
pub const TEMPORAL_WORKFLOW_VERSIONING_BEHAVIOR: &str = "TemporalWorkflowVersioningBehavior";
/// Entries are `<deployment name>:<build ID>`.
pub const TEMPORAL_USED_WORKER_DEPLOYMENT_VERSIONS: &str = "TemporalUsedWorkerDeploymentVersions";
/// Entries are `category=<category> cause=<cause>`.
pub const TEMPORAL_REPORTED_PROBLEMS: &str = "TemporalReportedProblems";
pub const TEMPORAL_EXTERNAL_PAYLOAD_COUNT: &str = "TemporalExternalPayloadCount";
pub const TEMPORAL_EXTERNAL_PAYLOAD_SIZE_BYTES: &str = "TemporalExternalPayloadSizeBytes";

fn to_type_map(types: &[(&str, IndexedValueType)]) -> TypeMap {
    types
        .iter()
        .map(|(name, t)| ((*name).to_owned(), *t))
        .collect()
}

static SYSTEM: LazyLock<TypeMap> = LazyLock::new(|| {
    to_type_map(&[
        (WORKFLOW_ID, IndexedValueType::Keyword),
        (RUN_ID, IndexedValueType::Keyword),
        (WORKFLOW_TYPE, IndexedValueType::Keyword),
        (START_TIME, IndexedValueType::Datetime),
        (EXECUTION_TIME, IndexedValueType::Datetime),
        (CLOSE_TIME, IndexedValueType::Datetime),
        (EXECUTION_STATUS, IndexedValueType::Keyword),
        (TASK_QUEUE, IndexedValueType::Keyword),
        (HISTORY_LENGTH, IndexedValueType::Int),
        (EXECUTION_DURATION, IndexedValueType::Int),
        (STATE_TRANSITION_COUNT, IndexedValueType::Int),
        (HISTORY_SIZE_BYTES, IndexedValueType::Int),
        (PARENT_WORKFLOW_ID, IndexedValueType::Keyword),
        (PARENT_RUN_ID, IndexedValueType::Keyword),
        (ROOT_WORKFLOW_ID, IndexedValueType::Keyword),
        (ROOT_RUN_ID, IndexedValueType::Keyword),
    ])
});

static PREDEFINED: LazyLock<TypeMap> = LazyLock::new(|| {
    to_type_map(&[
        (TEMPORAL_CHANGE_VERSION, IndexedValueType::KeywordList),
        (BINARY_CHECKSUMS, IndexedValueType::KeywordList),
        (BUILD_IDS, IndexedValueType::KeywordList),
        (BATCHER_NAMESPACE, IndexedValueType::Keyword),
        (BATCHER_USER, IndexedValueType::Keyword),
        (TEMPORAL_SCHEDULED_START_TIME, IndexedValueType::Datetime),
        (TEMPORAL_SCHEDULED_BY_ID, IndexedValueType::Keyword),
        (TEMPORAL_SCHEDULE_PAUSED, IndexedValueType::Bool),
        (TEMPORAL_NAMESPACE_DIVISION, IndexedValueType::Keyword),
        (TEMPORAL_PAUSE_INFO, IndexedValueType::KeywordList),
        (TEMPORAL_REPORTED_PROBLEMS, IndexedValueType::KeywordList),
        (
            TEMPORAL_WORKER_DEPLOYMENT_VERSION,
            IndexedValueType::Keyword,
        ),
        (
            TEMPORAL_WORKFLOW_VERSIONING_BEHAVIOR,
            IndexedValueType::Keyword,
        ),
        (TEMPORAL_WORKER_DEPLOYMENT, IndexedValueType::Keyword),
        (
            TEMPORAL_USED_WORKER_DEPLOYMENT_VERSIONS,
            IndexedValueType::KeywordList,
        ),
        (TEMPORAL_EXTERNAL_PAYLOAD_COUNT, IndexedValueType::Int),
        (TEMPORAL_EXTERNAL_PAYLOAD_SIZE_BYTES, IndexedValueType::Int),
    ])
});

static PREDEFINED_ALLOWED: LazyLock<TypeMap> = LazyLock::new(|| {
    to_type_map(&[
        (TEMPORAL_CHANGE_VERSION, IndexedValueType::KeywordList),
        (BINARY_CHECKSUMS, IndexedValueType::KeywordList),
        (BUILD_IDS, IndexedValueType::KeywordList),
        (BATCHER_NAMESPACE, IndexedValueType::Keyword),
        (BATCHER_USER, IndexedValueType::Keyword),
        (TEMPORAL_SCHEDULED_START_TIME, IndexedValueType::Datetime),
        (TEMPORAL_SCHEDULED_BY_ID, IndexedValueType::Keyword),
        (TEMPORAL_SCHEDULE_PAUSED, IndexedValueType::Bool),
        (TEMPORAL_NAMESPACE_DIVISION, IndexedValueType::Keyword),
        (TEMPORAL_PAUSE_INFO, IndexedValueType::KeywordList),
        (TEMPORAL_REPORTED_PROBLEMS, IndexedValueType::KeywordList),
    ])
});

const RESERVED: [&str; 4] = [NAMESPACE_ID, MEMO_ENCODING, MEMO, VISIBILITY_TASK_KEY];

const CHASM_SYSTEM: [&str; 7] = [
    WORKFLOW_ID,
    RUN_ID,
    START_TIME,
    CLOSE_TIME,
    HISTORY_LENGTH,
    HISTORY_SIZE_BYTES,
    STATE_TRANSITION_COUNT,
];

const CHASM_OVERRIDABLE_SYSTEM: [&str; 7] = [
    WORKFLOW_TYPE,
    EXECUTION_TIME,
    TASK_QUEUE,
    PARENT_WORKFLOW_ID,
    PARENT_RUN_ID,
    ROOT_WORKFLOW_ID,
    ROOT_RUN_ID,
];

const SQL_COLUMNS: [(&str, &str); 19] = [
    (NAMESPACE_ID, "namespace_id"),
    (WORKFLOW_ID, "workflow_id"),
    (RUN_ID, "run_id"),
    (WORKFLOW_TYPE, "workflow_type_name"),
    (START_TIME, "start_time"),
    (EXECUTION_TIME, "execution_time"),
    (CLOSE_TIME, "close_time"),
    (EXECUTION_STATUS, "status"),
    (TASK_QUEUE, "task_queue"),
    (HISTORY_LENGTH, "history_length"),
    (HISTORY_SIZE_BYTES, "history_size_bytes"),
    (EXECUTION_DURATION, "execution_duration"),
    (STATE_TRANSITION_COUNT, "state_transition_count"),
    (MEMO, "memo"),
    (MEMO_ENCODING, "encoding"),
    (PARENT_WORKFLOW_ID, "parent_workflow_id"),
    (PARENT_RUN_ID, "parent_run_id"),
    (ROOT_WORKFLOW_ID, "root_workflow_id"),
    (ROOT_RUN_ID, "root_run_id"),
];

/// How many fields of each type exist in a visibility database by default.
const DEFAULT_FIELD_COUNTS: [(IndexedValueType, usize); 7] = [
    (IndexedValueType::Bool, 3),
    (IndexedValueType::Int, 3),
    (IndexedValueType::Double, 3),
    (IndexedValueType::Datetime, 3),
    (IndexedValueType::Keyword, 10),
    (IndexedValueType::KeywordList, 3),
    (IndexedValueType::Text, 3),
];

/// Attributes that the server stores as separate fields of an execution.
pub fn system() -> &'static TypeMap {
    &SYSTEM
}

/// Attributes that the server defines and that are stored together with custom ones.
pub fn predefined() -> &'static TypeMap {
    &PREDEFINED
}

/// The predefined attributes that users may set, for backward compatibility.
pub fn predefined_allowed() -> &'static TypeMap {
    &PREDEFINED_ALLOWED
}

/// Field names that are neither system nor predefined attributes but cannot be used either.
pub fn reserved() -> &'static [&'static str] {
    &RESERVED
}

/// System attributes whose column a CHASM component may fill with its own value.
pub fn chasm_overridable_system() -> &'static [&'static str] {
    &CHASM_OVERRIDABLE_SYSTEM
}

pub fn is_system(name: &str) -> bool {
    SYSTEM.contains_key(name)
}

/// Whether users cannot define a search attribute with this name.
pub fn is_reserved(name: &str) -> bool {
    !is_mappable(name) || RESERVED.contains(&name) || name.starts_with(RESERVED_PREFIX)
}

/// Whether the name can have an alias, which is the case for attributes that users define.
pub fn is_mappable(name: &str) -> bool {
    !SYSTEM.contains_key(name) && !PREDEFINED.contains_key(name)
}

/// Whether CHASM manages this system attribute, so that components cannot use it as an alias.
pub fn is_chasm_system(name: &str) -> bool {
    CHASM_SYSTEM.contains(&name)
}

/// See [`chasm_overridable_system`].
pub fn is_chasm_overridable_system(name: &str) -> bool {
    CHASM_OVERRIDABLE_SYSTEM.contains(&name)
}

/// The SQL column of a system or reserved attribute. Other names are returned as they are.
pub fn sql_column(name: &str) -> &str {
    SQL_COLUMNS
        .iter()
        .find(|(attribute, _)| *attribute == name)
        .map_or(name, |(_, column)| column)
}

/// The preallocated fields of a visibility database, such as `Keyword01`. `counts` replaces the
/// default number of fields per type.
pub fn db_index_search_attributes(
    counts: &BTreeMap<IndexedValueType, usize>,
) -> IndexSearchAttributes {
    let mut custom_search_attributes = BTreeMap::new();
    for (value_type, default_count) in DEFAULT_FIELD_COUNTS {
        let count = counts.get(&value_type).copied().unwrap_or(default_count);
        for i in 1..=count {
            let name = format!("{}{i:02}", value_type.go_name());
            custom_search_attributes.insert(name, value_type.into());
        }
    }
    IndexSearchAttributes {
        custom_search_attributes,
    }
}

/// Splits `Keyword01` into `Keyword` and checks that the number is between 01 and 99.
fn without_field_number(name: &str) -> Option<&str> {
    let (kind, number) = name.split_at_checked(name.len().checked_sub(2)?)?;
    (number.bytes().all(|b| b.is_ascii_digit()) && number != "00").then_some(kind)
}

/// Whether the name is a preallocated field of this type, such as `Keyword01`.
pub fn is_preallocated_field(name: &str, value_type: IndexedValueType) -> bool {
    value_type != IndexedValueType::Unspecified
        && without_field_number(name).is_some_and(|kind| kind == value_type.go_name())
}

pub fn is_preallocated_field_of_any_type(name: &str) -> bool {
    DEFAULT_FIELD_COUNTS
        .iter()
        .any(|(value_type, _)| is_preallocated_field(name, *value_type))
}

/// Whether the name is a field for CHASM components, such as `TemporalKeyword01`.
pub fn is_chasm_search_attribute(name: &str) -> bool {
    name.strip_prefix(RESERVED_PREFIX)
        .and_then(without_field_number)
        .is_some_and(|kind| {
            matches!(
                kind,
                "Bool"
                    | "Datetime"
                    | "Int"
                    | "Double"
                    | "Text"
                    | "Keyword"
                    | "LowCardinalityKeyword"
                    | "KeywordList"
            )
        })
}

/// Makes a query match all namespace divisions. Queries that do not mention
/// [`TEMPORAL_NAMESPACE_DIVISION`] match only the default one.
pub fn query_with_any_namespace_division(query: &str) -> String {
    const ANY: &str = "TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL";
    if query.trim().is_empty() {
        ANY.to_owned()
    } else {
        format!("({query}) AND ({ANY})")
    }
}

/// The type in the metadata, `Unspecified` if there is none or if it is unknown.
pub fn metadata_type(payload: &Payload) -> IndexedValueType {
    payload
        .metadata
        .get(METADATA_TYPE)
        .and_then(|name| std::str::from_utf8(name).ok())
        .and_then(|name| IndexedValueType::parse_go_name(name).ok())
        .unwrap_or_default()
}

/// Does nothing for `Unspecified`.
pub fn set_metadata_type(payload: &mut Payload, value_type: IndexedValueType) {
    if value_type != IndexedValueType::Unspecified {
        payload
            .metadata
            .insert(METADATA_TYPE.to_owned(), value_type.go_name().into());
    }
}

/// The cases of `constants_test.go`. The names and maps are compared with Go in
/// `tests/go_compat.rs`.
#[cfg(test)]
mod tests {
    use IndexedValueType as Type;

    use super::*;

    #[test]
    fn preallocates_fields() {
        let names = |counts: &[(Type, usize)]| -> Vec<String> {
            let counts = counts.iter().copied().collect();
            let attributes = db_index_search_attributes(&counts).custom_search_attributes;
            for (name, value_type) in &attributes {
                let value_type = Type::try_from(*value_type).unwrap();
                assert!(is_preallocated_field(name, value_type), "{name}");
            }
            attributes.into_keys().collect()
        };
        let default = names(&[]);
        assert_eq!(default.len(), 28);
        assert!(default.contains(&"Keyword10".to_owned()));
        assert_eq!(
            names(&[
                (Type::Datetime, 1),
                (Type::Double, 2),
                (Type::Int, 0),
                (Type::Keyword, 0),
                (Type::KeywordList, 0),
                (Type::Text, 0),
            ]),
            [
                "Bool01",
                "Bool02",
                "Bool03",
                "Datetime01",
                "Double01",
                "Double02"
            ]
        );
    }

    #[test]
    fn system_attributes_have_columns() {
        for name in system().keys() {
            assert_ne!(sql_column(name), name);
        }
        assert_eq!(sql_column(NAMESPACE_ID), "namespace_id");
        assert_eq!(sql_column("Keyword01"), "Keyword01");
    }

    #[test]
    fn recognizes_preallocated_fields() {
        for (name, value_type, expected) in [
            ("Keyword00", Type::Keyword, false),
            ("Int00", Type::Int, false),
            ("Int100", Type::Int, false),
            ("Int01", Type::Keyword, false),
            ("Unspecified01", Type::Unspecified, false),
            ("Int1é", Type::Int, false),
            ("é", Type::Int, false),
            ("", Type::Int, false),
            ("Int01", Type::Int, true),
            ("Int10", Type::Int, true),
            ("Double45", Type::Double, true),
            ("KeywordList45", Type::KeywordList, true),
        ] {
            assert_eq!(is_preallocated_field(name, value_type), expected, "{name}");
        }
        for name in ["Keyword01", "Keyword99", "KeywordList03", "Datetime10"] {
            assert!(is_preallocated_field_of_any_type(name), "{name}");
        }
        for name in ["Keyword1", "keyword01", "TemporalKeyword01", "Float01"] {
            assert!(!is_preallocated_field_of_any_type(name), "{name}");
        }
    }

    #[test]
    fn queries_all_divisions() {
        let any = query_with_any_namespace_division(" ");
        assert!(any.starts_with("TemporalNamespaceDivision IS NULL OR "));
        assert_eq!(
            query_with_any_namespace_division("a = 1"),
            format!("(a = 1) AND ({any})")
        );
    }
}
