use temporal_common::farm;
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_searchattribute::{Mapper, NameTypeMap, TypeMap, sadefs};

use super::error::{Error, INVALID_SEARCH_ATTRIBUTE, Result};

/// Means workflows, or records from before there were archetypes.
pub const UNSPECIFIED_ARCHETYPE_ID: u32 = 0;

/// The ID of the CHASM scheduler, which shares its ID space with workflows.
pub fn scheduler_archetype_id() -> u32 {
    farm::fingerprint32(b"scheduler.scheduler")
}

/// The search attributes of a CHASM component (`chasm.VisibilitySearchAttributesMapper`).
/// `None` means that there is no such name.
pub trait ChasmMapper: Send + Sync {
    fn field(&self, alias: &str) -> Option<String>;
    fn alias(&self, field: &str) -> Option<String>;
    /// The types by field name.
    fn type_map(&self) -> &TypeMap;
    /// System fields that the component fills with its own values.
    fn overridden_system_fields(&self) -> &TypeMap;
}

/// Finds the field and type of a name in a query. Custom search attributes come first, then those
/// of the CHASM component, then system and predefined ones, with or without the prefix `Temporal`.
pub fn resolve_alias(
    alias: &str,
    namespace: &str,
    mapper: Option<&dyn Mapper>,
    types: &NameTypeMap,
    chasm_mapper: Option<&dyn ChasmMapper>,
    archetype_id: u32,
) -> Result<(String, IndexedValueType)> {
    if sadefs::is_mappable(alias)
        && let Some(field) = mapper.and_then(|m| m.field_name(alias, namespace).ok())
        && let Ok(value_type) = types.get_type(&field)
    {
        return Ok((field, value_type));
    }
    if let Some(chasm) = chasm_mapper
        && let Some(field) = chasm.field(alias)
        && let Some(value_type) = chasm.type_map().get(&field)
    {
        return Ok((field, *value_type));
    }
    if let Ok(value_type) = types.get_type(alias) {
        return Ok((alias.to_owned(), value_type));
    }

    let without_prefix = alias.strip_prefix(sadefs::RESERVED_PREFIX);
    let field = if without_prefix.unwrap_or(alias) == sadefs::SCHEDULE_ID {
        sadefs::WORKFLOW_ID.to_owned()
    } else if archetype_id == scheduler_archetype_id() && alias == "TemporalSystemExecutionStatus" {
        // Lets one query find schedulers that are workflows and those that are CHASM components.
        sadefs::EXECUTION_STATUS.to_owned()
    } else if let Some(name) = without_prefix {
        name.to_owned()
    } else {
        format!("{}{alias}", sadefs::RESERVED_PREFIX)
    };
    match types.get_type(&field) {
        Ok(value_type) => Ok((field, value_type)),
        Err(_) => Err(Error::Converter(format!(
            "{INVALID_SEARCH_ATTRIBUTE}: {alias}"
        ))),
    }
}

/// The cases of `resolve_test.go`.
#[cfg(test)]
mod tests {
    use IndexedValueType::{Bool, Datetime, Int, Keyword, KeywordList};
    use temporal_common::error::ServiceError;
    use temporal_searchattribute::{
        NoopMapper,
        testing::{TestMapper, name_type_map},
    };

    use super::*;

    /// Knows all names, and has the same field for each.
    struct MapAll;

    impl Mapper for MapAll {
        fn alias(&self, field: &str, _: &str) -> std::result::Result<String, ServiceError> {
            Ok(field.to_owned())
        }
        fn field_name(&self, _: &str, _: &str) -> std::result::Result<String, ServiceError> {
            Ok("Int01".into())
        }
    }

    struct TestChasm(Vec<(&'static str, &'static str)>, TypeMap);

    impl ChasmMapper for TestChasm {
        fn field(&self, alias: &str) -> Option<String> {
            let found = self.0.iter().find(|(_, a)| *a == alias);
            found.map(|(field, _)| (*field).to_owned())
        }
        fn alias(&self, field: &str) -> Option<String> {
            let found = self.0.iter().find(|(f, _)| *f == field);
            found.map(|(_, alias)| (*alias).to_owned())
        }
        fn type_map(&self) -> &TypeMap {
            &self.1
        }
        fn overridden_system_fields(&self) -> &TypeMap {
            unreachable!()
        }
    }

    fn check(
        alias: &str,
        mapper: Option<&dyn Mapper>,
        chasm: Option<&dyn ChasmMapper>,
        archetype_id: u32,
        expected: Option<(&str, IndexedValueType)>,
    ) {
        let types = name_type_map();
        let found = resolve_alias(alias, "test-namespace", mapper, &types, chasm, archetype_id);
        match expected {
            Some((field, value_type)) => {
                assert_eq!(found.unwrap(), (field.to_owned(), value_type), "{alias}");
            }
            None => assert_eq!(
                found.unwrap_err().to_string(),
                format!("invalid search attribute: {alias}")
            ),
        }
    }

    #[test]
    fn finds_fields() {
        let test = TestMapper::default();
        let schedule = TestMapper {
            with_custom_schedule_id: true,
            ..TestMapper::default()
        };
        for (mapper, alias, expected) in [
            (
                &test as &dyn Mapper,
                "StartTime",
                Some(("StartTime", Datetime)),
            ),
            (&test, "WorkflowId", Some(("WorkflowId", Keyword))),
            (&test, "BuildIds", Some(("BuildIds", KeywordList))),
            (&test, "TemporalBuildIds", Some(("BuildIds", KeywordList))),
            (
                &test,
                "TemporalWorkerDeployment",
                Some(("TemporalWorkerDeployment", Keyword)),
            ),
            (
                &test,
                "WorkerDeployment",
                Some(("TemporalWorkerDeployment", Keyword)),
            ),
            (&test, "AliasForInt01", Some(("Int01", Int))),
            (&NoopMapper, "Int01", Some(("Int01", Int))),
            (&MapAll, "WorkflowId", Some(("WorkflowId", Keyword))),
            (
                &MapAll,
                "TemporalSchedulePaused",
                Some(("TemporalSchedulePaused", Bool)),
            ),
            (&test, "ScheduleId", Some(("WorkflowId", Keyword))),
            (&test, "TemporalScheduleId", Some(("WorkflowId", Keyword))),
            (&schedule, "ScheduleId", Some(("Keyword10", Keyword))),
            (
                &schedule,
                "TemporalScheduleId",
                Some(("WorkflowId", Keyword)),
            ),
            (&NoopMapper, "ScheduleId", Some(("WorkflowId", Keyword))),
            (
                &NoopMapper,
                "TemporalScheduleId",
                Some(("WorkflowId", Keyword)),
            ),
            (&test, "Foo", None),
            (&test, "AliasForFoo", None),
            (&test, "TemporalFoo", None),
            (&test, "", None),
        ] {
            check(alias, Some(mapper), None, 0, expected);
        }
    }

    #[test]
    fn schedulers_have_two_status_fields() {
        let test = TestMapper::default();
        let id = scheduler_archetype_id();
        let status = "TemporalSystemExecutionStatus";
        check(
            "ScheduleId",
            Some(&test),
            None,
            id,
            Some(("WorkflowId", Keyword)),
        );
        check(
            status,
            Some(&test),
            None,
            id,
            Some(("ExecutionStatus", Keyword)),
        );
        check(status, Some(&test), None, 0, None);
        check(status, Some(&test), None, id.wrapping_add(1), None);
    }

    #[test]
    fn uses_field_names_without_a_mapper() {
        for (alias, expected) in [
            ("WorkflowId", Some(("WorkflowId", Keyword))),
            ("TemporalBuildIds", Some(("BuildIds", KeywordList))),
            ("Keyword01", Some(("Keyword01", Keyword))),
            ("AliasForKeyword01", None),
            ("Foo", None),
        ] {
            check(alias, None, None, 0, expected);
        }
    }

    #[test]
    fn chasm_attributes_hide_system_ones() {
        let types = [
            ("TemporalBool01", Bool),
            ("TemporalKeyword01", Keyword),
            ("TemporalKeyword02", Keyword),
            ("TemporalKeyword03", Keyword),
        ];
        let chasm = TestChasm(
            vec![
                ("TemporalBool01", "ChasmCompleted"),
                ("TemporalKeyword01", "ChasmStatus"),
                ("TemporalKeyword02", "ExecutionStatus"),
                ("TemporalKeyword03", "AliasForKeyword01"),
            ],
            types.map(|(name, t)| (name.to_owned(), t)).into(),
        );
        for (alias, expected) in [
            ("ChasmCompleted", Some(("TemporalBool01", Bool))),
            ("ChasmStatus", Some(("TemporalKeyword01", Keyword))),
            (
                "TemporalNamespaceDivision",
                Some(("TemporalNamespaceDivision", Keyword)),
            ),
            ("ExecutionStatus", Some(("TemporalKeyword02", Keyword))),
            // Custom attributes come first.
            ("AliasForKeyword01", Some(("Keyword01", Keyword))),
            ("NonExistentChasmAlias", None),
        ] {
            check(
                alias,
                Some(&TestMapper::default()),
                Some(&chasm),
                0,
                expected,
            );
        }
    }
}
