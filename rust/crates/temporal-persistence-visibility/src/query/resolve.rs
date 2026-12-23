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
