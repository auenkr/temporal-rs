use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock},
};

use temporal_proto::temporal::{
    api::enums::v1::IndexedValueType, server::api::persistence::v1::IndexSearchAttributes,
};

use crate::{Error, TypeMap, sadefs};

static SYSTEM: LazyLock<Arc<TypeMap>> = LazyLock::new(|| Arc::new(sadefs::system().clone()));
static PREDEFINED: LazyLock<Arc<TypeMap>> =
    LazyLock::new(|| Arc::new(sadefs::predefined().clone()));

/// The search attributes of an index by category. Cheap to clone.
///
/// If a name is in several categories, custom attributes win over predefined and those over system
/// ones.
#[derive(Clone, Debug, PartialEq)]
pub struct NameTypeMap {
    system: Arc<TypeMap>,
    predefined: Arc<TypeMap>,
    custom: Arc<TypeMap>,
}

impl Default for NameTypeMap {
    fn default() -> Self {
        Self::new(TypeMap::new())
    }
}

impl NameTypeMap {
    pub fn new(custom: TypeMap) -> Self {
        Self {
            system: SYSTEM.clone(),
            predefined: PREDEFINED.clone(),
            custom: Arc::new(custom),
        }
    }

    /// Replaces the system attributes. An empty map stands for the default ones.
    pub fn with_system(mut self, system: TypeMap) -> Self {
        self.system = if system.is_empty() {
            SYSTEM.clone()
        } else {
            Arc::new(system)
        };
        self
    }

    /// Replaces the predefined attributes. An empty map stands for the default ones.
    pub fn with_predefined(mut self, predefined: TypeMap) -> Self {
        self.predefined = if predefined.is_empty() {
            PREDEFINED.clone()
        } else {
            Arc::new(predefined)
        };
        self
    }

    /// All attributes of both maps. Those of `other` win.
    pub fn merge(&self, other: &Self) -> Self {
        let merge = |a: &Arc<TypeMap>, b: &Arc<TypeMap>| Arc::new(union([&**a, &**b]));
        Self {
            system: merge(&self.system, &other.system),
            predefined: merge(&self.predefined, &other.predefined),
            custom: merge(&self.custom, &other.custom),
        }
    }

    /// System and predefined attributes.
    pub fn system(&self) -> TypeMap {
        union([&*self.system, &*self.predefined])
    }

    pub fn custom(&self) -> &TypeMap {
        &self.custom
    }

    pub fn all(&self) -> TypeMap {
        union([&*self.system, &*self.predefined, &*self.custom])
    }

    pub fn get_type(&self, name: &str) -> Result<IndexedValueType, Error> {
        self.get_user_type(name)
            .or_else(|e| self.system.get(name).copied().ok_or(e))
    }

    /// The type of a custom or predefined attribute. These are stored in `SearchAttributes`
    /// messages, unlike system attributes.
    pub fn get_user_type(&self, name: &str) -> Result<IndexedValueType, Error> {
        self.custom
            .get(name)
            .or_else(|| self.predefined.get(name))
            .copied()
            .ok_or_else(|| Error::InvalidName(name.to_owned()))
    }

    pub fn is_system(&self, name: &str) -> bool {
        self.system.contains_key(name)
    }

    pub fn is_defined(&self, name: &str) -> bool {
        self.get_type(name).is_ok()
    }
}

/// The custom attributes of an index as the database has them. Types that this version does not know
/// are left out, so that their attributes are not defined.
pub(crate) fn from_index(index: &IndexSearchAttributes) -> TypeMap {
    let mut types = TypeMap::new();
    for (name, number) in &index.custom_search_attributes {
        match IndexedValueType::try_from(*number) {
            Ok(value_type) => {
                types.insert(name.clone(), value_type);
            }
            Err(_) => tracing::error!(name, number, "search attribute has an unknown type"),
        }
    }
    types
}

/// Later maps win.
fn union<const N: usize>(maps: [&TypeMap; N]) -> TypeMap {
    maps.into_iter()
        .flatten()
        .map(|(name, value_type)| (name.clone(), *value_type))
        .collect::<BTreeMap<_, _>>()
}

/// The cases of `name_type_map_test.go`.
#[cfg(test)]
mod tests {
    use IndexedValueType::{Bool, Double, Int, Keyword, KeywordList, Text};

    use super::*;

    fn map(types: &[(&str, IndexedValueType)]) -> TypeMap {
        types
            .iter()
            .map(|(name, t)| ((*name).to_owned(), *t))
            .collect()
    }

    fn all_in_three() -> NameTypeMap {
        NameTypeMap::new(map(&[
            ("Custom", Text),
            ("AllThree", Text),
            ("PredCustom", Text),
        ]))
        .with_predefined(map(&[
            ("Pred", Double),
            ("SysPred", Double),
            ("PredCustom", Double),
            ("AllThree", Double),
        ]))
        .with_system(map(&[("Sys", Int), ("SysPred", Int), ("AllThree", Int)]))
    }

    #[test]
    fn default_categories() {
        let types = NameTypeMap::new(map(&[("key1", Text), ("key2", Int), ("key3", Bool)]));
        assert_eq!(types.get_type("key1"), Ok(Text));
        assert_eq!(types.get_type("key3"), Ok(Bool));
        assert_eq!(types.get_type("RunId"), Ok(Keyword));
        assert_eq!(types.get_type("TemporalChangeVersion"), Ok(KeywordList));
        for name in ["NamespaceId", "key4"] {
            assert_eq!(types.get_type(name), Err(Error::InvalidName(name.into())));
            assert!(!types.is_defined(name));
        }
        assert!(!NameTypeMap::default().is_defined("key1"));

        assert!(types.is_system("RunId"));
        assert!(types.get_user_type("RunId").is_err());
        assert!(!types.is_system("TemporalChangeVersion"));

        let system = types.system();
        assert_eq!(system["RunId"], Keyword);
        assert_eq!(system["TemporalChangeVersion"], KeywordList);
        assert!(!system.contains_key("key1"));
        assert_eq!(types.all().len(), system.len() + types.custom().len());
    }

    #[test]
    fn custom_wins_over_predefined_and_system() {
        let types = all_in_three();
        let expected = map(&[
            ("Sys", Int),
            ("Pred", Double),
            ("Custom", Text),
            ("SysPred", Double),
            ("PredCustom", Text),
            ("AllThree", Text),
        ]);
        for (name, value_type) in &expected {
            assert_eq!(types.get_type(name), Ok(*value_type), "{name}");
        }
        assert_eq!(types.all(), expected);
        assert_eq!(types.system()["AllThree"], Double);
        assert_eq!(types.system().len(), 5);
        assert!(!types.is_defined("RunId"));
        assert!(!types.is_defined("TemporalChangeVersion"));
    }

    #[test]
    fn empty_overrides_stand_for_defaults() {
        let types = all_in_three()
            .with_system(map(&[]))
            .with_predefined(map(&[]));
        assert!(types.is_defined("RunId"));
        assert!(types.is_defined("TemporalChangeVersion"));
        assert!(!types.is_defined("Sys"));
    }

    #[test]
    fn merges() {
        let other = NameTypeMap::new(map(&[("Custom", Keyword), ("Other", Bool)]))
            .with_predefined(map(&[("Pred", Bool)]))
            .with_system(map(&[("Sys2", Text)]));
        let merged = all_in_three().merge(&other);
        assert_eq!(merged.get_type("Custom"), Ok(Keyword));
        assert_eq!(merged.get_type("Other"), Ok(Bool));
        assert_eq!(merged.get_type("Pred"), Ok(Bool));
        assert_eq!(merged.get_type("Sys"), Ok(Int));
        assert_eq!(merged.get_type("Sys2"), Ok(Text));
        assert_eq!(all_in_three().merge(&all_in_three()), all_in_three());
    }
}
