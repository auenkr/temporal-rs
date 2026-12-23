use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use temporal_common::go::Value;

use crate::{Constraints, ConstraintsRef};

/// Lists longer than this are searched through an index.
const INDEX_THRESHOLD: usize = 32;

/// A configured value and the condition for using it.
#[derive(Debug)]
pub struct ConstrainedValue {
    constraints: Constraints,
    raw: Raw,
    /// Result of the last successful conversion. A key has one type, so this is always it.
    converted: OnceLock<Box<dyn Any + Send + Sync>>,
}

/// What a client configured, for detecting changes.
#[derive(Clone, Debug)]
pub enum Raw {
    Value(Value),
    /// An override that already has the type of its setting.
    Typed(Arc<dyn Any + Send + Sync>),
}

impl PartialEq for Raw {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Value(a), Self::Value(b)) => a == b,
            (Self::Typed(a), Self::Typed(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl std::fmt::Display for Raw {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Value(value) => write!(f, "{value}"),
            Self::Typed(_) => f.write_str("(in-process override)"),
        }
    }
}

impl ConstrainedValue {
    pub fn new(constraints: Constraints, value: impl Into<Value>) -> Self {
        Self::from_raw(constraints, Raw::Value(value.into()))
    }

    pub(crate) fn from_raw(constraints: Constraints, raw: Raw) -> Self {
        Self {
            constraints,
            raw,
            converted: OnceLock::new(),
        }
    }

    pub fn constraints(&self) -> &Constraints {
        &self.constraints
    }

    pub fn raw(&self) -> &Raw {
        &self.raw
    }

    pub(crate) fn convert<T: Clone + Send + Sync + 'static>(
        &self,
        convert: impl FnOnce(&Value) -> Result<T, String>,
    ) -> Result<T, String> {
        if let Some(typed) = self.converted.get().and_then(|c| c.downcast_ref::<T>()) {
            return Ok(typed.clone());
        }
        let typed = match &self.raw {
            Raw::Value(value) => convert(value)?,
            Raw::Typed(typed) => typed
                .downcast_ref::<T>()
                .ok_or("override has a wrong type")?
                .clone(),
        };
        let _ = self.converted.set(Box::new(typed.clone()));
        Ok(typed)
    }
}

impl Clone for ConstrainedValue {
    fn clone(&self) -> Self {
        Self::from_raw(self.constraints.clone(), self.raw.clone())
    }
}

/// All values of one key. Clients should return the same list until something changes, because it
/// caches conversions.
#[derive(Debug, Default)]
pub struct Values {
    list: Vec<ConstrainedValue>,
    /// Positions in `list` ordered by constraints and then position.
    index: OnceLock<Vec<u32>>,
}

/// Values by lower-case key.
pub type ValueMap = BTreeMap<String, Arc<Values>>;

impl From<Vec<ConstrainedValue>> for Values {
    fn from(list: Vec<ConstrainedValue>) -> Self {
        Self {
            list,
            index: OnceLock::new(),
        }
    }
}

impl std::ops::Deref for Values {
    type Target = [ConstrainedValue];

    fn deref(&self) -> &Self::Target {
        &self.list
    }
}

impl Values {
    /// The first value whose constraints equal the earliest possible of `precedence`.
    pub(crate) fn find(&self, precedence: &[ConstraintsRef<'_>]) -> Option<&ConstrainedValue> {
        precedence
            .iter()
            .find_map(|wanted| self.position(wanted))
            .map(|i| &self.list[i])
    }

    /// The position of the first value with these constraints.
    pub(crate) fn position(&self, wanted: &ConstraintsRef<'_>) -> Option<usize> {
        if self.list.len() <= INDEX_THRESHOLD {
            return self
                .list
                .iter()
                .position(|v| v.constraints.as_ref() == *wanted);
        }
        let constraints = |i: &u32| self.list[*i as usize].constraints.as_ref();
        let index = self.index.get_or_init(|| {
            let mut index: Vec<u32> = (0..self.list.len() as u32).collect();
            index.sort_by(|a, b| constraints(a).cmp(&constraints(b)));
            index
        });
        let start = index.partition_point(|i| constraints(i) < *wanted);
        index
            .get(start)
            .filter(|i| constraints(i) == *wanted)
            .map(|i| *i as usize)
    }
}
