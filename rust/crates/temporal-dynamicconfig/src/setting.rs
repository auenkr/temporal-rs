use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, OnceLock};

use temporal_common::go::Value;

use crate::collection::{Collection, Subscription};
use crate::convert::{self, FromValue};
use crate::structure::{Dump, Structure};
use crate::values::{Raw, Values};
use crate::{Constraints, ConstraintsRef, Global, Precedence};

/// What a setting can hold.
pub trait SettingType: Clone + Dump + Send + Sync + 'static {}

impl<T: Clone + Dump + Send + Sync + 'static> SettingType for T {}

enum Defaults<T> {
    One(fn() -> T),
    Constrained(fn() -> Vec<(Constraints, T)>),
}

enum Convert<T> {
    Value(fn(&Value) -> Result<T, String>),
    /// Decodes over the default.
    Over(fn(&Value, T) -> Result<T, String>),
}

/// A dynamic configuration key with its type, default and lookup constraints.
pub struct Setting<T: 'static, P> {
    key: &'static str,
    description: &'static str,
    defaults: Defaults<T>,
    convert: Convert<T>,
    /// The defaults, evaluated once.
    cache: OnceLock<Vec<(Constraints, T)>>,
    precedence: PhantomData<P>,
}

impl<T: SettingType, P: Precedence> Setting<T, P> {
    /// `key` must be lower-case.
    pub const fn new(key: &'static str, default: fn() -> T, description: &'static str) -> Self
    where
        T: FromValue,
    {
        Self::with_converter(key, T::from_value, default, description)
    }

    /// Fields that the configured value does not mention keep the default.
    pub const fn structure(key: &'static str, default: fn() -> T, description: &'static str) -> Self
    where
        T: Structure,
    {
        Self::build(
            key,
            Defaults::One(default),
            Convert::Over(convert::structure),
            description,
        )
    }

    pub const fn with_converter(
        key: &'static str,
        convert: fn(&Value) -> Result<T, String>,
        default: fn() -> T,
        description: &'static str,
    ) -> Self {
        Self::build(
            key,
            Defaults::One(default),
            Convert::Value(convert),
            description,
        )
    }

    /// Defaults that depend on the constraints. One of them must have none. A default beats a
    /// configured value whose constraints are less specific.
    pub const fn with_constrained_defaults(
        key: &'static str,
        defaults: fn() -> Vec<(Constraints, T)>,
        description: &'static str,
    ) -> Self
    where
        T: FromValue,
    {
        Self::build(
            key,
            Defaults::Constrained(defaults),
            Convert::Value(T::from_value),
            description,
        )
    }

    const fn build(
        key: &'static str,
        defaults: Defaults<T>,
        convert: Convert<T>,
        description: &'static str,
    ) -> Self {
        Self {
            key,
            description,
            defaults,
            convert,
            cache: OnceLock::new(),
            precedence: PhantomData,
        }
    }

    pub const fn key(&self) -> &'static str {
        self.key
    }

    /// Reads this setting from `collection`.
    pub fn get(&'static self, collection: &Arc<Collection>) -> Property<T, P> {
        Property(Source::Setting(self, collection.clone()))
    }

    fn defaults(&self) -> &[(Constraints, T)] {
        self.cache.get_or_init(|| match self.defaults {
            Defaults::One(default) => vec![(Constraints::default(), default())],
            Defaults::Constrained(defaults) => defaults(),
        })
    }

    fn convert(&self, value: &Value) -> Result<T, String> {
        match self.convert {
            Convert::Value(convert) => convert(value),
            Convert::Over(convert) => convert(value, self.defaults()[0].1.clone()),
        }
    }

    /// The effective value, and what it was converted from unless it is a default.
    pub(crate) fn resolve(
        &self,
        collection: &Collection,
        values: Option<&Values>,
        precedence: &[ConstraintsRef<'_>],
    ) -> (T, Option<Raw>) {
        let default_at =
            |c: &ConstraintsRef<'_>| self.defaults().iter().find(|(d, _)| d.as_ref() == *c);
        let default = || match precedence.iter().find_map(default_at) {
            Some((_, default)) => default.clone(),
            None => {
                tracing::warn!(
                    key = self.key,
                    "Constrained defaults had no match (this is a bug; fix server code)"
                );
                self.defaults()[self.defaults().len() - 1].1.clone()
            }
        };
        let Some(values) = values else {
            return (default(), None);
        };
        let found = match self.defaults {
            Defaults::One(_) => values.find(precedence),
            Defaults::Constrained(_) => precedence
                .iter()
                .find(|c| values.position(c).is_some() || default_at(c).is_some())
                .and_then(|c| values.position(c))
                .map(|i| &values[i]),
        };
        let Some(found) = found else {
            return (default(), None);
        };
        match found.convert(|value| self.convert(value)) {
            Ok(value) => (value, Some(found.raw().clone())),
            Err(error) => {
                if collection.throttle_log() {
                    let ignored = format!("{{{} {}}}", found.constraints().describe(), found.raw());
                    tracing::warn!(
                        key = self.key,
                        "ignored-value" = ignored,
                        error,
                        "Failed to convert value, using default"
                    );
                }
                (default(), None)
            }
        }
    }
}

/// A setting whose type does not matter.
pub trait GenericSetting: Send + Sync {
    fn key(&self) -> &'static str;
    fn description(&self) -> &'static str;
    fn precedence(&self) -> &'static str;
    /// Sets of constraint fields that lookups use.
    fn combinations(&self) -> &'static [u8];
    /// Whether `value` can be converted to the type of this setting.
    fn validate(&self, value: &Value) -> Result<(), String> {
        self.convert_untyped(value).map(|_| ())
    }
    /// Converts and shows the result.
    fn convert_untyped(&self, value: &Value) -> Result<Value, String>;
    fn default_values(&self) -> Vec<(Constraints, Value)>;
    /// The effective value for exactly these constraints and their fallbacks.
    fn lookup(&self, collection: &Collection, constraints: &Constraints) -> Value;
}

impl<T: SettingType, P: Precedence> GenericSetting for Setting<T, P> {
    fn key(&self) -> &'static str {
        self.key
    }

    fn description(&self) -> &'static str {
        self.description
    }

    fn precedence(&self) -> &'static str {
        P::NAME
    }

    fn combinations(&self) -> &'static [u8] {
        P::COMBINATIONS
    }

    fn convert_untyped(&self, value: &Value) -> Result<Value, String> {
        self.convert(value).map(|v| v.dump())
    }

    fn default_values(&self) -> Vec<(Constraints, Value)> {
        self.defaults()
            .iter()
            .map(|(c, v)| (c.clone(), v.dump()))
            .collect()
    }

    fn lookup(&self, collection: &Collection, constraints: &Constraints) -> Value {
        use crate::constraints::field;
        let all = constraints.as_ref();
        let list: Vec<_> = P::COMBINATIONS
            .iter()
            .map(|fields| {
                let has = |field: u8| fields & field != 0;
                let text = |field, value| if has(field) { value } else { "" };
                let number = |field, value| if has(field) { value } else { 0 };
                ConstraintsRef {
                    namespace: text(field::NAMESPACE, all.namespace),
                    namespace_id: text(field::NAMESPACE_ID, all.namespace_id),
                    task_queue_name: text(field::TASK_QUEUE_NAME, all.task_queue_name),
                    destination: text(field::DESTINATION, all.destination),
                    chasm_task_type: text(field::CHASM_TASK_TYPE, all.chasm_task_type),
                    task_queue_type: number(field::TASK_QUEUE_TYPE, all.task_queue_type),
                    shard_id: number(field::SHARD_ID, all.shard_id),
                    task_type: number(field::TASK_TYPE, all.task_type),
                }
            })
            .collect();
        let values = collection.client().get_value(self.key);
        self.resolve(collection, values.as_deref(), &list).0.dump()
    }
}

/// A setting bound to its source. Cheap to clone; every read sees the latest configuration.
pub struct Property<T: 'static, P: 'static>(Source<T, P>);

enum Source<T: 'static, P: 'static> {
    Setting(&'static Setting<T, P>, Arc<Collection>),
    Fixed(T),
}

impl<T: Clone, P> Clone for Property<T, P> {
    fn clone(&self) -> Self {
        Self(match &self.0 {
            Source::Setting(setting, collection) => Source::Setting(setting, collection.clone()),
            Source::Fixed(value) => Source::Fixed(value.clone()),
        })
    }
}

impl<T: fmt::Debug, P> fmt::Debug for Property<T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Source::Setting(setting, _) => f.debug_tuple("Property").field(&setting.key).finish(),
            Source::Fixed(value) => f.debug_tuple("Property").field(value).finish(),
        }
    }
}

impl<T: SettingType, P: Precedence> Property<T, P> {
    /// Always returns `value`.
    pub fn fixed(value: T) -> Self {
        Self(Source::Fixed(value))
    }

    pub fn value(&self, args: P::Args<'_>) -> T {
        match &self.0 {
            Source::Fixed(value) => value.clone(),
            Source::Setting(setting, collection) => {
                let values = collection.client().get_value(setting.key);
                setting
                    .resolve(collection, values.as_deref(), P::constraints(args).as_ref())
                    .0
            }
        }
    }

    /// Returns the current value and calls `callback` with later ones until the subscription is
    /// dropped. Calls do not overlap, run on a thread that may block, and skip values that were
    /// replaced before they could be delivered.
    pub fn subscribe(
        &self,
        args: P::Args<'_>,
        callback: impl FnMut(T) + Send + 'static,
    ) -> (T, Subscription) {
        match &self.0 {
            Source::Fixed(value) => (value.clone(), Subscription::default()),
            Source::Setting(setting, collection) => {
                let precedence = P::constraints(args)
                    .as_ref()
                    .iter()
                    .map(|c| c.into_owned())
                    .collect();
                collection.subscribe(*setting, precedence, callback)
            }
        }
    }
}

impl<T: SettingType> Property<T, Global> {
    pub fn get(&self) -> T {
        self.value(())
    }
}
