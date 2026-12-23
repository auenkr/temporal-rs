//! Sources of configured values.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, Weak};

use temporal_common::go::Value;

use crate::setting::{Setting, SettingType};
use crate::values::{ConstrainedValue, Raw, ValueMap, Values};
use crate::{Constraints, Precedence};

/// Provides values by lower-case key. Called for every lookup, so it must be fast.
pub trait Client: Send + Sync {
    fn get_value(&self, key: &str) -> Option<Arc<Values>>;

    /// Calls `update` with the changed keys on every change. Removed keys have empty lists.
    /// Returns `None` if the client cannot tell, which makes the collection poll it.
    fn subscribe(&self, update: ClientUpdate) -> Option<ClientSubscription> {
        drop(update);
        None
    }
}

pub type ClientUpdate = Box<dyn Fn(&ValueMap) + Send + Sync>;

/// Implements [`Client::subscribe`].
#[derive(Clone, Default)]
pub struct Notifier(Arc<Mutex<Listeners>>);

type Listener = Arc<dyn Fn(&ValueMap) + Send + Sync>;

#[derive(Default)]
struct Listeners {
    next_id: u64,
    by_id: BTreeMap<u64, Listener>,
}

fn lock(listeners: &Mutex<Listeners>) -> MutexGuard<'_, Listeners> {
    listeners.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Notifier {
    pub fn subscribe(&self, update: ClientUpdate) -> ClientSubscription {
        let mut listeners = lock(&self.0);
        listeners.next_id += 1;
        let id = listeners.next_id;
        listeners.by_id.insert(id, update.into());
        ClientSubscription {
            listeners: Arc::downgrade(&self.0),
            id,
        }
    }

    pub fn publish(&self, changed: &ValueMap) {
        if changed.is_empty() {
            return;
        }
        let listeners: Vec<_> = lock(&self.0).by_id.values().cloned().collect();
        for listener in listeners {
            listener(changed);
        }
    }
}

/// Cancels the subscription when dropped.
#[must_use = "dropping a subscription cancels it"]
pub struct ClientSubscription {
    listeners: Weak<Mutex<Listeners>>,
    id: u64,
}

impl Drop for ClientSubscription {
    fn drop(&mut self) {
        if let Some(listeners) = self.listeners.upgrade() {
            let removed = lock(&listeners).by_id.remove(&self.id);
            drop(removed);
        }
    }
}

/// Values that never change.
#[derive(Default)]
pub struct StaticClient(HashMap<String, Arc<Values>>);

impl StaticClient {
    pub fn new(values: ValueMap) -> Self {
        Self(
            values
                .into_iter()
                .map(|(key, values)| (key.to_lowercase(), values))
                .collect(),
        )
    }
}

impl Client for StaticClient {
    fn get_value(&self, key: &str) -> Option<Arc<Values>> {
        self.0.get(key).cloned()
    }
}

/// Overrides for tests. Later overrides hide earlier ones of the same key.
#[derive(Default)]
pub struct MemoryClient {
    state: RwLock<MemoryState>,
    notifier: Notifier,
}

#[derive(Default)]
struct MemoryState {
    next_id: u64,
    overrides: Vec<Override>,
    effective: HashMap<String, Arc<Values>>,
}

struct Override {
    id: u64,
    key: String,
    values: Vec<ConstrainedValue>,
    /// Combines with earlier overrides instead of hiding them.
    partial: bool,
}

impl MemoryClient {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// Overrides a setting for all constraints until the result is dropped.
    pub fn override_setting<T: SettingType, P: Precedence>(
        self: &Arc<Self>,
        setting: &'static Setting<T, P>,
        value: T,
    ) -> OverrideGuard {
        self.override_values(
            setting.key(),
            vec![typed(Constraints::default(), value)],
            false,
        )
    }

    /// Overrides a setting for some constraints, in combination with other partial overrides.
    pub fn partial_override<T: SettingType, P: Precedence>(
        self: &Arc<Self>,
        setting: &'static Setting<T, P>,
        values: Vec<(Constraints, T)>,
    ) -> OverrideGuard {
        let values = values.into_iter().map(|(c, v)| typed(c, v)).collect();
        self.override_values(setting.key(), values, true)
    }

    /// Overrides a key with an unconverted value.
    pub fn override_value(self: &Arc<Self>, key: &str, value: impl Into<Value>) -> OverrideGuard {
        self.override_values(
            key,
            vec![ConstrainedValue::new(Constraints::default(), value)],
            false,
        )
    }

    pub fn override_values(
        self: &Arc<Self>,
        key: &str,
        values: Vec<ConstrainedValue>,
        partial: bool,
    ) -> OverrideGuard {
        let key = key.to_lowercase();
        let id = self.change(&key, |state| {
            state.next_id += 1;
            state.overrides.push(Override {
                id: state.next_id,
                key: key.clone(),
                values,
                partial,
            });
            state.next_id
        });
        OverrideGuard {
            client: self.clone(),
            key,
            id,
        }
    }

    fn change<R>(&self, key: &str, f: impl FnOnce(&mut MemoryState) -> R) -> R {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let result = f(&mut state);
        let mut list = Vec::new();
        for entry in state.overrides.iter().rev().filter(|o| o.key == key) {
            list.extend(entry.values.iter().cloned());
            if !entry.partial {
                break;
            }
        }
        let values = Arc::new(Values::from(list));
        if values.is_empty() {
            state.effective.remove(key);
        } else {
            state.effective.insert(key.to_owned(), values.clone());
        }
        drop(state);
        self.notifier
            .publish(&ValueMap::from([(key.to_owned(), values)]));
        result
    }
}

fn typed<T: SettingType>(constraints: Constraints, value: T) -> ConstrainedValue {
    let value: Arc<dyn Any + Send + Sync> = Arc::new(value);
    ConstrainedValue::from_raw(constraints, Raw::Typed(value))
}

impl Client for MemoryClient {
    fn get_value(&self, key: &str) -> Option<Arc<Values>> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .effective
            .get(key)
            .cloned()
    }

    fn subscribe(&self, update: ClientUpdate) -> Option<ClientSubscription> {
        Some(self.notifier.subscribe(update))
    }
}

/// Removes the override when dropped.
#[must_use = "dropping the guard removes the override"]
pub struct OverrideGuard {
    client: Arc<MemoryClient>,
    key: String,
    id: u64,
}

impl OverrideGuard {
    /// Keeps the override as long as the client.
    pub fn forget(self) {
        // Only leaks the reference count, for tests that never remove their overrides.
        std::mem::forget(self);
    }
}

impl Drop for OverrideGuard {
    fn drop(&mut self) {
        self.client.change(&self.key, |state| {
            state.overrides.retain(|o| o.id != self.id)
        });
    }
}
