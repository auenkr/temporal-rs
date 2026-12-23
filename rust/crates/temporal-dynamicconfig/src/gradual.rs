use std::sync::{Arc, Mutex, PoisonError, Weak};

use temporal_common::farm;
use temporal_common::go::{Duration, Time, Value};
use tokio::task::JoinHandle;

use crate::Precedence;
use crate::collection::Subscription;
use crate::convert::{self, FromValue};
use crate::setting::{Property, SettingType};
use crate::structure::{Dump, Structure, expect_map, lookup, zero_time};

/// A value that switches from `old` to `new` between `start` and `end`, at a moment that depends
/// on a key.
#[derive(Clone, Debug, PartialEq)]
pub struct GradualChange<T> {
    pub old: T,
    pub new: T,
    pub start: Time,
    pub end: Time,
}

/// Go's `Time.Sub`, which saturates.
fn since(end: Time, start: Time) -> i64 {
    let delta = end - start;
    delta
        .num_nanoseconds()
        .unwrap_or(if delta.num_seconds() > 0 {
            i64::MAX
        } else {
            i64::MIN
        })
}

impl<T: Clone + Default> GradualChange<T> {
    /// Always `value`.
    pub fn fixed(value: T) -> Self {
        Self {
            old: T::default(),
            new: value,
            start: zero_time(),
            end: zero_time(),
        }
    }

    pub fn value(&self, key: &[u8], now: Time) -> T {
        let switched = now >= self.end || (now > self.start && now >= self.when(key));
        if switched {
            self.new.clone()
        } else {
            self.old.clone()
        }
    }

    /// When the value for `key` switches. At this time it already is `new`.
    pub fn when(&self, key: &[u8]) -> Time {
        let window = since(self.end, self.start);
        if window <= 0 {
            return self.end;
        }
        let fraction = (f64::from(farm::fingerprint32(key)) + 1.0) / f64::from(u32::MAX);
        let offset = Duration::from_nanos_f64((fraction * window as f64).ceil()).0;
        // Go's conversion of an out-of-range float is negative on some platforms, but the product
        // exceeds the range only for the last fingerprint of the longest window.
        self.start + chrono::Duration::nanoseconds(offset.clamp(0, window))
    }
}

impl<T: Structure + Default> Structure for GradualChange<T> {
    fn decode(&mut self, value: &Value, path: &str, errors: &mut Vec<String>) {
        if !expect_map(value, path, errors) {
            return;
        }
        if let Some((_, value)) = lookup(value, "Old") {
            self.old.decode(value, "Old", errors);
        }
        if let Some((_, value)) = lookup(value, "New") {
            self.new.decode(value, "New", errors);
        }
        if let Some((_, value)) = lookup(value, "Start") {
            self.start.decode(value, "Start", errors);
        }
        if let Some((_, value)) = lookup(value, "End") {
            self.end.decode(value, "End", errors);
        }
    }
}

impl<T: Dump> Dump for GradualChange<T> {
    fn dump(&self) -> Value {
        Value::Map(
            [
                ("Old", self.old.dump()),
                ("New", self.new.dump()),
                ("Start", self.start.dump()),
                ("End", self.end.dump()),
            ]
            .map(|(k, v)| (k.to_owned(), v))
            .into(),
        )
    }
}

/// Accepts a plain `T`, which never changes, and a [`GradualChange`] over a default of zero.
pub fn gradual_change<T>(value: &Value) -> Result<GradualChange<T>, String>
where
    T: Clone + Default + FromValue + Structure,
{
    match T::from_value(value) {
        Ok(plain) => Ok(GradualChange::fixed(plain)),
        Err(_) => convert::structure(value, GradualChange::fixed(T::default())),
    }
}

type Callback<T> = Box<dyn FnMut(T) + Send>;

struct Watch<T> {
    key: Vec<u8>,
    state: Mutex<WatchState<T>>,
    callback: Mutex<Callback<T>>,
}

struct WatchState<T> {
    change: GradualChange<T>,
    value: T,
    timer: Option<JoinHandle<()>>,
}

/// Stops the callbacks when dropped.
#[must_use = "dropping a subscription cancels it"]
pub struct GradualSubscription {
    _settings: Subscription,
    cancel: Option<Box<dyn FnOnce() + Send>>,
}

impl Drop for GradualSubscription {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }
}

/// Subscribes to the value for `key`, including the moment when it switches. Must run inside a
/// Tokio runtime.
pub fn subscribe<T, P>(
    property: &Property<GradualChange<T>, P>,
    args: P::Args<'_>,
    key: &[u8],
    callback: impl FnMut(T) + Send + 'static,
) -> (T, GradualSubscription)
where
    T: SettingType + Default + PartialEq,
    P: Precedence,
{
    let runtime = tokio::runtime::Handle::current();
    let watch = Arc::new(Watch {
        key: key.to_vec(),
        state: Mutex::new(WatchState {
            change: GradualChange::fixed(T::default()),
            value: T::default(),
            timer: None,
        }),
        callback: Mutex::new(Box::new(callback)),
    });
    // Holding the lock keeps an early update from being overwritten by the initial value.
    let mut state = watch.state.lock().unwrap_or_else(PoisonError::into_inner);
    let on_change = {
        let (watch, runtime) = (Arc::downgrade(&watch), runtime.clone());
        move |change| {
            if let Some(watch) = watch.upgrade() {
                watch.update(&runtime, Some(change));
            }
        }
    };
    let (change, settings) = property.subscribe(args, on_change);
    state.change = change;
    let initial = watch.evaluate(&runtime, &mut state).0;
    drop(state);
    let cancel = {
        let watch = Arc::downgrade(&watch);
        move || {
            if let Some(watch) = watch.upgrade()
                && let Some(timer) = watch
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .timer
                    .take()
            {
                timer.abort();
            }
            // `keep` owns the watch until here.
        }
    };
    let keep = watch.clone();
    let cancel = move || {
        cancel();
        drop(keep);
    };
    (
        initial,
        GradualSubscription {
            _settings: settings,
            cancel: Some(Box::new(cancel)),
        },
    )
}

impl<T: SettingType + Default + PartialEq> Watch<T> {
    fn update(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        change: Option<GradualChange<T>>,
    ) {
        let (value, changed) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(change) = change {
                state.change = change;
            }
            self.evaluate(runtime, &mut state)
        };
        if changed {
            self.callback.lock().unwrap_or_else(PoisonError::into_inner)(value);
        }
    }

    fn evaluate(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        state: &mut WatchState<T>,
    ) -> (T, bool) {
        let now = chrono::Utc::now().fixed_offset();
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
        let wait = since(state.change.when(&self.key), now);
        if wait > 0 {
            let watch = Arc::downgrade(self);
            state.timer = Some(runtime.spawn(fire(watch, Duration(wait).to_std())));
        }
        let value = state.change.value(&self.key, now);
        let changed = value != state.value;
        state.value = value.clone();
        (value, changed)
    }
}

async fn fire<T: SettingType + Default + PartialEq>(
    watch: Weak<Watch<T>>,
    wait: std::time::Duration,
) {
    tokio::time::sleep(wait).await;
    // Another thread, because evaluating replaces and aborts this task, and callbacks may block.
    let runtime = tokio::runtime::Handle::current();
    runtime.clone().spawn_blocking(move || {
        if let Some(watch) = watch.upgrade() {
            watch.update(&runtime, None);
        }
    });
}

/// Whether `key` belongs to the first `percent` percent of keys. Raising `percent` only adds keys.
pub fn rollout_accepts(key: &[u8], percent: i64) -> bool {
    match percent {
        100.. => true,
        ..=0 => false,
        _ => {
            let threshold = (percent as f64 / 100.0 * f64::from(u32::MAX)) as u32;
            farm::fingerprint32(key) < threshold
        }
    }
}
