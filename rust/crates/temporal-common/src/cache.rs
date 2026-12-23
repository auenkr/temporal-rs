//! A size-limited cache that drops the entries used least recently.

use std::{
    collections::{BTreeMap, HashMap},
    hash::Hash,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
};

use chrono::{DateTime, Utc};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use crate::{
    clock::{self, RealTimeSource, TimeSource},
    error::ServiceError,
    go::Duration,
    metrics::{Handler, defs},
};

type Hook<V> = Box<dyn Fn(&V) + Send + Sync>;

pub struct Options<V> {
    /// How long entries are valid; zero for ever.
    pub ttl: Duration,
    /// Keeps entries that are in use: each `get` and `put_if_absent` must be followed by a
    /// [`Lru::release`], and until then the entry is neither evicted nor does it expire.
    pub pin: bool,
    pub time_source: Arc<dyn TimeSource>,
    /// Called with the cache locked.
    pub on_put: Option<Hook<V>>,
    /// Called with the cache locked when an entry is deleted for any reason.
    pub on_evict: Option<Hook<V>>,
    /// The size of a value. By default the capacity counts entries.
    pub size: fn(&V) -> i64,
    pub metrics: Handler,
}

impl<V> Default for Options<V> {
    fn default() -> Self {
        Self {
            ttl: Duration::ZERO,
            pin: false,
            time_source: Arc::new(RealTimeSource),
            on_put: None,
            on_evict: None,
            size: |_| 1,
            metrics: Handler::noop(),
        }
    }
}

/// How to remove expired entries in the background. Without this they are removed when a lookup
/// or the need for space finds them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackgroundEvict {
    pub enabled: bool,
    pub loop_interval: Duration,
    /// How many entries to remove before letting others use the cache.
    pub max_entry_per_call: i64,
}

struct Entry<V> {
    value: V,
    /// Missing if entries do not expire.
    created: Option<DateTime<Utc>>,
    references: i64,
    size: i64,
    /// Position in `Inner::by_access`.
    accessed: u64,
}

struct Inner<K, V> {
    entries: HashMap<K, Entry<V>>,
    /// Keys, those used least recently first.
    by_access: BTreeMap<u64, K>,
    next_access: u64,
    size: i64,
    pinned_size: i64,
}

/// Values are shared between the cache and its users, so `V` is usually an `Arc`.
pub struct Lru<K, V> {
    inner: Mutex<Inner<K, V>>,
    max_size: i64,
    options: Options<V>,
}

/// Errors of [`Lru::put_if_absent`].
fn cache_full() -> ServiceError {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::SystemOverloaded,
        ResourceExhaustedScope::System,
        "cache capacity is fully occupied with pinned elements",
    )
}

impl<K: Clone + Eq + Hash, V: Clone> Lru<K, V> {
    /// A cache of capacity zero does not store anything.
    pub fn new(max_size: i64, options: Options<V>) -> Self {
        defs::CACHE_SIZE
            .with(&options.metrics)
            .record(max_size as f64);
        defs::CACHE_TTL.with(&options.metrics).record(options.ttl);
        Self {
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                by_access: BTreeMap::new(),
                next_access: 0,
                size: 0,
                pinned_size: 0,
            }),
            max_size,
            options,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner<K, V>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self, key: &K) -> Option<V> {
        if self.max_size == 0 {
            return None;
        }
        let mut inner = self.lock();
        let now = self.options.time_source.now();
        let entry = inner.entries.get(key)?;
        if self.is_expired(entry, now) {
            self.remove(&mut inner, key);
            return None;
        }
        defs::CACHE_ENTRY_AGE_ON_GET
            .with(&self.options.metrics)
            .record(age(entry.created, now));
        self.touch(&mut inner, key);
        inner.entries.get(key).map(|entry| entry.value.clone())
    }

    /// Stores a value and returns the one it replaces. A value that does not fit is dropped.
    ///
    /// Panics if the cache pins entries.
    pub fn put(&self, key: K, value: V) -> Option<V> {
        assert!(
            !self.options.pin,
            "Cannot use Put API in Pin mode. Use Delete and PutIfNotExist if necessary"
        );
        self.store(key, value, true).unwrap_or_default()
    }

    /// Returns the stored value, which is `value` unless there was one before.
    pub fn put_if_absent(&self, key: K, value: V) -> Result<V, ServiceError> {
        Ok(self.store(key, value.clone(), false)?.unwrap_or(value))
    }

    pub fn delete(&self, key: &K) {
        self.remove(&mut self.lock(), key);
    }

    /// Ends one use of an entry. Its size is determined again, as it may have changed.
    pub fn release(&self, key: &K) {
        if self.max_size == 0 || !self.options.pin {
            return;
        }
        let mut guard = self.lock();
        let inner = &mut *guard;
        let Some(entry) = inner.entries.get_mut(key) else {
            return;
        };
        entry.references -= 1;
        if entry.references == 0 {
            inner.pinned_size -= entry.size;
            self.record_pinned(inner.pinned_size);
        }
        let size = (self.options.size)(&entry.value);
        inner.size += size - entry.size;
        entry.size = size;
        self.make_space(inner, 0, None);
        self.record_usage(inner.size);
    }

    /// The sum of the sizes of all entries.
    pub fn size(&self) -> i64 {
        self.lock().size
    }

    /// All valid entries, those used most recently first. Removes expired ones.
    pub fn entries(&self) -> Vec<(K, V)> {
        let mut inner = self.lock();
        let now = self.options.time_source.now();
        let mut result = Vec::with_capacity(inner.entries.len());
        let mut expired = Vec::new();
        for key in inner.by_access.values().rev() {
            let Some(entry) = inner.entries.get(key) else {
                continue;
            };
            if self.is_expired(entry, now) {
                expired.push(key.clone());
            } else {
                result.push((key.clone(), entry.value.clone()));
            }
        }
        for key in &expired {
            self.remove(&mut inner, key);
        }
        result
    }

    fn is_expired(&self, entry: &Entry<V>, now: DateTime<Utc>) -> bool {
        entry.references == 0
            && entry
                .created
                .is_some_and(|created| now > clock::add(created, self.options.ttl))
    }

    /// Makes an entry the one used most recently, and pins it if the cache does that.
    fn touch(&self, inner: &mut Inner<K, V>, key: &K) {
        let Some(entry) = inner.entries.get_mut(key) else {
            return;
        };
        if self.options.pin {
            entry.references += 1;
            if entry.references == 1 {
                inner.pinned_size += entry.size;
                self.record_pinned(inner.pinned_size);
            }
        }
        inner.by_access.remove(&entry.accessed);
        entry.accessed = inner.next_access;
        inner.next_access += 1;
        inner.by_access.insert(entry.accessed, key.clone());
    }

    fn remove(&self, inner: &mut Inner<K, V>, key: &K) {
        let Some(entry) = inner.entries.remove(key) else {
            return;
        };
        inner.by_access.remove(&entry.accessed);
        inner.size -= entry.size;
        self.record_usage(inner.size);
        defs::CACHE_ENTRY_AGE_ON_EVICTION
            .with(&self.options.metrics)
            .record(age(entry.created, self.options.time_source.now()));
        if let Some(on_evict) = &self.options.on_evict {
            on_evict(&entry.value);
        }
    }

    /// Returns the previous value if there is one.
    fn store(&self, key: K, value: V, replace: bool) -> Result<Option<V>, ServiceError> {
        if self.max_size == 0 {
            return Ok(None);
        }
        let size = (self.options.size)(&value);
        if size > self.max_size {
            return Err(ServiceError::internal(
                "cache item size is larger than max cache capacity",
            ));
        }
        let mut guard = self.lock();
        let inner = &mut *guard;
        let now = self.options.time_source.now();
        let created = (!self.options.ttl.is_zero()).then_some(now);

        if let Some(entry) = inner.entries.get(&key) {
            if !self.is_expired(entry, now) {
                let previous = entry.value.clone();
                if replace {
                    let old_size = entry.size;
                    self.make_space(inner, size - old_size, Some(&key));
                    if inner.size - old_size + size > self.max_size {
                        return Err(cache_full());
                    }
                    if let Some(entry) = inner.entries.get_mut(&key) {
                        entry.value = value.clone();
                        entry.size = size;
                        entry.created = created;
                    }
                    inner.size += size - old_size;
                    self.record_usage(inner.size);
                    if let Some(on_put) = &self.options.on_put {
                        on_put(&value);
                    }
                }
                self.touch(inner, &key);
                return Ok(Some(previous));
            }
            self.remove(inner, &key);
        }

        self.make_space(inner, size, None);
        if inner.size + size > self.max_size {
            return Err(cache_full());
        }
        if let Some(on_put) = &self.options.on_put {
            on_put(&value);
        }
        let entry = Entry {
            value,
            created,
            references: 0,
            size,
            // Not used by any entry; `touch` assigns the position.
            accessed: u64::MAX,
        };
        inner.entries.insert(key.clone(), entry);
        inner.size += size;
        self.touch(inner, &key);
        self.record_usage(inner.size);
        Ok(None)
    }

    /// Evicts entries that are not in use, other than `keep`, until `needed` more fits.
    fn make_space(&self, inner: &mut Inner<K, V>, needed: i64, keep: Option<&K>) {
        let mut position = 0;
        while inner.size + needed > self.max_size {
            let Some((&accessed, key)) = inner.by_access.range(position..).next() else {
                return;
            };
            position = accessed + 1;
            let in_use = inner.entries.get(key).is_some_and(|e| e.references != 0);
            if !in_use && keep != Some(key) {
                let key = key.clone();
                self.remove(inner, &key);
            }
        }
    }

    /// Removes expired entries, starting with those used least recently, up to the first that is
    /// still valid. Returns whether to call it again.
    fn evict_expired(&self, now: DateTime<Utc>, limit: i64) -> bool {
        let mut inner = self.lock();
        for _ in 0..limit {
            let Some(key) = inner.by_access.values().next().cloned() else {
                return false;
            };
            let expired = |entry| self.is_expired(entry, now);
            if !inner.entries.get(&key).is_some_and(expired) {
                return false;
            }
            self.remove(&mut inner, &key);
        }
        limit > 0 && !inner.entries.is_empty()
    }

    fn record_usage(&self, size: i64) {
        defs::CACHE_USAGE
            .with(&self.options.metrics)
            .record(size as f64);
    }

    fn record_pinned(&self, size: i64) {
        defs::CACHE_PINNED_USAGE
            .with(&self.options.metrics)
            .record(size as f64);
    }
}

/// Go records the time since year 1 for entries that do not expire, which its type limits to 292
/// years.
fn age(created: Option<DateTime<Utc>>, now: DateTime<Utc>) -> Duration {
    created.map_or(Duration::MAX, |created| clock::sub(now, created))
}

impl<K, V> Lru<K, V>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Starts to remove expired entries in the background until the cache is dropped, if the
    /// settings enable it now. Later changes of the settings apply too.
    pub fn evict_in_background(
        self: &Arc<Self>,
        settings: impl Fn() -> BackgroundEvict + Send + Sync + 'static,
    ) {
        if settings().enabled {
            tokio::spawn(evict_loop(Arc::downgrade(self), settings));
        }
    }
}

async fn evict_loop<K, V>(cache: Weak<Lru<K, V>>, settings: impl Fn() -> BackgroundEvict)
where
    K: Clone + Eq + Hash,
    V: Clone,
{
    loop {
        let Some(sleep) = cache
            .upgrade()
            .map(|cache| cache.options.time_source.sleep(settings().loop_interval))
        else {
            return;
        };
        sleep.await;
        let Some(cache) = cache.upgrade() else {
            return;
        };
        let settings = settings();
        let now = cache.options.time_source.now();
        while settings.enabled && cache.evict_expired(now, settings.max_entry_per_call) {
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::EventTimeSource;

    #[test]
    fn evicts_what_was_used_least_recently() {
        let cache = Lru::new(2, Options::default());
        assert_eq!(cache.put("a", 1), None);
        cache.put("b", 2);
        assert_eq!(cache.get(&"a"), Some(1));
        cache.put("c", 3);
        assert_eq!(cache.get(&"b"), None);
        assert_eq!(cache.entries(), [("c", 3), ("a", 1)]);
        assert_eq!(cache.put("a", 4), Some(1));
        assert_eq!(cache.put_if_absent("a", 5), Ok(4));
        cache.delete(&"a");
        assert_eq!((cache.get(&"a"), cache.size()), (None, 1));
    }

    #[test]
    fn capacity_counts_sizes() {
        let options = Options {
            size: |v: &i64| *v,
            ..Default::default()
        };
        let cache = Lru::new(10, options);
        cache.put("a", 4);
        cache.put("b", 4);
        cache.put("b", 7);
        assert_eq!(cache.entries(), [("b", 7)]);
        assert!(cache.put_if_absent("c", 11).is_err());
        assert_eq!(cache.size(), 7);
    }

    #[test]
    fn pinned_entries_stay() {
        let time = EventTimeSource::new();
        let options = Options {
            pin: true,
            ttl: Duration::SECOND,
            time_source: Arc::new(time.clone()),
            ..Default::default()
        };
        let cache = Lru::new(1, options);
        assert_eq!(cache.put_if_absent("a", 1), Ok(1));
        time.advance(Duration::MINUTE);
        assert_eq!(cache.get(&"a"), Some(1));
        assert!(
            cache
                .put_if_absent("b", 2)
                .unwrap_err()
                .is_resource_exhausted()
        );
        cache.release(&"a");
        assert!(cache.put_if_absent("b", 2).is_err());
        cache.release(&"a");
        assert_eq!(cache.put_if_absent("b", 2), Ok(2));
        assert_eq!(cache.get(&"a"), None);
    }

    #[tokio::test]
    async fn expired_entries_are_removed_in_the_background() {
        let time = EventTimeSource::new();
        let options = Options {
            ttl: Duration::SECOND,
            time_source: Arc::new(time.clone()),
            ..Default::default()
        };
        let cache = Arc::new(Lru::new(10, options));
        cache.evict_in_background(|| BackgroundEvict {
            enabled: true,
            loop_interval: Duration::MINUTE,
            max_entry_per_call: 1,
        });
        for i in 0..3 {
            cache.put(i, i);
        }
        time.wait_for_timers(1).await;
        time.advance(Duration::MINUTE);
        // The loop sets its next timer once it has finished.
        time.wait_for_timers(1).await;
        assert_eq!(cache.size(), 0);
    }
}
