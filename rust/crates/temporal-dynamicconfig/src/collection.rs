use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::client::{Client, ClientSubscription};
use crate::setting::{Setting, SettingType};
use crate::values::Values;
use crate::{Constraints, ConstraintsRef, Precedence, keys};

const LOGGED_ERRORS: u64 = 1000;

/// Looks up settings in a [`Client`] and tells subscribers about changes.
pub struct Collection {
    client: Arc<dyn Client>,
    errors: AtomicU64,
    subscriptions: Mutex<Subscriptions>,
    runtime: OnceLock<Handle>,
    updates: Mutex<Updates>,
}

type Update = Box<dyn FnMut(&Collection, Option<&Values>) + Send>;

#[derive(Default)]
struct Subscriptions {
    next_id: u64,
    by_key: HashMap<&'static str, BTreeMap<u64, Update>>,
}

/// Where the collection learns about changes.
#[derive(Default)]
enum Updates {
    #[default]
    Stopped,
    Client(#[allow(dead_code, reason = "cancels when dropped")] ClientSubscription),
    Poll(JoinHandle<()>),
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Collection {
    /// Lookups work at once, subscriptions after [`Collection::start`].
    pub fn new(client: Arc<dyn Client>) -> Arc<Self> {
        Arc::new(Self {
            client,
            errors: AtomicU64::new(0),
            subscriptions: Mutex::default(),
            runtime: OnceLock::new(),
            updates: Mutex::default(),
        })
    }

    /// All settings have their defaults.
    pub fn noop() -> Arc<Self> {
        Self::new(Arc::new(crate::client::StaticClient::default()))
    }

    pub fn client(&self) -> &dyn Client {
        &*self.client
    }

    /// Starts delivering changes. Must run inside a Tokio runtime.
    pub fn start(self: &Arc<Self>) {
        let runtime = self.runtime.get_or_init(Handle::current);
        let weak = Arc::downgrade(self);
        let subscription = self.client.subscribe(Box::new(move |changed| {
            if let Some(collection) = weak.upgrade() {
                collection.keys_changed(changed);
            }
        }));
        *lock(&self.updates) = match subscription {
            Some(subscription) => Updates::Client(subscription),
            None => Updates::Poll(runtime.spawn(poll(Arc::downgrade(self)))),
        };
    }

    pub fn stop(&self) {
        if let Updates::Poll(task) = std::mem::take(&mut *lock(&self.updates)) {
            task.abort();
        }
    }

    /// Completes when no update is being dispatched, for deadlock detection.
    pub fn ping(&self) {
        drop(lock(&self.subscriptions));
    }

    fn keys_changed(&self, changed: &crate::values::ValueMap) {
        let mut subscriptions = lock(&self.subscriptions);
        for (key, values) in changed {
            if let Some(updates) = subscriptions.by_key.get_mut(key.as_str()) {
                for update in updates.values_mut() {
                    update(self, Some(values));
                }
            }
        }
    }

    fn poll_once(&self) {
        let mut subscriptions = lock(&self.subscriptions);
        for (key, updates) in &mut subscriptions.by_key {
            let values = self.client.get_value(key);
            for update in updates.values_mut() {
                update(self, values.as_deref());
            }
        }
    }

    /// Whether to log one more conversion error: the first thousand and then every thousandth.
    pub(crate) fn throttle_log(&self) -> bool {
        let count = self.errors.fetch_add(1, Ordering::Relaxed);
        count < LOGGED_ERRORS || count.is_multiple_of(LOGGED_ERRORS)
    }

    pub(crate) fn subscribe<T: SettingType, P: Precedence>(
        self: &Arc<Self>,
        setting: &'static Setting<T, P>,
        precedence: Vec<Constraints>,
        callback: impl FnMut(T) + Send + 'static,
    ) -> (T, Subscription) {
        fn borrow(precedence: &[Constraints]) -> Vec<ConstraintsRef<'_>> {
            precedence.iter().map(Constraints::as_ref).collect()
        }
        // The lock keeps updates out until the subscription exists.
        let mut subscriptions = lock(&self.subscriptions);
        let values = self.client.get_value(setting.key());
        let (initial, mut last) = setting.resolve(self, values.as_deref(), &borrow(&precedence));
        let delivery = Arc::new(Delivery {
            callback: Mutex::new(Box::new(callback)),
            state: Mutex::new(DeliveryState {
                pending: None,
                running: false,
            }),
        });
        let update: Update = Box::new(move |collection, values| {
            let (value, raw) = setting.resolve(collection, values, &borrow(&precedence));
            if raw != last {
                last = raw;
                collection.deliver(&delivery, value);
            }
        });
        subscriptions.next_id += 1;
        let id = subscriptions.next_id;
        subscriptions
            .by_key
            .entry(setting.key())
            .or_default()
            .insert(id, update);
        let subscription = Subscription {
            source: Some((Arc::downgrade(self), setting.key(), id)),
        };
        (initial, subscription)
    }

    fn deliver<T: Send + 'static>(&self, delivery: &Arc<Delivery<T>>, value: T) {
        {
            let mut state = lock(&delivery.state);
            state.pending = Some(value);
            if std::mem::replace(&mut state.running, true) {
                return;
            }
        }
        let delivery = delivery.clone();
        let run = move || {
            loop {
                let value = {
                    let mut state = lock(&delivery.state);
                    let Some(value) = state.pending.take() else {
                        state.running = false;
                        return;
                    };
                    value
                };
                lock(&delivery.callback)(value);
            }
        };
        match self.runtime.get() {
            Some(runtime) => drop(runtime.spawn_blocking(run)),
            // Updates only arrive after `start`, which sets the runtime.
            None => run(),
        }
    }
}

impl Drop for Collection {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Delivery<T> {
    callback: Mutex<Box<dyn FnMut(T) + Send>>,
    state: Mutex<DeliveryState<T>>,
}

struct DeliveryState<T> {
    pending: Option<T>,
    running: bool,
}

async fn poll(collection: Weak<Collection>) {
    loop {
        let Some(interval) = collection.upgrade().map(|c| {
            keys::DYNAMIC_CONFIG_SUBSCRIPTION_POLL_INTERVAL
                .get(&c)
                .get()
        }) else {
            return;
        };
        tokio::time::sleep(interval.to_std()).await;
        let Some(collection) = collection.upgrade() else {
            return;
        };
        collection.poll_once();
    }
}

/// Stops the callbacks when dropped. A call that already started still completes.
#[derive(Default)]
#[must_use = "dropping a subscription cancels it"]
pub struct Subscription {
    source: Option<(Weak<Collection>, &'static str, u64)>,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let Some((collection, key, id)) = self.source.take() else {
            return;
        };
        if let Some(collection) = collection.upgrade() {
            let removed = lock(&collection.subscriptions)
                .by_key
                .get_mut(key)
                .and_then(|s| s.remove(&id));
            // Dropping the callback may run arbitrary code, so do it without the lock.
            drop(removed);
        }
    }
}
