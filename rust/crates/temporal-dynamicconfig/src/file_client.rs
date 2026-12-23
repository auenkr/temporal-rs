use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::SystemTime;

use temporal_common::go::Duration;
use temporal_common::metrics::{self, GaugeDef, Unit};
use tokio::task::JoinHandle;

use crate::client::{Client, ClientSubscription, ClientUpdate, Notifier};
use crate::values::{ConstrainedValue, ValueMap, Values};
use crate::yaml_loader;

const MIN_POLL_INTERVAL: Duration = Duration::from_secs(5);
/// One while the file on disk could not be loaded.
const UPDATE_FAILURE: GaugeDef = GaugeDef::new("dynamic_config_update_failure", "", Unit::None);

temporal_common::yaml_struct! {
    /// The `dynamicConfigClient` section of the server configuration.
    #[derive(Eq)]
    pub struct FileBasedClientConfig {
        pub filepath: String = "filepath",
        /// At least five seconds.
        pub poll_interval: Duration = "pollInterval",
    }
}

/// Reads a YAML file and checks periodically whether it changed.
pub struct FileBasedClient {
    path: PathBuf,
    values: RwLock<Arc<ValueMap>>,
    last_checked: Mutex<Option<SystemTime>>,
    metrics: RwLock<metrics::Handler>,
    notifier: Notifier,
    poller: Mutex<Option<JoinHandle<()>>>,
}

impl FileBasedClient {
    /// Loads the file and starts polling. Must run inside a Tokio runtime.
    pub fn new(
        config: &FileBasedClientConfig,
        metrics: metrics::Handler,
    ) -> Result<Arc<Self>, String> {
        let client = Arc::new(Self {
            path: config.filepath.clone().into(),
            values: RwLock::default(),
            last_checked: Mutex::default(),
            metrics: RwLock::new(metrics),
            notifier: Notifier::default(),
            poller: Mutex::default(),
        });
        let invalid = |e: String| format!("unable to validate dynamic config: {e}");
        client
            .modified()
            .map_err(|e| invalid(format!("dynamic config: {}: {e}", config.filepath)))?;
        if config.poll_interval < MIN_POLL_INTERVAL {
            return Err(invalid(format!(
                "poll interval should be at least {MIN_POLL_INTERVAL}"
            )));
        }
        client
            .update()
            .map_err(|e| format!("unable to read dynamic config: {e}"))?;

        let weak = Arc::downgrade(&client);
        let interval = config.poll_interval.to_std();
        let poller = tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let Some(client) = weak.upgrade() else {
                    return;
                };
                let updated = tokio::task::spawn_blocking(move || client.update()).await;
                if let Ok(Err(error)) = updated {
                    tracing::error!(error, "Unable to update dynamic config.");
                }
            }
        });
        *client.poller.lock().unwrap_or_else(PoisonError::into_inner) = Some(poller);
        Ok(client)
    }

    /// Replaces the metrics handler, which may not exist yet when the client is created.
    pub fn set_metrics_handler(&self, handler: metrics::Handler) {
        *self.metrics.write().unwrap_or_else(PoisonError::into_inner) = handler;
    }

    /// Stops polling.
    pub fn stop(&self) {
        if let Some(poller) = self
            .poller
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            poller.abort();
        }
    }

    fn modified(&self) -> io::Result<SystemTime> {
        std::fs::metadata(&self.path)?.modified()
    }

    /// Loads the file if it changed since the last successful check. Polling calls this.
    pub fn update(&self) -> Result<(), String> {
        let mut last_checked = self
            .last_checked
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let in_file = |e: io::Error| format!("dynamic config file: {}: {e}", self.path.display());
        let result = self.modified().map_err(in_file).and_then(|modified| {
            if last_checked.is_some_and(|last| modified <= last) {
                return Ok(());
            }
            let contents = std::fs::read(&self.path).map_err(in_file)?;
            // A file that cannot be parsed is not read again until it changes.
            *last_checked = Some(modified);
            self.load(&String::from_utf8_lossy(&contents))
        });
        let failed = if result.is_err() { 1.0 } else { 0.0 };
        let metrics = self
            .metrics
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        UPDATE_FAILURE.with(&metrics).record(failed);
        result
    }

    fn load(&self, contents: &str) -> Result<(), String> {
        let loaded = yaml_loader::load(contents);
        for error in &loaded.errors {
            tracing::error!(error, "dynamic config error");
        }
        for warning in &loaded.warnings {
            tracing::warn!(error = warning, "dynamic config warning");
        }
        if !loaded.errors.is_empty() {
            return Err(format!(
                "loading dynamic config failed: {} errors, {} warnings",
                loaded.errors.len(),
                loaded.warnings.len()
            ));
        }
        let new = Arc::new(loaded.values);
        let old = std::mem::replace(
            &mut *self.values.write().unwrap_or_else(PoisonError::into_inner),
            new.clone(),
        );
        let changed = diff(&old, &new, |line| tracing::info!("{line}"));
        tracing::info!("Updated dynamic config");
        self.notifier.publish(&changed);
        Ok(())
    }
}

impl Client for FileBasedClient {
    fn get_value(&self, key: &str) -> Option<Arc<Values>> {
        self.values
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    fn subscribe(&self, update: ClientUpdate) -> Option<ClientSubscription> {
        Some(self.notifier.subscribe(update))
    }
}

impl Drop for FileBasedClient {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The keys whose values differ, with empty lists for removed ones. Describes each difference.
pub fn diff(old: &ValueMap, new: &ValueMap, mut log: impl FnMut(String)) -> ValueMap {
    let mut changed = ValueMap::new();
    for (key, new) in new {
        match old.get(key) {
            None => {
                for value in new.iter() {
                    log(describe(key, None, Some(value)));
                }
            }
            Some(old) => {
                if !diff_values(key, old, new, &mut log) {
                    continue;
                }
            }
        }
        changed.insert(key.clone(), new.clone());
    }
    for (key, old) in old {
        if !new.contains_key(key) {
            for value in old.iter() {
                log(describe(key, Some(value), None));
            }
            changed.insert(key.clone(), Arc::default());
        }
    }
    changed
}

fn diff_values(key: &str, old: &Values, new: &Values, log: &mut impl FnMut(String)) -> bool {
    let mut changed = false;
    let mut note = |old, new| {
        log(describe(key, old, new));
        changed = true;
    };
    for before in old.iter() {
        let mut matches = new
            .iter()
            .filter(|v| v.constraints() == before.constraints())
            .peekable();
        if matches.peek().is_none() {
            note(Some(before), None);
        }
        for after in matches.filter(|v| v.raw() != before.raw()) {
            note(Some(before), Some(after));
        }
    }
    for after in new.iter() {
        if !old.iter().any(|v| v.constraints() == after.constraints()) {
            note(None, Some(after));
        }
    }
    changed
}

fn describe(key: &str, old: Option<&ConstrainedValue>, new: Option<&ConstrainedValue>) -> String {
    let show = |value: Option<&ConstrainedValue>| match value {
        None => "nil".to_owned(),
        Some(v) => format!(
            "{{ constraints: {{{}}} value: {} }}",
            v.constraints().describe(),
            v.raw()
        ),
    };
    format!(
        "dynamic config changed for the key: {key} oldValue: {} newValue: {}",
        show(old),
        show(new)
    )
}
