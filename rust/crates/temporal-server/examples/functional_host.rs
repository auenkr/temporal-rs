//! Runs services for Go's functional tests, which live in the process of the other services.
//!
//! `functional_host CONFIG SERVICE[,SERVICE] SERVICE=ADDRESS[,SERVICE=ADDRESS]` takes the addresses
//! of all services instead of looking for them. Every line of the standard input is a dynamic
//! config file on its own, in JSON, with all values of the keys that have changed. The answer `ok`
//! means that they are in effect. The answer `ready` means that the services have started. They
//! stop at the end of the input. See `evals/functional` and `doc/memory/functional-tests.md`.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::ExitCode;
use std::sync::{Arc, PoisonError, RwLock};

use temporal_config::Source;
use temporal_dynamicconfig::client::{ClientSubscription, ClientUpdate, Notifier};
use temporal_dynamicconfig::{Client, ValueMap, Values, yaml_loader};
use temporal_membership::ServiceName;
use temporal_server::services::Implementations;
use temporal_server::startup::{Overrides, run_with};
use tokio::sync::oneshot;

/// The dynamic config of the test process.
#[derive(Default)]
struct Mirror {
    values: RwLock<HashMap<String, Arc<Values>>>,
    notifier: Notifier,
}

impl Mirror {
    fn update(&self, line: &str) -> Result<(), String> {
        let loaded = yaml_loader::load(line);
        if !loaded.errors.is_empty() {
            return Err(loaded.errors.join("; "));
        }
        for warning in loaded.warnings {
            tracing::warn!("dynamic config: {warning}");
        }
        let changed: ValueMap = loaded.values;
        {
            let mut values = self.values.write().unwrap_or_else(PoisonError::into_inner);
            for (key, list) in &changed {
                if list.is_empty() {
                    values.remove(key);
                } else {
                    values.insert(key.clone(), list.clone());
                }
            }
        }
        self.notifier.publish(&changed);
        Ok(())
    }
}

impl Client for Mirror {
    fn get_value(&self, key: &str) -> Option<Arc<Values>> {
        let values = self.values.read().unwrap_or_else(PoisonError::into_inner);
        values.get(key).cloned()
    }

    fn subscribe(&self, update: ClientUpdate) -> Option<ClientSubscription> {
        Some(self.notifier.subscribe(update))
    }
}

fn answer(text: &str) {
    let mut out = std::io::stdout().lock();
    // Nobody reads it if the test process has ended. Then the input ends, too.
    let _ = writeln!(out, "{text}").and_then(|()| out.flush());
}

fn follow(lines: impl Iterator<Item = std::io::Result<String>>, mirror: &Mirror) {
    for line in lines.map_while(Result::ok) {
        match mirror.update(&line) {
            Ok(()) => answer("ok"),
            Err(error) => answer(&format!("cannot apply {line}: {error}")),
        }
    }
}

fn hosts(list: &str) -> Result<HashMap<ServiceName, Vec<String>>, String> {
    let mut hosts: HashMap<ServiceName, Vec<String>> = HashMap::new();
    for entry in list.split(',') {
        let (name, address) = entry
            .split_once('=')
            .ok_or_else(|| format!("no address in {entry}"))?;
        let name = name.parse::<ServiceName>().map_err(|e| e.to_string())?;
        hosts.entry(name).or_default().push(address.to_owned());
    }
    Ok(hosts)
}

fn run(args: &[String]) -> Result<(), String> {
    let [path, services, addresses] = args else {
        return Err("usage: functional_host CONFIG SERVICES ADDRESSES".into());
    };
    let mut config =
        temporal_config::load(&Source::File(path.into())).map_err(|e| e.to_string())?;
    config.validate().map_err(|e| e.to_string())?;
    let names = services
        .split(',')
        .map(|name| name.parse::<ServiceName>().map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    temporal_common::log::init(&config.log).map_err(|e| e.to_string())?;

    let mirror = Arc::new(Mirror::default());
    let overrides = Overrides {
        dynamic_config: Some(mirror.clone()),
        static_hosts: Some(hosts(addresses)?),
    };
    // Unlike its lock, the input itself can go to another thread.
    let mut lines = BufReader::new(std::io::stdin()).lines();
    let first = lines
        .next()
        .and_then(Result::ok)
        .ok_or("no dynamic config")?;
    mirror.update(&first)?;
    answer("ok");
    let (ended, end) = oneshot::channel::<()>();
    std::thread::spawn(move || {
        follow(lines, &mirror);
        drop(ended);
    });

    let runtime = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    let result = runtime.block_on(async {
        let stop = async {
            answer("ready");
            let _ = end.await;
        };
        run_with(config, &names, true, &Implementations, overrides, stop).await
    });
    runtime.shutdown_background();
    result
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
