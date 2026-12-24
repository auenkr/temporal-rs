//! Replays the histories of `service/worker/scheduler/testdata`, which Go servers of many versions
//! wrote, as `replay_test.go` does.

use std::{fs, io::Read, path::PathBuf, sync::Arc};

use flate2::read::GzDecoder;
use serde_json::Value;
use temporal_common::metrics::Handler;
use temporal_persistence::serialization::json;
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    history::v1::{History, history_event::Attributes},
};
use temporal_schedule::{DEFAULT_WARN_ITERATIONS, SpecBuilder};
use temporal_worker::scheduler::{Settings, register_workflow};
use temporal_workflow::{Registry, replay};

fn screaming(name: &str) -> String {
    let mut result = String::new();
    for c in name.chars() {
        if c.is_ascii_uppercase() && !result.is_empty() {
            result.push('_');
        }
        result.push(c.to_ascii_uppercase());
    }
    result
}

/// Old servers wrote the names of enum values without their prefix. Go's `HistoryFromJSON` reads
/// both.
fn rename_enums(json: &mut Value) {
    match json {
        Value::Array(values) => values.iter_mut().for_each(rename_enums),
        Value::Object(fields) => {
            for (name, value) in fields {
                let prefix = match name.as_str() {
                    "eventType" => "EVENT_TYPE_",
                    "kind" => "TASK_QUEUE_KIND_",
                    _ => "",
                };
                match value {
                    Value::String(text) if !prefix.is_empty() && !text.starts_with(prefix) => {
                        *text = format!("{prefix}{}", screaming(text));
                    }
                    value => rename_enums(value),
                }
            }
        }
        _ => {}
    }
}

fn histories() -> Vec<(String, History)> {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../go/service/worker/scheduler/testdata");
    let mut histories = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().into_string().unwrap();
        if !name.starts_with("replay_") || !name.ends_with(".json.gz") {
            continue;
        }
        let mut data = Vec::new();
        GzDecoder::new(fs::File::open(entry.path()).unwrap())
            .read_to_end(&mut data)
            .unwrap();
        let mut json = serde_json::from_slice(&data).unwrap();
        rename_enums(&mut json);
        let history = json::decode(&serde_json::to_vec(&json).unwrap(), true)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        histories.push((name, history));
    }
    assert!(histories.len() >= 19, "histories are missing");
    histories.sort_by(|a, b| a.0.cmp(&b.0));
    histories
}

async fn replay_with(max_iterations: i64, history: History) -> Result<(), String> {
    let specs = SpecBuilder::new(|| DEFAULT_WARN_ITERATIONS, move || max_iterations);
    let mut registry = Registry::new();
    register_workflow(
        &mut registry,
        Settings::default(),
        Arc::new(specs),
        &Handler::noop(),
    );
    let execution = WorkflowExecution {
        workflow_id: "ReplayId".to_owned(),
        run_id: "replay".to_owned(),
    };
    let result = replay(Arc::new(registry), "ReplayNamespace", execution, history).await;
    result.map_err(|error| error.to_string())
}

async fn replay_all(max_iterations: i64) {
    let mut failures = Vec::new();
    for (name, history) in histories() {
        let events = history.events.len();
        match replay_with(max_iterations, history).await {
            Ok(()) => println!("{name}: {events} events"),
            Err(error) => failures.push(format!("{name}: {error}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn replays_the_histories_of_go() {
    replay_all(0).await;
}

/// The recorded times count, whatever the limits are.
#[tokio::test]
async fn replays_do_not_depend_on_the_limits() {
    replay_all(i64::MAX).await;
    replay_all(1000).await;
}

/// The other tests would prove nothing if replays never failed.
#[tokio::test]
async fn changed_histories_do_not_replay() {
    for (name, mut history) in histories() {
        let marker =
            history
                .events
                .iter_mut()
                .rev()
                .find_map(|event| match &mut event.attributes {
                    Some(Attributes::MarkerRecordedEventAttributes(marker))
                        if marker.marker_name == "SideEffect" =>
                    {
                        Some(marker)
                    }
                    _ => None,
                });
        let Some(marker) = marker else { continue };
        marker.marker_name = "Version".to_owned();
        assert!(replay_with(0, history).await.is_err(), "{name}");
    }
}
