//! Compares with the Go server. `.github/workflows/common-compat.yml` creates the cases.

#[path = "../../temporal-common/tests/reference/cases.rs"]
mod cases;

use std::sync::Arc;

use chrono::DateTime;
use serde::de::DeserializeOwned;
use serde_json::{Value as Json, json};
use temporal_common::go::Time;
use temporal_dynamicconfig::{
    Collection, Constraints, GradualChange, StaticClient, find, gradual, yaml_loader,
};

fn parse<T: DeserializeOwned>(input: &Json) -> T {
    serde_json::from_value(input.clone()).unwrap()
}

#[test]
#[ignore = "needs cases from the Go server"]
fn settings_match_go() {
    let expected = [
        ("setting", 11_000),
        ("gradual_change", 5_000),
        ("rollout", 5_000),
    ];
    cases::check("SETTINGS_CASES", &expected, |kind, input| match kind {
        "setting" => setting(input),
        "gradual_change" => gradual_change(input),
        "rollout" => {
            let (key, percent): (String, i64) = parse(input);
            json!(gradual::rollout_accepts(key.as_bytes(), percent))
        }
        _ => panic!("unknown kind {kind}"),
    });
}

fn setting(input: &Json) -> Json {
    let setting = find(input["key"].as_str().unwrap()).expect("setting exists");
    let loaded = yaml_loader::load(input["yaml"].as_str().unwrap());
    let mut out = json!({
        "errors": loaded.errors.len(),
        "warnings": loaded.warnings.len(),
    });
    if loaded.errors.is_empty() {
        let collection = Collection::new(Arc::new(StaticClient::new(loaded.values)));
        let lookups = input["lookups"].as_array().map_or(&[][..], Vec::as_slice);
        out["values"] = lookups
            .iter()
            .map(|l| setting.lookup(&collection, &constraints(l)).to_json())
            .collect();
    }
    out
}

fn constraints(input: &Json) -> Constraints {
    let text = |name: &str| input[name].as_str().unwrap_or_default().to_owned();
    let number = |name: &str| input[name].as_i64().unwrap_or_default() as i32;
    Constraints {
        namespace: text("namespace"),
        namespace_id: text("namespace_id"),
        task_queue_name: text("task_queue_name"),
        destination: text("destination"),
        chasm_task_type: text("chasm_task_type"),
        task_queue_type: number("task_queue_type"),
        shard_id: number("shard_id"),
        task_type: number("task_type"),
    }
}

fn gradual_change(input: &Json) -> Json {
    let time = |nanos: i64| -> Time { DateTime::from_timestamp_nanos(nanos).fixed_offset() };
    let (start, end, key, ask): (i64, i64, String, Vec<i64>) = parse(input);
    let change = GradualChange {
        old: 1,
        new: 2,
        start: time(start),
        end: time(end),
    };
    let when = change.when(key.as_bytes()).timestamp_nanos_opt().unwrap();
    let values: Vec<i32> = ask
        .iter()
        .map(|at| change.value(key.as_bytes(), time(*at)))
        .collect();
    json!({ "when": when, "values": values })
}
