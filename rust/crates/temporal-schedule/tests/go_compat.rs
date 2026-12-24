//! Compares this crate with the Go server. `reference/` has the program that writes the cases;
//! `schedule-compat.yml` runs it and this test.

use std::{
    env,
    fs::File,
    io::{BufRead, BufReader},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::DateTime;
use prost::Message;
use serde_json::{Value as Json, json};
use temporal_proto::temporal::api::schedule::v1::ScheduleSpec;
use temporal_schedule::{SpecBuilder, clean_spec};

fn spec(value: &Json) -> ScheduleSpec {
    let data = STANDARD.decode(value.as_str().unwrap()).unwrap();
    ScheduleSpec::decode(data.as_slice()).unwrap()
}

/// What differs, if anything.
fn compare(case: &Json) -> Option<String> {
    let differs = |what: &str, actual: String| Some(format!("{what}: Rust has {actual}"));
    let (warn, max) = (case["warn"].as_i64()?, case["max"].as_i64()?);
    let input = spec(&case["spec"]);
    let compiled = match SpecBuilder::new(move || warn, move || max).compile(&input) {
        Err(error) if case["error"] == error.to_string() => return None,
        Err(error) => return differs("error", format!("{error:?}")),
        Ok(_) if !case["error"].is_null() => return differs("error", "none".into()),
        Ok(compiled) => compiled,
    };
    let mut canonical = compiled.canonical_form().clone();
    if canonical != spec(&case["canonical"]) {
        return differs("canonical", format!("{canonical:?}"));
    }
    clean_spec(&mut canonical);
    if canonical != spec(&case["cleaned"]) {
        return differs("cleaned", format!("{canonical:?}"));
    }
    if case["removed"] != compiled.duplicates_removed() {
        return differs("removed", compiled.duplicates_removed().to_string());
    }
    for search in case["searches"].as_array().into_iter().flatten() {
        let after = &search["after"];
        let nanos = after[1].as_u64().unwrap() as u32;
        let after = DateTime::from_timestamp(after[0].as_i64().unwrap(), nanos).unwrap();
        let (times, warning, limit) =
            match compiled.next_time(search["seed"].as_str().unwrap(), after) {
                Err(_) => (None, true, true),
                Ok(next) => (next.times, next.compute_limit_warning, false),
            };
        let times = times.map(|(nominal, next)| [nominal, next].map(|t| t.timestamp_millis()));
        let actual = json!({
            "seed": search["seed"],
            "after": search["after"],
            "times": times,
            "warning": warning,
            "limit": limit,
        });
        if actual != *search {
            return differs(&format!("search {search}"), actual.to_string());
        }
    }
    None
}

#[test]
#[ignore = "schedule-compat.yml generates the cases with Go"]
fn same_as_go() {
    let file = File::open(env::var("SCHEDULE_VECTORS").unwrap()).unwrap();
    let (mut cases, mut errors, mut searches, mut found, mut failures) = (0, 0, 0, 0, 0);
    for line in BufReader::new(file).lines() {
        let case: Json = serde_json::from_str(&line.unwrap()).unwrap();
        cases += 1;
        errors += usize::from(!case["error"].is_null());
        let results = case["searches"].as_array().map_or(&[][..], Vec::as_slice);
        searches += results.len();
        found += results.iter().filter(|r| !r["times"].is_null()).count();
        if let Some(difference) = compare(&case) {
            failures += 1;
            if failures <= 20 {
                println!("{difference}\n  Go: error {}", case["error"]);
                println!("  spec {:?}", spec(&case["spec"]));
            }
        }
    }
    println!(
        "{cases} specs, {errors} invalid, {searches} searches, {found} found, {failures} differ"
    );
    assert_eq!(failures, 0);
    // The generator still covers valid and invalid specs, and searches with and without a result.
    assert!(errors > 3_000 && cases - errors > 30_000);
    assert!(found > 200_000 && searches - found > 3_000);
}
