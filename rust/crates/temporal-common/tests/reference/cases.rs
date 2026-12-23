//! Reads cases that the Go program in `reference/` produced.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};

use serde_json::Value as Json;

/// Numbers are equal if their values are: Go writes `1.0` as `1`.
fn same(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::Number(a), Json::Number(b)) => {
            a == b || ((a.is_f64() || b.is_f64()) && a.as_f64() == b.as_f64())
        }
        (Json::Array(a), Json::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Json::Object(a), Json::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, a)| b.get(k).is_some_and(|b| same(a, b)))
        }
        _ => a == b,
    }
}

fn shorten(json: &Json) -> String {
    let text = json.to_string();
    if text.chars().count() <= 1500 {
        return text;
    }
    text.chars().take(1500).chain("...".chars()).collect()
}

/// Checks every line of the file named by the environment variable `variable`. `expected` has the
/// least number of cases of each kind, so that a broken generator does not pass.
pub fn check(variable: &str, expected: &[(&str, usize)], run: impl Fn(&str, &Json) -> Json) {
    let path = std::env::var(variable).unwrap_or_else(|_| panic!("{variable} is not set"));
    let file = std::fs::File::open(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let mut counts: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    for line in BufReader::new(file).lines() {
        let case: Json = serde_json::from_str(&line.unwrap()).unwrap();
        let kind = case["kind"].as_str().unwrap();
        let actual = run(kind, &case["in"]);
        let (total, failed) = counts.entry(kind.to_owned()).or_default();
        *total += 1;
        if !same(&actual, &case["out"]) {
            *failed += 1;
            if *failed <= 10 {
                println!(
                    "{kind} differs\n  in:   {}\n  Go:   {}\n  Rust: {}",
                    shorten(&case["in"]),
                    shorten(&case["out"]),
                    shorten(&actual)
                );
            }
        }
    }
    for (kind, (total, failed)) in &counts {
        println!("{kind}: compared {total} cases, {failed} differ");
    }
    for (kind, least) in expected {
        let total = counts.get(*kind).map_or(0, |(total, _)| *total);
        assert!(total >= *least, "only {total} cases of {kind}");
    }
    assert_eq!(counts.len(), expected.len(), "unexpected kinds of cases");
    assert!(counts.values().all(|(_, failed)| *failed == 0));
}
