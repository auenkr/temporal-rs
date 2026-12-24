//! Reads cases that the Go program in `reference/` produced.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::panic::{AssertUnwindSafe, catch_unwind, set_hook, take_hook};
use std::sync::{Mutex, PoisonError};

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
    if text.len() <= 20_000 {
        return text;
    }
    // Both ends, because long inputs start with the part that all cases share.
    let end = text.floor_char_boundary(text.len() - 2000);
    let start = text.floor_char_boundary(500);
    format!("{}...{}", &text[..start], &text[end..])
}

/// Keeps the reports of several tests apart, and guards the panic hook.
static RUNNING: Mutex<()> = Mutex::new(());

/// Checks every line of the file named by the environment variable `variable`. `expected` has the
/// least number of cases of each kind, so that a broken generator does not pass. A panic of `run`
/// counts as a difference and does not end the check.
pub fn check(variable: &str, expected: &[(&str, usize)], run: impl Fn(&str, &Json) -> Json) {
    check_with(variable, expected, |_, _| {}, run);
}

/// Like [`check`]; `normalize` removes differences from the output of Go that have no meaning.
pub fn check_with(
    variable: &str,
    expected: &[(&str, usize)],
    normalize: impl Fn(&str, &mut Json),
    run: impl Fn(&str, &Json) -> Json,
) {
    let _running = RUNNING.lock().unwrap_or_else(PoisonError::into_inner);
    let path = std::env::var(variable).unwrap_or_else(|_| panic!("{variable} is not set"));
    let file = std::fs::File::open(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let mut counts: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    let hook = take_hook();
    set_hook(Box::new(|_| {}));
    for line in BufReader::new(file).lines() {
        let mut case: Json = serde_json::from_str(&line.unwrap()).unwrap();
        let kind = case["kind"].as_str().unwrap().to_owned();
        let kind = kind.as_str();
        normalize(kind, &mut case["out"]);
        let actual =
            catch_unwind(AssertUnwindSafe(|| run(kind, &case["in"]))).unwrap_or_else(|panic| {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied());
                serde_json::json!({ "panic": message })
            });
        let (total, failed) = counts.entry(kind.to_owned()).or_default();
        *total += 1;
        if !same(&actual, &case["out"]) {
            *failed += 1;
            if *failed <= 60 {
                println!(
                    "{kind} differs\n  in:   {}\n  Go:   {}\n  Rust: {}",
                    shorten(&case["in"]),
                    shorten(&case["out"]),
                    shorten(&actual)
                );
            }
        }
    }
    set_hook(hook);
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
