//! Compares values that are stored, exchanged or used for routing with the Go server.
//! `reference/generate.sh` creates the cases.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{Value as Json, json};
use temporal_common::tqid::TaskQueueFamily;
use temporal_matching::bits::BitSet;
use temporal_matching::compact8;
use temporal_matching::fair_level::FairLevel;
use temporal_matching::fairness::{effective_weight, stride};
use temporal_matching::limiter::{Params, Ready};
use temporal_matching::queue_key::{QueueKey, QueueVersion};
use temporal_matching::version_rules::find_assignment_build_id;
use temporal_matching::version_sets::hash_build_id;
use temporal_proto::temporal::api::common::v1::Priority;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::{
    BuildIdAssignmentRule, RampByPercentage, build_id_assignment_rule::Ramp,
};
use temporal_proto::temporal::server::api::persistence::v1::AssignmentRule;

/// The least number of cases of each kind, so that a broken generator does not pass.
const KINDS: [(&str, usize); 10] = [
    ("queue_name", 10_000),
    ("build_id_hash", 10_000),
    ("ramp", 10_000),
    ("compact8", 10_000),
    ("weight", 10_000),
    ("next_level", 10_000),
    ("limiter", 2_000),
    ("bits", 2_000),
    ("stats_split", 2_000),
    ("activity_poll", 2_000),
];

#[test]
#[ignore = "needs cases from the Go server"]
fn matches_go() {
    let path = std::env::var("REFERENCE_CASES").expect("REFERENCE_CASES is not set");
    let file = std::fs::File::open(path).unwrap();
    let mut counts: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    for line in BufReader::new(file).lines() {
        let case: Json = serde_json::from_str(&line.unwrap()).unwrap();
        let kind = case["kind"].as_str().unwrap();
        let actual = run(kind, &case["in"]);
        let (total, failed) = counts.entry(kind.to_owned()).or_default();
        *total += 1;
        if actual != case["out"] {
            *failed += 1;
            if *failed <= 5 {
                println!(
                    "{kind} differs\n  in:   {}\n  Go:   {}\n  Rust: {actual}",
                    case["in"], case["out"]
                );
            }
        }
    }
    for (kind, (total, failed)) in &counts {
        println!("{kind}: compared {total} cases, {failed} differ");
    }
    for (kind, least) in KINDS {
        let total = counts.get(kind).map_or(0, |(total, _)| *total);
        assert!(total >= least, "only {total} cases of {kind}");
    }
    assert!(counts.values().all(|(_, failed)| *failed == 0));
}

fn parse<T: DeserializeOwned>(input: &Json) -> T {
    serde_json::from_value(input.clone()).unwrap()
}

fn run(kind: &str, input: &Json) -> Json {
    match kind {
        "queue_name" => queue_name(input),
        "stats_split" => stats_split(input),
        "activity_poll" => activity_poll(input),
        "build_id_hash" => json!(hash_build_id(input.as_str().unwrap())),
        "ramp" => ramp(input),
        "compact8" => {
            let (value, previous): (i64, u8) = parse(input);
            json!([
                compact8::encode(value),
                compact8::update(value, previous),
                compact8::decode(previous),
            ])
        }
        "weight" => {
            let priority = Priority {
                fairness_weight: f32::from_bits(parse(input)),
                ..Default::default()
            };
            let weight = effective_weight(&BTreeMap::new(), Some(&priority));
            let shown = if weight.is_nan() {
                json!("NaN")
            } else {
                json!(weight.to_bits())
            };
            json!([shown, stride(weight)])
        }
        "next_level" => {
            let (pass, id) = parse(input);
            let next = FairLevel::new(pass, id).next();
            json!([next.pass, next.id])
        }
        "limiter" => limiter(input),
        "bits" => {
            let steps: Vec<(i32, i32)> = parse(input);
            let mut set = BitSet::default();
            let after = |(bit, clear)| {
                if clear == 1 {
                    set.clear(bit);
                } else {
                    set.set(bit);
                }
                let mut out = vec![set.len() as u64];
                out.extend(&set.0);
                out
            };
            json!(steps.into_iter().map(after).collect::<Vec<_>>())
        }
        _ => panic!("unknown kind {kind}"),
    }
}

fn queue_name(input: &Json) -> Json {
    let (name, partition, form, version, build_id): (String, i64, u8, String, String) =
        parse(input);
    let version = match form {
        0 => QueueVersion::Unversioned,
        1 => QueueVersion::version_set(&version),
        2 => QueueVersion::build_id(&build_id),
        _ => QueueVersion::deployment(&version, &build_id),
    };
    let queue = TaskQueueFamily::unchecked("ns", &name).task_queue(TaskQueueType::Activity);
    let key = QueueKey::new(queue.normal_partition(partition), version);
    json!([
        key.persistence_name(),
        key.version.is_versioned(),
        key.version.metric_tag(),
    ])
}

fn ramp(input: &Json) -> Json {
    let (run_id, percentages): (String, Vec<u32>) = parse(input);
    let rules: Vec<_> = (0..)
        .zip(percentages)
        .map(|(i, bits): (i32, u32)| AssignmentRule {
            rule: Some(BuildIdAssignmentRule {
                target_build_id: i.to_string(),
                ramp: Some(Ramp::PercentageRamp(RampByPercentage {
                    ramp_percentage: f32::from_bits(bits),
                })),
            }),
            ..Default::default()
        })
        .collect();
    json!(find_assignment_build_id(&rules, &run_id))
}

fn limiter(input: &Json) -> Json {
    let (rate, burst, by, steps): (u64, u64, u32, Vec<(u8, i64, i64)>) = parse(input);
    let params = Params::new(f64::from_bits(rate), Duration::from_nanos(burst));
    let divided = params.divide_interval(f32::from_bits(by));
    let mut out = vec![
        params.interval,
        params.burst,
        divided.interval,
        divided.burst,
    ];
    let mut ready = Ready::default();
    for (step, now, used) in steps {
        let p = if step & 1 == 1 { divided } else { params };
        ready = if step & 2 == 2 {
            ready.clip(p, now, used)
        } else {
            ready.consume(p, now, used)
        };
        out.extend([ready.0, ready.delay(now), ready.available(p, now).into()]);
    }
    json!(out)
}

fn stats_split(input: &Json) -> Json {
    use temporal_proto::temporal::api::taskqueue::v1::TaskQueueStats;

    let pct = f32::from_bits(parse(&input[0]));
    let (count, seconds, add, dispatch, limited): (i64, i64, u32, u32, bool) = parse(&input[1]);
    let stats = TaskQueueStats {
        approximate_backlog_count: count,
        approximate_backlog_age: Some(prost_types::Duration { seconds, nanos: 0 }),
        tasks_add_rate: f32::from_bits(add),
        tasks_dispatch_rate: f32::from_bits(dispatch),
        rate_limiting_active: limited,
    };
    let (current, ramp) = temporal_matching::stats::split_stats(&stats, pct);
    json!([current, ramp].map(|s| (
        s.approximate_backlog_count,
        s.approximate_backlog_age.unwrap().seconds,
        s.tasks_add_rate.to_bits(),
        s.tasks_dispatch_rate.to_bits(),
        s.rate_limiting_active,
    )))
}

fn activity_poll(input: &Json) -> Json {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use prost::Message;
    use temporal_matching::client::activity::poll_response;
    use temporal_proto::temporal::server::api::historyservice::v1::RecordActivityTaskStartedResponse;
    use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;

    let [task, started]: [String; 2] = parse(input);
    let task = TaskInfo::decode(STANDARD.decode(task).unwrap().as_slice()).unwrap();
    let started =
        RecordActivityTaskStartedResponse::decode(STANDARD.decode(started).unwrap().as_slice())
            .unwrap();
    let response = poll_response(&task, started, None).unwrap();
    json!(STANDARD.encode(response.encode_to_vec()))
}
