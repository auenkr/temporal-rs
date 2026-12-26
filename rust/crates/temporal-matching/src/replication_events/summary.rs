//! Bounded diagnostic sample. Never emit the version or routing payload.
use super::*;
use std::collections::BTreeMap;
use temporal_proto::temporal::api::{deployment::v1::RoutingConfig, enums::v1::TaskQueueType};
use temporal_proto::temporal::server::api::{
    deployment::v1::WorkerDeploymentVersionData, persistence::v1::TaskQueueUserData,
};

#[derive(Clone, Copy, PartialEq)]
enum Item<'a> {
    Routing(&'a RoutingConfig),
    Version(&'a WorkerDeploymentVersionData),
}
impl Item<'_> {
    fn revision(self) -> i64 {
        match self {
            Self::Routing(v) => v.revision_number,
            Self::Version(v) => v.revision_number,
        }
    }
}
fn classify(
    [incoming, cached, result]: [Option<Item<'_>>; 3],
) -> (&'static str, Option<&'static str>, u8) {
    let Some(result) = result else {
        return match (incoming, cached) {
            (_, None) => ("incoming_only_discarded", None, 5),
            (None, _) => ("cached_only_dropped", None, 3),
            _ => ("unexpected", None, 0),
        };
    };
    let take = match (Some(result) == incoming, Some(result) == cached) {
        (true, true) => return ("unchanged", None, 6),
        (false, false) => return ("unexpected", None, 0),
        (take, _) => take,
    };
    let Some(a) = incoming else {
        return ("cached_only_kept", None, 4);
    };
    let Some(b) = cached else {
        return ("added_from_incoming", None, 6);
    };
    if a.revision() == b.revision() {
        return (
            "same_revision_differs",
            Some(if take { "incoming" } else { "cached" }),
            1,
        );
    }
    match (take, a.revision() > b.revision()) {
        (true, true) => ("newer_incoming_taken", None, 6),
        (true, false) => ("older_incoming_taken", None, 2),
        (false, true) => ("older_cached_kept", None, 2),
        (false, false) => ("newer_cached_kept", None, 6),
    }
}

pub(crate) fn summarize(snapshots: [&TaskQueueUserData; 3]) -> Option<Value> {
    let mut index = BTreeMap::new();
    for (side, snapshot) in snapshots.iter().enumerate() {
        for (&queue, data) in &snapshot.per_type {
            let Some(data) = &data.deployment_data else {
                continue;
            };
            for (name, d) in &data.deployments_data {
                if let Some(r) = &d.routing_config {
                    index
                        .entry((queue, name, "routing_config", ""))
                        .or_insert([None; 3])[side] = Some(Item::Routing(r));
                }
                for (id, v) in &d.versions {
                    index
                        .entry((queue, name, "version", id.as_str()))
                        .or_insert([None; 3])[side] = Some(Item::Version(v));
                }
            }
        }
    }
    if index.is_empty() {
        return None;
    }
    let mut counts = BTreeMap::new();
    let mut sample = BTreeMap::new();
    let mut truncated = false;
    for (key, items) in index {
        let (outcome, source, priority) = classify(items);
        *counts.entry(outcome).or_insert(0usize) += 1;
        if outcome == "unchanged" {
            continue;
        }
        sample.insert((priority, key), (items, outcome, source));
        if sample.len() > 10 {
            sample.pop_last();
            truncated = true;
        }
    }
    let mut entries = Vec::new();
    for ((_, (queue, name, kind, id)), (items, outcome, source)) in sample {
        let queue = TaskQueueType::try_from(queue)
            .map_or_else(|_| queue.to_string(), |q| q.as_str_name().to_owned());
        let mut entry =
            json!({"task_queue_type":queue,"deployment":name,"kind":kind,"outcome":outcome});
        if kind == "version" {
            entry["build_id"] = json!(id);
        }
        if let Some(side) = source {
            entry["result_from"] = json!(side);
        }
        for (field, item) in ["incoming_revision", "cached_revision", "result_revision"]
            .into_iter()
            .zip(items)
        {
            if let Some(v) = item {
                entry[field] = json!(v.revision());
            }
        }
        entries.push(entry);
    }
    Some(json!({"counts":counts,"entries":entries,"truncated":truncated}))
}

#[test]
fn matching_telemetry_merge() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use prost::Message;
    assert_eq!(summarize([&TaskQueueUserData::default(); 3]), None);
    if let Ok(path) = std::env::var("MATCHING_REFERENCE") {
        let cases: Vec<([String; 3], Option<Value>)> =
            serde_json::from_slice(&std::fs::read(format!("{path}.merge")).unwrap()).unwrap();
        assert_eq!(cases.len(), 5);
        for (wire, expected) in cases {
            let data = wire.map(|s| {
                TaskQueueUserData::decode(STANDARD.decode(s).unwrap().as_slice()).unwrap()
            });
            assert_eq!(summarize(data.each_ref()), expected);
        }
    }
}
