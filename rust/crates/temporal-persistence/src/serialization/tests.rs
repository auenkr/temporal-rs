use prost::Message;
use temporal_common::metrics::Capture;
use temporal_proto::temporal::server::api::history::v1::{VersionHistories, VersionHistoryItem};

use super::*;

/// Field number that no message uses.
const NEW_FIELD: u32 = 9000;

fn new_field(text: &str) -> Vec<u8> {
    let mut out = Vec::new();
    prost::encoding::string::encode(NEW_FIELD, &text.to_owned(), &mut out);
    out
}

fn delimited(number: u32, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    prost::encoding::bytes::encode(number, &value.to_vec(), &mut out);
    out
}

fn concat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

fn count(blob: &DataBlob, text: &str) -> usize {
    let needle = new_field(text);
    blob.data
        .windows(needle.len())
        .filter(|window| *window == needle)
        .count()
}

#[test]
fn messages_without_unknown_fields() {
    let info = pb::ShardInfo {
        shard_id: 3,
        range_id: 7,
        ..Default::default()
    };
    let stored = Stored::<pb::ShardInfo>::from_blob(&encode(&info)).unwrap();
    assert!(!stored.has_unknown_fields());
    assert_eq!(*stored, info);
    assert_eq!(stored.to_blob().unwrap(), encode(&info));
}

#[test]
fn keeps_unknown_fields_of_the_message() {
    let info = pb::ShardInfo {
        shard_id: 3,
        ..Default::default()
    };
    let blob = DataBlob::proto3(concat(&[&new_field("a"), &info.encode_to_vec()]));
    let mut stored = Stored::<pb::ShardInfo>::from_blob(&blob).unwrap();
    stored.range_id = 8;
    let written = stored.to_blob().unwrap();
    assert_eq!(count(&written, "a"), 1);
    let read: pb::ShardInfo = decode(&written).unwrap();
    assert_eq!((read.shard_id, read.range_id), (3, 8));
}

#[test]
fn keeps_unknown_fields_of_map_values() {
    // Look the field number up, so that the test does not depend on it.
    let one_entry = pb::ShardInfo {
        queue_states: [(5, pb::QueueState::default())].into(),
        ..Default::default()
    }
    .encode_to_vec();
    let number = prost::encoding::decode_key(&mut one_entry.as_slice())
        .unwrap()
        .0;
    let entry = |key: &[u8], text: &str| {
        delimited(number, &concat(&[key, &delimited(2, &new_field(text))]))
    };
    // Go writes the key 0, prost leaves it out.
    let blob = DataBlob::proto3(concat(&[
        &entry(&[8, 0], "zero"),
        &entry(&[8, 5], "five"),
        &entry(&[8, 6], "six"),
    ]));
    let mut stored = Stored::<pb::ShardInfo>::from_blob(&blob).unwrap();
    assert_eq!(stored.queue_states.len(), 3);
    stored
        .queue_states
        .get_mut(&5)
        .unwrap()
        .reader_states
        .insert(1, Default::default());
    stored.queue_states.remove(&6);
    let written = stored.to_blob().unwrap();
    assert_eq!(count(&written, "zero"), 1);
    assert_eq!(count(&written, "five"), 1);
    assert_eq!(count(&written, "six"), 0, "removed with its key");
    let read = Stored::<pb::ShardInfo>::from_blob(&written).unwrap();
    assert_eq!(read.queue_states, stored.queue_states);
}

/// `message` with a new field, as a newer server would write it.
fn newer(message: &impl Message, text: &str) -> Vec<u8> {
    concat(&[&message.encode_to_vec(), &new_field(text)])
}

fn build_id(id: &str, state: i32) -> pb::BuildId {
    pb::BuildId {
        id: id.into(),
        state,
        ..Default::default()
    }
}

/// A version set with build IDs that have the name of their ID in a new field.
fn version_set(ids: &[&str]) -> Stored<pb::CompatibleVersionSet> {
    let build_ids: Vec<_> = ids
        .iter()
        .map(|id| delimited(2, &newer(&build_id(id, 1), id)))
        .collect();
    let set = pb::CompatibleVersionSet {
        set_ids: vec!["set".into()],
        ..Default::default()
    };
    let blob = DataBlob::proto3(concat(&[&set.encode_to_vec(), &build_ids.concat()]));
    let stored = Stored::<pb::CompatibleVersionSet>::from_blob(&blob).unwrap();
    assert_eq!(stored.build_ids.len(), ids.len());
    stored
}

#[track_caller]
fn check_build_ids(
    stored: &Stored<pb::CompatibleVersionSet>,
    // The build IDs after writing, with their new fields.
    expected: &[(&pb::BuildId, Option<&str>)],
) {
    let written = stored.to_blob().unwrap();
    let mut elements = Vec::new();
    for (id, text) in expected {
        let element = match text {
            Some(text) => newer(*id, text),
            None => id.encode_to_vec(),
        };
        elements.extend(delimited(2, &element));
    }
    let known = pb::CompatibleVersionSet {
        build_ids: vec![],
        ..(**stored).clone()
    };
    assert_eq!(written.data, concat(&[&known.encode_to_vec(), &elements]));
}

#[test]
fn repeated_messages_can_come_and_go() {
    let (a, b, c) = (build_id("a", 1), build_id("b", 1), build_id("c", 1));
    let stored = version_set(&["a", "b"]);
    check_build_ids(&stored, &[(&a, Some("a")), (&b, Some("b"))]);

    let mut appended = stored.clone();
    appended.build_ids.push(c.clone());
    check_build_ids(&appended, &[(&a, Some("a")), (&b, Some("b")), (&c, None)]);

    let mut removed = stored.clone();
    removed.build_ids.remove(0);
    check_build_ids(&removed, &[(&b, Some("b"))]);
    removed.build_ids.insert(0, c.clone());
    check_build_ids(&removed, &[(&c, None), (&b, Some("b"))]);

    let mut reordered = stored.clone();
    reordered.build_ids.reverse();
    check_build_ids(&reordered, &[(&b, Some("b")), (&a, Some("a"))]);

    let mut empty = stored;
    empty.build_ids.clear();
    check_build_ids(&empty, &[]);
}

#[test]
fn changed_repeated_messages_are_found_by_their_key() {
    let (a, b, deleted) = (build_id("a", 1), build_id("b", 1), build_id("a", 2));
    let mut stored = version_set(&["a", "b"]);
    stored.build_ids = vec![b.clone(), deleted.clone(), build_id("c", 1)];
    check_build_ids(
        &stored,
        &[
            (&b, Some("b")),
            (&deleted, Some("a")),
            (&build_id("c", 1), None),
        ],
    );

    // The unchanged one keeps its fields, whatever else has its key.
    let mut stored = version_set(&["a"]);
    stored.build_ids.insert(0, deleted.clone());
    check_build_ids(&stored, &[(&deleted, None), (&a, Some("a"))]);
}

#[test]
fn elements_that_go_replaces_lose_their_unknown_fields() {
    let range = |id: &str, end_node_id| pb::HistoryBranchRange {
        branch_id: id.into(),
        begin_node_id: 1,
        end_node_id,
    };
    let blob = DataBlob::proto3(concat(&[
        &delimited(3, &newer(&range("a", 2), "a")),
        &delimited(3, &newer(&range("b", 2), "b")),
    ]));
    let mut stored = Stored::<pb::HistoryBranch>::from_blob(&blob).unwrap();
    stored.ancestors[1].end_node_id = 9;
    let expected = concat(&[
        &delimited(3, &newer(&range("a", 2), "a")),
        &delimited(3, &range("b", 9).encode_to_vec()),
    ]);
    assert_eq!(stored.to_blob().unwrap().data, expected);
}

/// Every event moves the end of the current version history and of the transition history.
#[test]
fn growing_histories_keep_unknown_fields() {
    let transition = |version, count| pb::VersionedTransition {
        namespace_failover_version: version,
        transition_count: count,
    };
    let item = |event_id, version| VersionHistoryItem { event_id, version };
    let history = concat(&[
        &delimited(1, b"branch"),
        &delimited(2, &newer(&item(3, 1), "item 1")),
        &delimited(2, &newer(&item(5, 11), "item 11")),
        &new_field("history"),
    ]);
    let histories = number_of(&pb::WorkflowExecutionInfo {
        version_histories: Some(VersionHistories::default()),
        ..Default::default()
    });
    let blob = DataBlob::proto3(concat(&[
        &delimited(80, &newer(&transition(1, 4), "transition 1")),
        &delimited(80, &newer(&transition(11, 6), "transition 11")),
        &delimited(histories, &delimited(2, &history)),
    ]));
    let mut stored = Stored::<pb::WorkflowExecutionInfo>::from_blob(&blob).unwrap();
    let items = |stored: &mut Stored<pb::WorkflowExecutionInfo>| {
        let histories = stored.version_histories.as_mut().unwrap();
        std::mem::take(&mut histories.histories[0].items)
    };
    let mut changed = items(&mut stored);
    assert_eq!(changed, [item(3, 1), item(5, 11)]);
    changed[1].event_id = 8;
    changed.push(item(9, 21));
    stored.version_histories.as_mut().unwrap().histories[0].items = changed;
    stored.transition_history[1].transition_count = 7;
    let written = stored.to_blob().unwrap();
    for text in [
        "item 1",
        "item 11",
        "history",
        "transition 1",
        "transition 11",
    ] {
        assert_eq!(count(&written, text), 1, "{text}");
    }

    // Go moves the transition history away while it is disabled, and back later.
    let history = std::mem::take(&mut stored.transition_history);
    stored.previous_transition_history = history.clone();
    let moved = stored.to_blob().unwrap();
    assert_eq!(count(&moved, "transition 1"), 1);
    assert_eq!(count(&moved, "transition 11"), 1);
    let mut stored = Stored::<pb::WorkflowExecutionInfo>::from_blob(&moved).unwrap();
    assert!(stored.transition_history.is_empty());
    assert_eq!(stored.previous_transition_history, history);
    stored.transition_history = std::mem::take(&mut stored.previous_transition_history);
    assert_eq!(count(&stored.to_blob().unwrap(), "transition 11"), 1);
}

fn number_of(message: &impl Message) -> u32 {
    prost::encoding::decode_key(&mut message.encode_to_vec().as_slice())
        .unwrap()
        .0
}

#[test]
fn ambiguous_changes_are_refused_and_reported() {
    let metrics = Arc::new(Capture::default());
    count_conflicts_in(metrics.handler());
    let set = |ids: &[&str]| delimited(1, &version_set(ids).to_blob().unwrap().data);
    let sets = number_of(&pb::VersioningData {
        version_sets: vec![Default::default()],
        ..Default::default()
    });
    assert_eq!(sets, 1);
    let mut stored =
        Stored::<pb::VersioningData>::from_blob(&DataBlob::proto3(set(&["a"]))).unwrap();
    // Two changed elements with the key of the old one.
    stored.version_sets[0].build_ids = vec![build_id("a", 2), build_id("a", 0)];
    assert_eq!(stored.encoded_len(), Message::encoded_len(&*stored));
    let conflicts = || metrics.named("persistence_unknown_fields_conflicts");
    assert!(conflicts().is_empty(), "measuring is no failure");

    let error = stored.to_blob().unwrap_err();
    assert_eq!(
        error,
        PersistenceError::UnknownFieldsConflict {
            message: "temporal.server.api.persistence.v1.VersioningData".into(),
            field: "version_sets.build_ids".into(),
        }
    );
    let conflicts = conflicts();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].tags["field"], "version_sets.build_ids");
    assert_eq!(
        conflicts[0].tags["message_type"],
        "temporal.server.api.persistence.v1.VersioningData"
    );
}

#[test]
fn encoded_len_counts_unknown_fields() {
    #[track_caller]
    fn check<T: Message + Default + Name>(stored: &Stored<T>, blob: &DataBlob) {
        assert_eq!(stored.encoded_len(), blob.data.len());
        assert_eq!(stored.encoded_len(), stored.to_blob().unwrap().data.len());
    }
    // Long enough for the lengths of the enclosing messages to need another byte.
    let long = "x".repeat(200);

    let info = pb::ShardInfo {
        shard_id: 3,
        ..Default::default()
    };
    let plain = encode(&info);
    check(&Stored::<pb::ShardInfo>::from_blob(&plain).unwrap(), &plain);
    check(&Stored::new(info), &plain);

    let blob = DataBlob::proto3(concat(&[&plain.data, &new_field(&long)]));
    let mut stored = Stored::<pb::ShardInfo>::from_blob(&blob).unwrap();
    check(&stored, &blob);
    assert_eq!(
        stored.encoded_len() - Message::encoded_len(&*stored),
        new_field(&long).len()
    );
    stored.owner = "owner".into();
    assert_eq!(stored.encoded_len(), blob.data.len() + 2 + "owner".len());

    // In an element of a repeated field.
    let blob = DataBlob::proto3(delimited(2, &newer(&build_id("a", 1), &long)));
    let mut stored = Stored::<pb::CompatibleVersionSet>::from_blob(&blob).unwrap();
    check(&stored, &blob);
    stored.build_ids[0].id = "b".into();
    assert_eq!(stored.encoded_len(), Message::encoded_len(&*stored));
    assert_eq!(stored.encoded_len(), stored.to_blob().unwrap().data.len());

    // In a map value, and in a map value of that.
    let number = |encoded: Vec<u8>| {
        prost::encoding::decode_key(&mut encoded.as_slice())
            .unwrap()
            .0
    };
    let states = number(
        pb::ShardInfo {
            queue_states: [(5, pb::QueueState::default())].into(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let readers = number(
        pb::QueueState {
            reader_states: [(5, pb::QueueReaderState::default())].into(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let entry = |number, value: &[u8]| delimited(number, &concat(&[&[8, 5], &delimited(2, value)]));
    let blob = DataBlob::proto3(entry(
        states,
        &concat(&[&entry(readers, &new_field(&long)), &new_field("state")]),
    ));
    check(&Stored::<pb::ShardInfo>::from_blob(&blob).unwrap(), &blob);
}

#[test]
fn truncated_messages_are_errors() {
    let blob = encode(&pb::ShardInfo {
        owner: "owner".into(),
        ..Default::default()
    });
    let cut = DataBlob::proto3(&blob.data[..blob.data.len() - 1]);
    assert!(matches!(
        Stored::<pb::ShardInfo>::from_blob(&cut),
        Err(PersistenceError::Deserialization(_))
    ));
}

#[test]
fn queue_metadata_is_json() {
    let metadata = pb::QueueMetadata {
        cluster_ack_levels: [("active".to_owned(), 12)].into(),
    };
    let blob = encode_queue_metadata(&metadata).unwrap();
    assert_eq!(blob.encoding_type, EncodingType::Json);
    assert_eq!(blob.data, br#"{"clusterAckLevels":{"active":"12"}}"#);
    assert_eq!(decode::<pb::QueueMetadata>(&blob).unwrap(), metadata);
    let unknown = DataBlob::new(&br#"{"new":1}"#[..], EncodingType::Json);
    assert!(decode::<pb::QueueMetadata>(&unknown).is_err());
}

#[test]
fn old_execution_states_get_their_start_request() {
    let blob = encode(&pb::WorkflowExecutionState {
        create_request_id: "request".into(),
        ..Default::default()
    });
    let state = workflow_execution_state(&blob).unwrap();
    assert_eq!(state.request_ids["request"].event_id, 1);
}

#[test]
fn empty_event_blobs() {
    let blob = DataBlob::default();
    assert!(deserialize_events(&blob).unwrap().is_empty());
    assert!(deserialize_stripped_events(&blob).unwrap().is_empty());
}
