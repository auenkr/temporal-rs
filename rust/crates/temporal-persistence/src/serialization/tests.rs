use prost::Message;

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

#[test]
fn repeated_messages_must_not_change() {
    let range = |id: &str| pb::HistoryBranchRange {
        branch_id: id.into(),
        begin_node_id: 1,
        end_node_id: 2,
    };
    let branch = pb::HistoryBranch {
        tree_id: "tree".into(),
        branch_id: "branch".into(),
        ancestors: vec![],
    };
    let blob = DataBlob::proto3(concat(&[
        &branch.encode_to_vec(),
        &delimited(3, &range("a").encode_to_vec()),
        &delimited(3, &concat(&[&new_field("b"), &range("b").encode_to_vec()])),
    ]));
    let stored = Stored::<pb::HistoryBranch>::from_blob(&blob).unwrap();
    assert_eq!(stored.ancestors, [range("a"), range("b")]);

    // Other elements may come, go and change.
    let mut changed = stored.clone();
    changed.ancestors = vec![range("x"), range("y"), range("b")];
    let written = changed.to_blob().unwrap();
    assert_eq!(count(&written, "b"), 1);
    let read = Stored::<pb::HistoryBranch>::from_blob(&written).unwrap();
    assert_eq!(read.ancestors, changed.ancestors);

    let mut changed = stored.clone();
    changed.ancestors[1].end_node_id = 9;
    let error = changed.to_blob().unwrap_err();
    assert!(
        matches!(error, PersistenceError::Serialization(_)),
        "{error}"
    );
    let mut changed = stored;
    changed.ancestors.pop();
    assert!(changed.to_blob().is_err());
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
    let range = pb::HistoryBranchRange {
        branch_id: "a".into(),
        begin_node_id: 1,
        end_node_id: 2,
    };
    let blob = DataBlob::proto3(delimited(
        3,
        &concat(&[&range.encode_to_vec(), &new_field(&long)]),
    ));
    let mut stored = Stored::<pb::HistoryBranch>::from_blob(&blob).unwrap();
    check(&stored, &blob);
    stored.ancestors[0].end_node_id = 9;
    assert!(stored.to_blob().is_err());
    assert_eq!(stored.encoded_len(), Message::encoded_len(&*stored));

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
