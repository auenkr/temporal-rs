use prost::Message;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use super::*;

fn load(nodes: BTreeMap<String, ChasmNode>) -> MutableState {
    let (state, shard) = written_run(local());
    let mut record = state.to_record();
    record.chasm_nodes = nodes;
    MutableState::from_record(shard, Settings::default(), Arc::new(local()), record, 1).unwrap()
}

#[test]
#[ignore = "Go workflow root from evals/history/handoff"]
fn go_root_handoff() {
    let path = std::env::var("HANDOFF_ROOT").unwrap();
    let root = pb::ChasmNode::decode(std::fs::read(&path).unwrap().as_slice()).unwrap();
    let node = ChasmNode {
        metadata: Stored::new(root.metadata.unwrap()),
        data: root.data.map(DataBlob::try_from).transpose().unwrap(),
    };
    let nodes = BTreeMap::from([(String::new(), node)]);
    let (mut creating, _) = new_run(local(), Settings::default());
    let (snapshot, _) = creating
        .close_transaction_as_snapshot(Active, None)
        .unwrap();
    assert_eq!(snapshot.chasm_nodes, nodes);
    let (mut creating, _) = new_run(local(), Settings::default());
    let (initial, _) = commit(&mut creating);
    assert_eq!(initial.upsert_chasm_nodes, nodes);
    assert!(initial.delete_chasm_nodes.is_empty());
    let created = initial.upsert_chasm_nodes.into_values().next().unwrap();
    let created = pb::ChasmNode {
        metadata: Some(created.metadata.into_message()),
        data: created.data.map(Into::into),
    };
    std::fs::write(format!("{path}.created"), created.encode_to_vec()).unwrap();
    let mut state = load(nodes.clone());
    assert!(!begin(&mut state, local()));
    start(&mut state);
    let (mutation, events) = commit(&mut state);
    assert!(!events.is_empty());
    assert!(mutation.upsert_chasm_nodes.is_empty());
    assert!(mutation.delete_chasm_nodes.is_empty());
    assert_eq!(state.to_record().chasm_nodes, nodes);
    assert!(!begin(&mut state, local()));
    let (snapshot, _) = state.close_transaction_as_snapshot(Active, None).unwrap();
    assert_eq!(snapshot.chasm_nodes, nodes);
    let root = snapshot.chasm_nodes.into_values().next().unwrap();
    let result = pb::ChasmNode {
        metadata: Some(root.metadata.into_message()),
        data: root.data.map(Into::into),
    };
    std::fs::write(path + ".rust", result.encode_to_vec()).unwrap();
}

#[test]
fn opaque_nodes_survive_reads_and_block_writes() {
    let bytes = vec![0xa0, 0x06, 0x01]; // unknown metadata field 100
    let metadata = Stored::from_blob(&DataBlob::proto3(bytes.clone())).unwrap();
    let child = ChasmNode {
        metadata,
        data: Some(DataBlob::proto3(vec![0xff, 0x01])),
    };
    let nodes = BTreeMap::from([("Callbacks#opaque".to_owned(), child)]);
    let mut state = load(nodes.clone());
    let record = state.to_record();
    assert_eq!(record.chasm_nodes, nodes);
    let retained = &record.chasm_nodes["Callbacks#opaque"];
    assert_eq!(retained.metadata.to_blob().unwrap().data, bytes);
    assert!(matches!(
        state.close_transaction_as_snapshot(Active, None),
        Err(Error::NotPorted(_))
    ));
    assert!(matches!(
        state.close_transaction_as_mutation(Passive, None),
        Err(Error::NotPorted(_))
    ));
    assert_eq!(state.to_record().chasm_nodes, nodes);
}

#[test]
fn creates_root_once_and_respects_transition_settings() {
    for enabled in [false, true] {
        let settings = Settings {
            enable_transition_history: enabled,
            ..Settings::default()
        };
        let (mut state, _) = new_run(replicated(11), settings);
        let (first, _) = commit(&mut state);
        let root = &first.upsert_chasm_nodes[""];
        let expected = Some(transition(11, i64::from(enabled)));
        assert_eq!(root.metadata.initial_versioned_transition, expected);
        assert_eq!(root.metadata.last_update_versioned_transition, expected);
        assert_eq!(root.data, Some(DataBlob::proto3(Vec::new())));
        assert!(!begin(&mut state, replicated(11)));
        start(&mut state);
        let (next, _) = commit(&mut state);
        assert!(next.upsert_chasm_nodes.is_empty());
        assert!(next.delete_chasm_nodes.is_empty());
    }
    let settings = Settings {
        chasm_workflow_root_on_start: false,
        ..Settings::default()
    };
    let (mut state, _) = new_run(local(), settings);
    assert!(commit(&mut state).0.upsert_chasm_nodes.is_empty());
}
