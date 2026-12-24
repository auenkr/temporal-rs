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

#[test]
#[ignore = "Go callback lifecycle from evals/history/handoff"]
fn go_callback_handoff() {
    use crate::workflow::mutable_state::callbacks::Validation;
    use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::{
        BackoffTask, CallbackStatus::*,
    };

    let prefix = std::env::var("HANDOFF_ROOT").unwrap();
    let read = |name: &str| std::fs::read(format!("{prefix}.{name}")).unwrap();
    let first = pb::ChasmTaskInfo::decode(read("scheduled.task").as_slice()).unwrap();
    for (stage, status, attempt) in [
        ("standby", Standby, 0),
        ("scheduled", Scheduled, 0),
        ("backoff", BackingOff, 1),
        ("rescheduled", Scheduled, 1),
        ("succeeded", Succeeded, 2),
    ] {
        let wire = pb::WorkflowMutableState::decode(read(stage).as_slice()).unwrap();
        let nodes = wire
            .chasm_nodes
            .into_iter()
            .map(|(path, node)| {
                (
                    path,
                    ChasmNode {
                        metadata: Stored::new(node.metadata.unwrap()),
                        data: node.data.map(DataBlob::try_from).transpose().unwrap(),
                    },
                )
            })
            .collect();
        let mut state = load(nodes);
        let cb = state.workflow_callback("req-1-0").unwrap().unwrap();
        assert_eq!((cb.status, cb.attempt), (status as i32, attempt));
        assert_eq!(
            state
                .validate_callback_backoff("req-1-0", &BackoffTask { attempt })
                .unwrap(),
            status == BackingOff
        );
        if status == Scheduled {
            let task =
                pb::ChasmTaskInfo::decode(read(&format!("{stage}.task")).as_slice()).unwrap();
            assert_eq!(
                state.validate_callback_invocation(&task).unwrap(),
                Validation::Current
            );
            let mut stale = task.clone();
            stale.task_versioned_transition_offset += 1;
            assert_eq!(
                state.validate_callback_invocation(&stale).unwrap(),
                Validation::Missing
            );
            let mut legacy = task;
            legacy.task_versioned_transition = None;
            assert_eq!(
                state.validate_callback_invocation(&legacy).unwrap(),
                Validation::Current
            );
        }
        if stage != "scheduled" {
            assert_ne!(
                state.validate_callback_invocation(&first).unwrap(),
                Validation::Current
            );
        }
        assert!(matches!(
            state.close_transaction_as_mutation(Active, None),
            Err(Error::NotPorted(_))
        ));
        let result = pb::WorkflowMutableState {
            chasm_nodes: state
                .to_record()
                .chasm_nodes
                .into_iter()
                .map(|(path, node)| {
                    (
                        path,
                        pb::ChasmNode {
                            metadata: Some(node.metadata.into_message()),
                            data: node.data.map(Into::into),
                        },
                    )
                })
                .collect(),
            ..Default::default()
        };
        std::fs::write(format!("{prefix}.{stage}.rust"), result.encode_to_vec()).unwrap();
    }
}

#[test]
#[ignore = "Go callback mutations from evals/history/handoff"]
fn go_callback_mutations() {
    use crate::time;
    use crate::workflow::mutable_state::callbacks::CallbackEvent;
    use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes;

    let prefix = std::env::var("HANDOFF_ROOT").unwrap();
    let read = |name: &str| std::fs::read(format!("{prefix}.{name}")).unwrap();
    let task = |name: &str| pb::ChasmTaskInfo::decode(read(name).as_slice()).unwrap();
    let nodes = |name: &str| {
        pb::WorkflowMutableState::decode(read(name).as_slice())
            .unwrap()
            .chasm_nodes
            .into_iter()
            .map(|(key, value)| {
                (
                    key,
                    ChasmNode {
                        metadata: Stored::new(value.metadata.unwrap()),
                        data: value.data.map(DataBlob::try_from).transpose().unwrap(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    let key = "req-1-0";
    let path = "Callbacks#req-1-0";
    let first = task("scheduled.task");
    let retry = task("rescheduled.task");
    let at = |seconds| Time::from_timestamp(seconds, 0).unwrap();
    let backoff = load(nodes("backoff"))
        .workflow_callback(key)
        .unwrap()
        .unwrap();
    let retry_at = time::time_value(backoff.next_attempt_schedule_time.as_ref());
    let mut state = load(nodes("standby"));
    state.execution_info.transition_history = vec![transition(1, 1)];
    state.current_version = 1;
    for (name, event) in [
        ("scheduled", CallbackEvent::Schedule),
        (
            "backoff",
            CallbackEvent::Failed {
                task: &first,
                at: at(103),
                message: "retry".into(),
                retry_at: Some(retry_at),
            },
        ),
        (
            "rescheduled",
            CallbackEvent::Resume {
                attempt: 1,
                now: retry_at,
            },
        ),
        (
            "succeeded",
            CallbackEvent::Succeeded {
                task: &retry,
                at: at(105),
            },
        ),
    ] {
        let (mutation, events) = state
            .close_callback_transaction(key, event)
            .unwrap()
            .unwrap();
        assert!(events.is_empty());
        assert_eq!(
            mutation.upsert_chasm_nodes,
            nodes(&format!("{name}.delta")),
            "{name}"
        );
        assert!(mutation.delete_chasm_nodes.is_empty());
        assert_eq!(state.to_record().chasm_nodes, nodes(name), "{name}");
        let tasks: Vec<_> = mutation
            .tasks
            .values()
            .flatten()
            .filter(|t| matches!(t.kind, TaskKind::Chasm(_) | TaskKind::ChasmPure { .. }))
            .collect();
        assert_eq!(tasks.len(), usize::from(name != "succeeded"));
        if name == "scheduled" || name == "rescheduled" {
            let TaskKind::Chasm(outbound) = &tasks[0].kind else {
                panic!("expected callback invocation")
            };
            assert_eq!(outbound.info, task(&format!("{name}.task")));
            assert_eq!(outbound.destination, "http://cb-1");
            let mut stale = outbound.info.clone();
            stale.task_versioned_transition_offset += 1;
            assert!(
                state
                    .close_callback_transaction(
                        key,
                        CallbackEvent::Succeeded {
                            task: &stale,
                            at: at(105)
                        }
                    )
                    .unwrap()
                    .is_none()
            );
        } else if name == "backoff" {
            assert_eq!(tasks[0].visibility_time, retry_at);
        }
        assert!(
            state
                .close_callback_transaction(key, CallbackEvent::Regenerate)
                .unwrap()
                .is_none()
        );
        if name != "succeeded" {
            let mut lost = nodes(name);
            let node = lost.get_mut(path).unwrap();
            let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
                panic!("missing component")
            };
            for t in attrs
                .side_effect_tasks
                .iter_mut()
                .chain(&mut attrs.pure_tasks)
            {
                t.physical_task_status = 0;
            }
            let mut recovered = load(lost);
            recovered.current_version = 1;
            let (regen, _) = recovered
                .close_callback_transaction(key, CallbackEvent::Regenerate)
                .unwrap()
                .unwrap();
            assert_eq!(regen.upsert_chasm_nodes[path], nodes(name)[path]);
            let regenerated: Vec<_> = regen
                .tasks
                .values()
                .flatten()
                .filter(|t| matches!(t.kind, TaskKind::Chasm(_) | TaskKind::ChasmPure { .. }))
                .collect();
            assert_eq!(regenerated, tasks);
            assert!(
                recovered
                    .close_callback_transaction(key, CallbackEvent::Regenerate)
                    .unwrap()
                    .is_none()
            );
        }
    }
    assert!(
        state
            .close_callback_transaction(
                key,
                CallbackEvent::Succeeded {
                    task: &retry,
                    at: at(106)
                }
            )
            .unwrap()
            .is_none()
    );
}

#[test]
#[ignore = "Go multi-callback state from evals/history/handoff"]
fn go_multi_callback_handoff() {
    use crate::workflow::mutable_state::callbacks::{CallbackEvent, Validation};
    use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes as NodeAttributes;
    let prefix = std::env::var("HANDOFF_ROOT").unwrap();
    let input = std::fs::read(format!("{prefix}.multi")).unwrap();
    let nodes = pb::WorkflowMutableState::decode(input.as_slice())
        .unwrap()
        .chasm_nodes
        .into_iter()
        .map(|(path, n)| {
            (
                path,
                ChasmNode {
                    metadata: Stored::new(n.metadata.unwrap()),
                    data: n.data.map(DataBlob::try_from).transpose().unwrap(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut unknown = nodes.clone();
    let bad = unknown.get_mut("Callbacks#multi-2").unwrap();
    let Some(NodeAttributes::ComponentAttributes(attrs)) = &mut bad.metadata.attributes else {
        panic!("missing component")
    };
    attrs.type_id = 42;
    let mut guarded = load(unknown.clone());
    assert!(guarded.prepare_callback_workflow_task().is_err());
    assert_eq!(guarded.to_record().chasm_nodes, unknown);
    assert!(!guarded.is_dirty());

    let mut state = load(nodes);
    state.execution_info.transition_history = vec![transition(1, 1)];
    state.current_version = 1;
    state.execution_state.state = State::Completed as i32;
    state.execution_state.status = Status::Completed as i32;
    state.prepare_callback_workflow_task().unwrap();
    let (scheduled, _) = commit(&mut state);
    assert_eq!(scheduled.upsert_chasm_nodes.len(), 3);
    assert!(scheduled.delete_chasm_nodes.is_empty());
    let outbound = |mutation: &WorkflowMutation| {
        mutation
            .tasks
            .values()
            .flatten()
            .filter_map(|t| match &t.kind {
                TaskKind::Chasm(task) => Some((task.info.path[1].clone(), task.info.clone())),
                _ => None,
            })
            .collect::<BTreeMap<_, _>>()
    };
    let timers = |mutation: &WorkflowMutation| {
        mutation
            .tasks
            .values()
            .flatten()
            .filter_map(|t| {
                matches!(t.kind, TaskKind::ChasmPure { .. }).then_some(t.visibility_time)
            })
            .collect::<Vec<_>>()
    };
    let tasks = outbound(&scheduled);
    assert_eq!(tasks.len(), 3);
    assert_eq!(
        tasks
            .values()
            .map(|t| t.task_versioned_transition_offset)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let at = |seconds| Time::from_timestamp(seconds, 0).unwrap();
    for (key, deadline) in [("multi-0", 120), ("multi-2", 130)] {
        let event = CallbackEvent::Failed {
            task: &tasks[key],
            at: at(103),
            message: "retry".into(),
            retry_at: Some(at(deadline)),
        };
        let (change, _) = state
            .close_callback_transaction(key, event)
            .unwrap()
            .unwrap();
        assert_eq!(change.upsert_chasm_nodes.len(), 1);
        assert_eq!(
            timers(&change),
            if deadline == 120 {
                vec![at(120)]
            } else {
                vec![]
            }
        );
    }
    let success = || CallbackEvent::Succeeded {
        task: &tasks["multi-1"],
        at: at(105),
    };
    state
        .close_callback_transaction("multi-1", success())
        .unwrap()
        .unwrap();
    let sibling = state.to_record().chasm_nodes["Callbacks#multi-1"].clone();
    assert!(
        state
            .close_callback_transaction("multi-1", success())
            .unwrap()
            .is_none()
    );
    assert!(!state.resume_callback_timers(at(119), at(121)).unwrap());
    let stale = at(120) - chrono::TimeDelta::milliseconds(1);
    assert!(!state.resume_callback_timers(stale, at(121)).unwrap());
    assert!(state.resume_callback_timers(at(120), at(119)).is_err());
    for (key, deadline) in [("multi-0", 120), ("multi-2", 130)] {
        assert!(
            state
                .resume_callback_timers(
                    at(deadline) + chrono::TimeDelta::milliseconds(1),
                    at(deadline)
                )
                .unwrap()
        );
        let (change, _) = commit(&mut state);
        assert_eq!(
            timers(&change),
            if deadline == 120 {
                vec![at(130)]
            } else {
                vec![]
            }
        );
        let retry = outbound(&change);
        assert_eq!(retry.len(), 1);
        assert_eq!(
            state.validate_callback_invocation(&tasks[key]).unwrap(),
            Validation::Missing
        );
        let event = if deadline == 120 {
            CallbackEvent::Succeeded {
                task: &retry[key],
                at: at(121),
            }
        } else {
            CallbackEvent::Failed {
                task: &retry[key],
                at: at(131),
                message: "permanent".into(),
                retry_at: None,
            }
        };
        state
            .close_callback_transaction(key, event)
            .unwrap()
            .unwrap();
        assert_eq!(state.to_record().chasm_nodes["Callbacks#multi-1"], sibling);
        assert!(!state.resume_callback_timers(at(deadline), at(140)).unwrap());
    }
    let output = pb::WorkflowMutableState {
        chasm_nodes: state
            .to_record()
            .chasm_nodes
            .into_iter()
            .map(|(path, node)| {
                (
                    path,
                    pb::ChasmNode {
                        metadata: Some(node.metadata.into_message()),
                        data: node.data.map(Into::into),
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    std::fs::write(format!("{prefix}.multi.rust"), output.encode_to_vec()).unwrap();
}
