//! `go_steps` repeats the steps that `evals/chasm/hsm_test.go.txt` recorded.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use temporal_common::go::Duration;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::token::v1::HistoryEventRef;

use super::callback::Outcome;
use super::*;

/// Go's `rustRetryPolicy`.
struct RetryPolicy;

impl temporal_common::backoff::RetryPolicy<()> for RetryPolicy {
    fn next_delay(&self, _elapsed: Duration, attempts: u32, (): &()) -> Option<Duration> {
        Some(Duration::from_secs(10 * i64::from(attempts)))
    }
}

fn unhex(text: &str) -> Vec<u8> {
    let text = text.strip_prefix('x').unwrap();
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

fn hex(data: &[u8]) -> String {
    let digits: String = data.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("x{digits}")
}

fn message<M: Message + Default>(text: &str) -> M {
    M::decode(unhex(text).as_slice()).unwrap()
}

fn time(nanos: &str) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::nanoseconds(nanos.parse().unwrap())
}

fn parse_path(text: &str) -> Path {
    text.split('/')
        .map(|key| {
            let (machine_type, id) = key.split_once(':').unwrap();
            Key::new(machine_type, id)
        })
        .collect()
}

fn format_path(path: &[Key]) -> String {
    let keys: Vec<_> = path.iter().map(Key::to_string).collect();
    keys.join("/")
}

fn format_tasks(tasks: &[Task]) -> String {
    if tasks.is_empty() {
        return "none".to_owned();
    }
    let tasks: Vec<_> = tasks
        .iter()
        .map(|task| {
            let deadline = task.deadline().map_or("immediate".to_owned(), |deadline| {
                deadline.timestamp_nanos_opt().unwrap().to_string()
            });
            let data = task.serialize();
            let stored = Task::deserialize(
                task.type_name(),
                &data,
                task.deadline().unwrap_or_default(),
                task.destination().to_owned(),
            );
            assert_eq!(stored.as_ref(), Ok(task));
            let destination = hex(task.destination().as_bytes());
            format!(
                "{}|{deadline}|{destination}|{}",
                task.type_name(),
                hex(&data)
            )
        })
        .collect();
    tasks.join(";")
}

fn format_result(result: Result<(), Error>) -> &'static str {
    match result {
        Ok(()) => "ok",
        Err(Error::WorkflowCompleted) => "completed",
        Err(Error::StaleReference(_)) => "stale",
        Err(Error::NotFound(_)) => "not-found",
        Err(Error::AlreadyExists(_)) => "exists",
        Err(Error::IncompatibleType) => "incompatible",
        Err(Error::InitialTransitionMismatch) => "mismatch",
        Err(Error::NotRegistered(_)) => "not-registered",
        Err(Error::InvalidTransition(_)) => "transition",
        Err(Error::NotCherryPickable(_)) => "cherry-pick",
        Err(Error::Decode(_) | Error::Service(_)) => "other",
    }
}

/// Encodes the data of all machines again, because Go orders the fields in its own way.
fn normalize(machines: &mut Machines) {
    for (machine_type, siblings) in machines {
        for node in siblings.machines_by_id.values_mut() {
            node.data = for_type!(machine_type.as_str(), M => {
                Ok(M::decode(node.data.clone()).unwrap().encode_to_vec().into())
            })
            .unwrap();
            normalize(&mut node.children);
        }
    }
}

#[derive(Default)]
struct State {
    machines: Machines,
    changes: Changes,
    transition: i64,
}

impl State {
    fn step(&mut self, action: &str, arguments: &[&str]) -> Result<(), Error> {
        let transition = VersionedTransition {
            namespace_failover_version: 7,
            transition_count: self.transition + 1,
        };
        let tree = &mut Tree::new(&mut self.machines, &mut self.changes, transition);
        match (action, arguments) {
            ("apply", [event]) => {
                let event: HistoryEvent = message(event);
                if triggers_schedule(&event) {
                    // Go's `hsmtest.NodeBackend`.
                    let token = HistoryEventRef {
                        event_id: event.event_id,
                        event_batch_id: event.event_id,
                    };
                    nexus::schedule(tree, &event, token.encode_to_vec().into()).map(|_| ())
                } else {
                    nexus::apply(tree, &event)
                }
            }
            ("cherry-pick", [event, exclude]) => {
                nexus::cherry_pick(tree, &message(event), exclude.parse().unwrap())
            }
            ("sync", [path, node]) => tree.sync(&parse_path(path), &message(node)),
            ("delete", [path]) => tree.delete(&parse_path(path)),
            ("add-callback", [id, data]) => tree
                .add_child(&[], *id, &message::<CallbackInfo>(data))
                .map(|_| ()),
            (action, [path, at]) => {
                let path = parse_path(path);
                let now = time(at);
                let machine_type = path.last().unwrap().machine_type.as_str();
                let failure = Failure {
                    message: "failure".to_owned(),
                    ..Default::default()
                };
                let save = |tree: &mut Tree<'_>, outcome| {
                    callback::save_result(tree, &path, now, outcome, &RetryPolicy)
                };
                match (machine_type, action) {
                    (NexusOperationInfo::TYPE, "attempt-failed") => {
                        nexus::attempt_failed(tree, &path, now, failure, &RetryPolicy)
                    }
                    (NexusOperationInfo::TYPE, "reschedule") => nexus::reschedule(tree, &path),
                    (NexusOperationCancellationInfo::TYPE, "attempt-failed") => {
                        nexus::cancellation_attempt_failed(tree, &path, now, failure, &RetryPolicy)
                    }
                    (NexusOperationCancellationInfo::TYPE, "reschedule") => {
                        nexus::reschedule_cancellation(tree, &path)
                    }
                    (CallbackInfo::TYPE, "schedule") => callback::schedule(tree, &path),
                    (CallbackInfo::TYPE, "reschedule") => callback::reschedule(tree, &path),
                    (CallbackInfo::TYPE, "attempt-failed") => {
                        save(tree, Outcome::AttemptFailed("failure".to_owned()))
                    }
                    (CallbackInfo::TYPE, "fail") => {
                        save(tree, Outcome::Failed("failure".to_owned()))
                    }
                    (CallbackInfo::TYPE, "succeed") => save(tree, Outcome::Succeeded),
                    _ => panic!("unknown step {action} for {machine_type}"),
                }
            }
            _ => panic!("unknown step {action}"),
        }
    }

    /// The lines that Go records after a step, except the tree.
    fn describe(&self) -> Vec<String> {
        let mut lines = vec![format!("dirty {}", self.changes.is_dirty())];
        for change in self.changes.log() {
            let path = format_path(change.path());
            lines.push(match change {
                Change::Delete { .. } => format!("delete {path}"),
                Change::Transition {
                    tasks,
                    transition_count,
                    ..
                } => format!(
                    "transition {path} {transition_count} {}",
                    format_tasks(tasks)
                ),
            });
        }
        let machines = &self.machines;
        walk(machines, &mut |keys, _| {
            let path = format_path(keys);
            let tasks = format_tasks(&regenerate_tasks(machines, keys)?);
            lines.push(format!("regenerate {path} {tasks}"));
            for running in [true, false] {
                for task in every_task() {
                    let result = format_result(task.validate(machines, keys, running));
                    let name = task.type_name();
                    lines.push(format!("validate {path} {name} {running} {result}"));
                }
            }
            Ok::<_, Error>(())
        })
        .unwrap();
        lines
    }
}

fn triggers_schedule(event: &HistoryEvent) -> bool {
    use temporal_proto::temporal::api::enums::v1::EventType;
    event.event_type() == EventType::NexusOperationScheduled
}

fn every_task() -> Vec<Task> {
    let deadline = DateTime::default();
    vec![
        Task::Invocation {
            endpoint: String::new(),
            attempt: 0,
        },
        Task::Backoff { deadline },
        Task::Cancellation {
            endpoint: String::new(),
            attempt: 0,
        },
        Task::CancellationBackoff { deadline },
        Task::ScheduleToCloseTimeout { deadline },
        Task::ScheduleToStartTimeout { deadline },
        Task::StartToCloseTimeout { deadline },
        Task::CallbackInvocation {
            destination: String::new(),
        },
        Task::CallbackBackoff { deadline },
    ]
}

/// Go visits machines in random order; only the changes are in order.
fn ordered(lines: &[String]) -> (Vec<&String>, Vec<&String>) {
    let is_change =
        |line: &&String| !line.starts_with("regenerate") && !line.starts_with("validate");
    let (changes, mut machines): (Vec<_>, Vec<_>) = lines.iter().partition(is_change);
    machines.sort();
    (changes, machines)
}

#[test]
#[ignore = "needs the recording from evals/chasm"]
fn go_steps() {
    let file = std::env::var("CHASM_IDS").unwrap() + ".hsm";
    let recording = std::fs::read_to_string(file).unwrap();
    let mut trees: BTreeMap<String, State> = BTreeMap::new();
    let mut lines = recording.lines().peekable();
    let (mut steps, mut comparisons) = (0, 0);
    while let Some(line) = lines.next() {
        let words: Vec<&str> = line.split(' ').collect();
        match words.as_slice() {
            ["scenario", name] => {
                trees.insert((*name).to_owned(), State::default());
            }
            ["load", name, machines, transition] => {
                let state = trees.get_mut(*name).unwrap();
                state.machines = message::<StateMachineNode>(machines).children;
                state.transition = transition.parse().unwrap();
            }
            ["transition-count", name, transition] => {
                trees.get_mut(*name).unwrap().transition = transition.parse().unwrap();
            }
            ["commit", name] => {
                let state = trees.get_mut(*name).unwrap();
                state.changes.clear();
                state.transition += 1;
            }
            ["step", name, action, arguments @ ..] => {
                steps += 1;
                let state = trees.get_mut(*name).unwrap();
                let result = format_result(state.step(action, arguments));
                assert_eq!(lines.next(), Some(&*format!("error {result}")), "{line}");
                let tree = lines.next().and_then(|line| line.strip_prefix("tree "));
                let mut expected = message::<StateMachineNode>(tree.unwrap()).children;
                normalize(&mut expected);
                normalize(&mut state.machines);
                assert_eq!(state.machines, expected, "{line}");
                let mut expected = Vec::new();
                while let Some(result) = lines.next_if(|line| {
                    let results = ["dirty", "transition ", "delete", "regenerate", "validate"];
                    results.iter().any(|result| line.starts_with(result))
                }) {
                    expected.push(result.to_owned());
                }
                assert_eq!(ordered(&state.describe()), ordered(&expected), "{line}");
            }
            ["compare", key, a, b, expected] => {
                comparisons += 1;
                let key = parse_path(key).remove(0);
                let node = |data| StateMachineNode {
                    data: unhex(data).into(),
                    ..Default::default()
                };
                let result = match compare_state(&key, &node(a), &node(b)) {
                    Ok(Ordering::Less) => "less",
                    Ok(Ordering::Equal) => "equal",
                    Ok(Ordering::Greater) => "greater",
                    Err(_) => "error",
                };
                assert_eq!(result, *expected, "{line}");
            }
            _ => panic!("unexpected line {line}"),
        }
    }
    assert!(steps > 100 && comparisons > 400, "{steps} {comparisons}");
}

#[test]
fn unknown_machines_are_errors() {
    let mut machines = Machines::new();
    machines.entry("newer".to_owned()).or_default();
    let mut changes = Changes::default();
    let mut tree = Tree::new(&mut machines, &mut changes, VersionedTransition::default());
    let path = [Key::new("newer", "1")];
    let unknown = Err(Error::NotRegistered("newer".to_owned()));
    assert_eq!(tree.delete(&path), unknown);
    assert_eq!(tree.sync(&path, &StateMachineNode::default()), unknown);
    let task = Task::deserialize("newer", &[], DateTime::default(), String::new());
    assert_eq!(task, Err(Error::NotRegistered("newer".to_owned())));
}
