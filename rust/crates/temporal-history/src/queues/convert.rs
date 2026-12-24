//! The queue states in the shard record (`convert.go`, `util.go`). Go and Rust read each other's.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;
use temporal_proto::temporal::server::api::enums::v1::{PredicateType, TaskType};
use temporal_proto::temporal::server::api::persistence::v1 as pb;
use temporal_proto::temporal::server::api::persistence::v1::outbound_task_predicate_attributes::Group;
use temporal_proto::temporal::server::api::persistence::v1::predicate::Attributes;
use uuid::Uuid;

use super::{Range, Scope};
use crate::error::{Error, Result};
use crate::tasks::predicates::{OutboundGroup, Predicate};
use crate::tasks::{Key, Task};
use crate::time::{from_proto_timestamp, to_proto_timestamp};

/// What a queue has not finished yet.
#[derive(Clone, Debug, PartialEq)]
pub struct QueueState {
    /// By reader. The scopes of a reader are in ascending order.
    pub reader_scopes: BTreeMap<i64, Vec<Scope>>,
    /// No reader has started with tasks from here on.
    pub exclusive_reader_high_watermark: Key,
}

/// Namespace IDs that predicates refer to by index.
#[derive(Default)]
struct TableBuilder {
    indexes: HashMap<String, u32>,
    table: Vec<Bytes>,
}

impl TableBuilder {
    /// `None` for IDs that would not come back the same.
    fn intern(&mut self, id: &str) -> Option<u32> {
        let parsed = Uuid::try_parse(id).ok()?;
        if parsed.to_string() != id {
            return None;
        }
        if let Some(index) = self.indexes.get(id) {
            return Some(*index);
        }
        let index = u32::try_from(self.table.len()).ok()?;
        self.indexes.insert(id.to_owned(), index);
        self.table.push(Bytes::copy_from_slice(parsed.as_bytes()));
        Some(index)
    }
}

/// The compact form refers to namespaces by index and writes repeated predicates once. Servers
/// that do not know it cannot read it.
pub fn to_proto(state: &QueueState, compact: bool) -> pb::QueueState {
    let mut builder = compact.then(TableBuilder::default);
    let mut reader_states = BTreeMap::new();
    for (id, scopes) in &state.reader_scopes {
        let scopes = scopes
            .iter()
            .map(|s| scope_to_proto(s, builder.as_mut()))
            .collect();
        let reader_state = if compact {
            group_by_predicate(scopes)
        } else {
            pb::QueueReaderState {
                scopes,
                predicate_groups: Vec::new(),
            }
        };
        reader_states.insert(*id, reader_state);
    }
    pb::QueueState {
        reader_states,
        exclusive_reader_high_watermark: Some(key_to_proto(state.exclusive_reader_high_watermark)),
        namespace_id_table: builder.map(|b| b.table).unwrap_or_default(),
    }
}

/// Groups the scopes whose predicate another scope repeats. The others stay as they are, because a
/// group of one saves nothing.
fn group_by_predicate(scopes: Vec<pb::QueueSliceScope>) -> pb::QueueReaderState {
    let mut groups: Vec<pb::QueueSlicePredicateGroup> = Vec::new();
    let position = |groups: &[pb::QueueSlicePredicateGroup], scope: &pb::QueueSliceScope| {
        groups.iter().position(|g| g.predicate == scope.predicate)
    };
    for (i, scope) in scopes.iter().enumerate() {
        let repeated = || {
            scopes[i + 1..]
                .iter()
                .any(|s| s.predicate == scope.predicate)
        };
        if position(&groups, scope).is_none() && repeated() {
            groups.push(pb::QueueSlicePredicateGroup {
                predicate: scope.predicate.clone(),
                ranges: Vec::new(),
            });
        }
    }
    let mut plain = Vec::new();
    for scope in scopes {
        match position(&groups, &scope) {
            Some(i) => groups[i].ranges.extend(scope.range),
            None => plain.push(scope),
        }
    }
    pb::QueueReaderState {
        scopes: plain,
        predicate_groups: groups,
    }
}

/// The second value counts the scopes that refer to an unknown namespace index. They come back with
/// the universal predicate, so that no task is lost.
///
/// Fails for states that make Go panic: unknown predicates and reversed ranges.
pub fn from_proto(state: &pb::QueueState) -> Result<(QueueState, usize)> {
    let table = &state.namespace_id_table;
    let mut unresolved = 0;
    let mut reader_scopes = BTreeMap::new();
    for (id, reader_state) in &state.reader_states {
        let mut scopes = Vec::new();
        let plain = reader_state
            .scopes
            .iter()
            .map(|s| (s.range.as_ref(), s.predicate.as_ref()));
        let grouped = reader_state.predicate_groups.iter().flat_map(|g| {
            g.ranges
                .iter()
                .map(move |r| (Some(r), g.predicate.as_ref()))
        });
        for (range, predicate) in plain.chain(grouped) {
            let (scope, resolved) = scope_from_proto(range, predicate, table)?;
            unresolved += usize::from(!resolved);
            scopes.push(scope);
        }
        if !reader_state.predicate_groups.is_empty() {
            scopes.sort_by_key(|s| s.range.min);
        }
        reader_scopes.insert(*id, scopes);
    }
    let state = QueueState {
        reader_scopes,
        exclusive_reader_high_watermark: key_from_proto(
            state.exclusive_reader_high_watermark.as_ref(),
        ),
    };
    Ok((state, unresolved))
}

/// Whether the queue has finished the task, according to its stored state.
pub fn is_task_acked(task: &Task, state: &pb::QueueState) -> Result<bool> {
    let (state, _) = from_proto(state)?;
    let key = task.key();
    if key >= state.exclusive_reader_high_watermark {
        return Ok(false);
    }
    let pending = |scopes: &Vec<Scope>| {
        scopes
            .iter()
            .take_while(|s| key >= s.range.min)
            .any(|s| s.contains(task))
    };
    Ok(!state.reader_scopes.values().any(pending))
}

pub fn key_to_proto(key: Key) -> pb::TaskKey {
    pb::TaskKey {
        fire_time: Some(to_proto_timestamp(key.fire_time)),
        task_id: key.task_id,
    }
}

pub fn key_from_proto(key: Option<&pb::TaskKey>) -> Key {
    let fire_time = from_proto_timestamp(key.and_then(|k| k.fire_time.as_ref()));
    Key::new(fire_time, key.map_or(0, |k| k.task_id))
}

fn scope_to_proto(scope: &Scope, builder: Option<&mut TableBuilder>) -> pb::QueueSliceScope {
    pb::QueueSliceScope {
        range: Some(pb::QueueSliceRange {
            inclusive_min: Some(key_to_proto(scope.range.min)),
            exclusive_max: Some(key_to_proto(scope.range.max)),
        }),
        predicate: Some(predicate_to_proto(&scope.predicate, builder)),
    }
}

/// Also returns whether all namespace indexes were known.
fn scope_from_proto(
    range: Option<&pb::QueueSliceRange>,
    predicate: Option<&pb::Predicate>,
    table: &[Bytes],
) -> Result<(Scope, bool)> {
    let range = Range::try_new(
        key_from_proto(range.and_then(|r| r.inclusive_min.as_ref())),
        key_from_proto(range.and_then(|r| r.exclusive_max.as_ref())),
    )?;
    let mut resolved = true;
    let predicate = predicate_from_proto(predicate, table, &mut resolved)?;
    if resolved {
        Ok((Scope::new(range, predicate), true))
    } else {
        Ok((Scope::new(range, Predicate::Universal), false))
    }
}

fn predicate_to_proto(
    predicate: &Predicate,
    mut builder: Option<&mut TableBuilder>,
) -> pb::Predicate {
    let mut all = |inner: &[Predicate]| {
        inner
            .iter()
            .map(|p| predicate_to_proto(p, builder.as_deref_mut()))
            .collect()
    };
    let (predicate_type, attributes) = match predicate {
        Predicate::Universal => (
            PredicateType::Universal,
            Attributes::UniversalPredicateAttributes(pb::UniversalPredicateAttributes {}),
        ),
        Predicate::Empty => (
            PredicateType::Empty,
            Attributes::EmptyPredicateAttributes(pb::EmptyPredicateAttributes {}),
        ),
        Predicate::And(inner) => (
            PredicateType::And,
            Attributes::AndPredicateAttributes(pb::AndPredicateAttributes {
                predicates: all(inner),
            }),
        ),
        Predicate::Or(inner) => (
            PredicateType::Or,
            Attributes::OrPredicateAttributes(pb::OrPredicateAttributes {
                predicates: all(inner),
            }),
        ),
        Predicate::Not(inner) => (
            PredicateType::Not,
            Attributes::NotPredicateAttributes(Box::new(pb::NotPredicateAttributes {
                predicate: Some(Box::new(predicate_to_proto(inner, builder))),
            })),
        ),
        Predicate::Namespace(ids) => {
            let mut attributes = pb::NamespaceIdPredicateAttributes::default();
            for id in ids {
                match builder.as_deref_mut().and_then(|b| b.intern(id)) {
                    Some(index) => attributes.namespace_id_indexes.push(index),
                    None => attributes.namespace_ids.push(id.clone()),
                }
            }
            (
                PredicateType::NamespaceId,
                Attributes::NamespaceIdPredicateAttributes(attributes),
            )
        }
        Predicate::Type(types) => (
            PredicateType::TaskType,
            Attributes::TaskTypePredicateAttributes(pb::TaskTypePredicateAttributes {
                task_types: types.iter().map(|t| *t as i32).collect(),
            }),
        ),
        Predicate::Destination(destinations) => (
            PredicateType::Destination,
            Attributes::DestinationPredicateAttributes(pb::DestinationPredicateAttributes {
                destinations: destinations.iter().cloned().collect(),
            }),
        ),
        Predicate::OutboundTaskGroup(groups) => (
            PredicateType::OutboundTaskGroup,
            Attributes::OutboundTaskGroupPredicateAttributes(
                pb::OutboundTaskGroupPredicateAttributes {
                    groups: groups.iter().cloned().collect(),
                },
            ),
        ),
        Predicate::OutboundTask(groups) => {
            let group = |g: &OutboundGroup| Group {
                task_group: g.task_group.clone(),
                namespace_id: g.namespace_id.clone(),
                destination: g.destination.clone(),
            };
            (
                PredicateType::OutboundTask,
                Attributes::OutboundTaskPredicateAttributes(pb::OutboundTaskPredicateAttributes {
                    groups: groups.iter().map(group).collect(),
                }),
            )
        }
    };
    pb::Predicate {
        predicate_type: predicate_type.into(),
        attributes: Some(attributes),
    }
}

fn predicate_from_proto(
    predicate: Option<&pb::Predicate>,
    table: &[Bytes],
    resolved: &mut bool,
) -> Result<Predicate> {
    let raw_type = predicate.map_or(0, |p| p.predicate_type);
    let attributes = predicate.and_then(|p| p.attributes.as_ref());
    let unknown = || {
        Error::Deserialization(format!(
            "unknown persistence task predicate type: {raw_type}"
        ))
    };
    let mut all = |inner: &[pb::Predicate]| {
        inner
            .iter()
            .map(|p| predicate_from_proto(Some(p), table, resolved))
            .collect::<Result<Vec<_>>>()
    };
    let predicate_type = PredicateType::try_from(raw_type).map_err(|_| unknown())?;
    Ok(match (predicate_type, attributes) {
        (PredicateType::Universal, _) => Predicate::Universal,
        (PredicateType::Empty, _) => Predicate::Empty,
        (PredicateType::And, Some(Attributes::AndPredicateAttributes(a))) => {
            Predicate::all(all(&a.predicates)?)
        }
        (PredicateType::Or, Some(Attributes::OrPredicateAttributes(a))) => {
            Predicate::any(all(&a.predicates)?)
        }
        (PredicateType::Not, Some(Attributes::NotPredicateAttributes(a))) => {
            predicate_from_proto(a.predicate.as_deref(), table, resolved)?.negate()
        }
        (PredicateType::NamespaceId, Some(Attributes::NamespaceIdPredicateAttributes(a))) => {
            let mut ids = a.namespace_ids.clone();
            for index in &a.namespace_id_indexes {
                let entry = usize::try_from(*index).ok().and_then(|i| table.get(i));
                match entry.and_then(|bytes| Uuid::from_slice(bytes).ok()) {
                    Some(id) => ids.push(id.to_string()),
                    None => *resolved = false,
                }
            }
            Predicate::namespace(ids)
        }
        (PredicateType::TaskType, Some(Attributes::TaskTypePredicateAttributes(a))) => {
            let types = a.task_types.iter().map(|t| {
                TaskType::try_from(*t)
                    .map_err(|_| Error::Deserialization(format!("unknown task type: {t}")))
            });
            Predicate::Type(types.collect::<Result<_>>()?)
        }
        (PredicateType::Destination, Some(Attributes::DestinationPredicateAttributes(a))) => {
            Predicate::Destination(a.destinations.iter().cloned().collect())
        }
        (
            PredicateType::OutboundTaskGroup,
            Some(Attributes::OutboundTaskGroupPredicateAttributes(a)),
        ) => Predicate::OutboundTaskGroup(a.groups.iter().cloned().collect()),
        (PredicateType::OutboundTask, Some(Attributes::OutboundTaskPredicateAttributes(a))) => {
            let group = |g: &Group| OutboundGroup {
                task_group: g.task_group.clone(),
                namespace_id: g.namespace_id.clone(),
                destination: g.destination.clone(),
            };
            Predicate::OutboundTask(a.groups.iter().map(group).collect())
        }
        (PredicateType::Unspecified, _) => return Err(unknown()),
        _ => {
            return Err(Error::Deserialization(format!(
                "attributes of a {} do not match its type",
                predicate_type.as_str_name()
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::super::testing::{key, namespace_task, range};
    use super::*;

    const A: &str = "00000000-0000-0000-0000-00000000000a";
    const B: &str = "00000000-0000-0000-0000-00000000000b";
    const C: &str = "00000000-0000-0000-0000-00000000000c";
    const D: &str = "00000000-0000-0000-0000-00000000000d";

    fn ns(ids: &[&str]) -> Predicate {
        Predicate::namespace(ids.iter().copied())
    }

    fn outbound(group: &str) -> Predicate {
        Predicate::OutboundTask(
            [OutboundGroup {
                task_group: group.into(),
                namespace_id: "n1".into(),
                destination: "d1".into(),
            }]
            .into(),
        )
    }

    /// One scope per predicate, in ascending order.
    fn state(readers: &[(i64, Vec<Predicate>)]) -> QueueState {
        let scopes = |predicates: &Vec<Predicate>| {
            let scope = |(i, p): (usize, &Predicate)| {
                let min = i as i64 * 10 + 10;
                Scope::new(range(min, min + 5), p.clone())
            };
            predicates.iter().enumerate().map(scope).collect()
        };
        QueueState {
            reader_scopes: readers.iter().map(|(id, p)| (*id, scopes(p))).collect(),
            exclusive_reader_high_watermark: Key::new(chrono::Utc::now(), 100),
        }
    }

    fn table(ids: &[&str]) -> Vec<Bytes> {
        ids.iter()
            .map(|id| Bytes::copy_from_slice(Uuid::try_parse(id).unwrap().as_bytes()))
            .collect()
    }

    fn indexes(ids: &[&str], indexes: &[u32]) -> pb::Predicate {
        pb::Predicate {
            predicate_type: PredicateType::NamespaceId.into(),
            attributes: Some(Attributes::NamespaceIdPredicateAttributes(
                pb::NamespaceIdPredicateAttributes {
                    namespace_ids: ids.iter().map(|s| s.to_string()).collect(),
                    namespace_id_indexes: indexes.to_vec(),
                },
            )),
        }
    }

    #[test]
    fn round_trips() {
        let set = |items: &[&str]| items.iter().map(|s| s.to_string()).collect();
        let cases = vec![
            (0, Predicate::Universal),
            (0, Predicate::Empty),
            (0, ns(&[])),
            (2, ns(&[A, B])),
            (2, ns(&[A, B]).negate()),
            (
                3,
                Predicate::all([Predicate::any([ns(&[A, B]), ns(&[C]).negate()]), ns(&[B])]),
            ),
            (1, ns(&[A, "legacy-id"])),
            (0, ns(&["00000000-0000-0000-0000-00000000000A"])),
            (0, outbound("g")),
            (0, Predicate::OutboundTask(Default::default()).negate()),
            (1, Predicate::any([ns(&[A]), outbound("g")])),
            (0, Predicate::Type([TaskType::UserTimer].into())),
            (0, Predicate::Type(Default::default())),
            (0, Predicate::Destination(set(&["d"]))),
            (0, Predicate::OutboundTaskGroup(set(&["g"]))),
        ];
        for (entries, predicate) in cases {
            for repeat in [1, 2] {
                let want = state(&[(0, vec![predicate.clone(); repeat])]);
                for compact in [false, true] {
                    let stored = to_proto(&want, compact);
                    let table = stored.namespace_id_table.len();
                    assert_eq!(table, if compact { entries } else { 0 }, "{predicate:?}");
                    let groups = stored.reader_states[&0].predicate_groups.len();
                    assert_eq!(groups, usize::from(compact && repeat == 2));
                    let stored = pb::QueueState::decode(&stored.encode_to_vec()[..]).unwrap();
                    assert_eq!(from_proto(&stored).unwrap(), (want.clone(), 0));
                }
            }
        }
    }

    #[test]
    fn compact_form() {
        // Reader 1 comes first, whatever the order of insertion.
        let stored = to_proto(
            &state(&[(2, vec![ns(&[D, C])]), (1, vec![ns(&[C]), ns(&[B, A])])]),
            true,
        );
        assert_eq!(stored.namespace_id_table, table(&[C, A, B, D]));
        let predicate = |reader: i64, i: usize| {
            stored.reader_states[&reader].scopes[i]
                .predicate
                .clone()
                .unwrap()
        };
        assert_eq!(predicate(1, 0), indexes(&[], &[0]));
        assert_eq!(predicate(1, 1), indexes(&[], &[1, 2]));
        assert_eq!(predicate(2, 0), indexes(&[], &[0, 3]));
    }

    #[test]
    fn groups() {
        type Case = (Vec<Predicate>, Vec<i64>, Vec<Vec<i64>>);
        let ab = || ns(&[A, B]);
        let cases: Vec<Case> = vec![
            (vec![ab(), ab(), ab()], vec![], vec![vec![10, 20, 30]]),
            (vec![ab(), ab(), ns(&[C])], vec![30], vec![vec![10, 20]]),
            (
                vec![ns(&[C]), ab(), ns(&[D]), ab()],
                vec![10, 30],
                vec![vec![20, 40]],
            ),
            (vec![ns(&[C]), ns(&[D])], vec![10, 20], vec![]),
            (
                vec![ab(), ns(&[C]), ab(), ns(&[C])],
                vec![],
                vec![vec![10, 30], vec![20, 40]],
            ),
            (
                vec![Predicate::Universal, outbound("g"), Predicate::Universal],
                vec![20],
                vec![vec![10, 30]],
            ),
        ];
        let min = |r: &pb::QueueSliceRange| r.inclusive_min.as_ref().unwrap().task_id;
        for (predicates, plain, groups) in cases {
            let want = state(&[(1, predicates)]);
            let stored = to_proto(&want, true);
            let reader = &stored.reader_states[&1];
            let got: Vec<_> = reader
                .scopes
                .iter()
                .map(|s| min(s.range.as_ref().unwrap()))
                .collect();
            assert_eq!(got, plain);
            let got: Vec<Vec<_>> = reader
                .predicate_groups
                .iter()
                .map(|g| g.ranges.iter().map(min).collect())
                .collect();
            assert_eq!(got, groups);
            // In ascending order again.
            assert_eq!(from_proto(&stored).unwrap(), (want.clone(), 0));

            let plain = to_proto(&want, false);
            assert!(plain.reader_states[&1].predicate_groups.is_empty());
        }
    }

    #[test]
    fn unknown_indexes_make_the_scope_universal() {
        let scope = |i: i64, predicate| pb::QueueSliceScope {
            predicate: Some(predicate),
            ..scope_to_proto(&Scope::new(range(i, i + 1), Predicate::Universal), None)
        };
        let not = |p| pb::Predicate {
            predicate_type: PredicateType::Not.into(),
            attributes: Some(Attributes::NotPredicateAttributes(Box::new(
                pb::NotPredicateAttributes {
                    predicate: Some(Box::new(p)),
                },
            ))),
        };
        let and = |predicates| pb::Predicate {
            predicate_type: PredicateType::And.into(),
            attributes: Some(Attributes::AndPredicateAttributes(
                pb::AndPredicateAttributes { predicates },
            )),
        };
        let mut entries = table(&[A]);
        entries.push(Bytes::from_static(b"short"));
        let state = pb::QueueState {
            namespace_id_table: entries,
            reader_states: [(
                0,
                pb::QueueReaderState {
                    scopes: vec![
                        scope(1, indexes(&["x"], &[0])),
                        scope(2, indexes(&["x"], &[1])),
                        scope(3, not(indexes(&[], &[7]))),
                        scope(4, and(vec![indexes(&[], &[0]), indexes(&[], &[2])])),
                    ],
                    predicate_groups: vec![pb::QueueSlicePredicateGroup {
                        predicate: Some(indexes(&[], &[u32::MAX])),
                        ranges: vec![scope(6, not(indexes(&[], &[]))).range.unwrap(); 2],
                    }],
                },
            )]
            .into(),
            exclusive_reader_high_watermark: None,
        };
        let (state, unresolved) = from_proto(&state).unwrap();
        assert_eq!(unresolved, 5);
        assert_eq!(state.exclusive_reader_high_watermark, Key::MIN);
        let scopes = &state.reader_scopes[&0];
        assert_eq!(scopes[0].predicate, ns(&["x", A]));
        assert_eq!(scopes.len(), 6);
        for scope in &scopes[1..] {
            assert_eq!(scope.predicate, Predicate::Universal);
        }
    }

    #[test]
    fn rejects_what_makes_go_panic() {
        let with = |predicate, range| pb::QueueState {
            reader_states: [(
                0,
                pb::QueueReaderState {
                    scopes: vec![pb::QueueSliceScope { range, predicate }],
                    predicate_groups: vec![],
                },
            )]
            .into(),
            ..Default::default()
        };
        let of_type = |predicate_type| {
            Some(pb::Predicate {
                predicate_type,
                attributes: None,
            })
        };
        assert!(from_proto(&with(of_type(1), None)).is_ok());
        for state in [
            with(None, None),
            with(of_type(99), None),
            with(of_type(PredicateType::And.into()), None),
            with(
                of_type(1),
                Some(pb::QueueSliceRange {
                    inclusive_min: Some(key_to_proto(key(2))),
                    exclusive_max: Some(key_to_proto(key(1))),
                }),
            ),
        ] {
            assert!(matches!(from_proto(&state), Err(Error::Deserialization(_))));
        }
    }

    #[test]
    fn acked_tasks() {
        let stored = to_proto(
            &QueueState {
                exclusive_reader_high_watermark: key(100),
                ..state(&[(0, vec![ns(&["a"]), ns(&["a"])]), (1, vec![ns(&["b"])])])
            },
            false,
        );
        for (namespace, id, acked) in [
            ("a", 9, true),
            ("a", 10, false),
            ("a", 15, true),
            ("a", 24, false),
            ("a", 99, true),
            ("a", 100, false),
            ("b", 10, false),
            ("b", 24, true),
            ("c", 10, true),
        ] {
            let task = namespace_task(namespace, id);
            assert_eq!(is_task_acked(&task, &stored).unwrap(), acked, "{task:?}");
        }
    }
}
