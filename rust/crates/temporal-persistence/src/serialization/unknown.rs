//! Keeps protobuf fields that this version does not know.
//!
//! Go keeps unknown fields of a decoded message and writes them back; prost drops them. After a
//! downgrade, or while a cluster is upgraded, a newer server may have written fields that the
//! Rust types lack, and a read-modify-write would erase them. So the unknown fields of a stored
//! message are collected when it is read and merged into its encoding when it is written.
//!
//! Everything works on the wire format. [`schema`] says which fields are messages.

use std::collections::HashMap;
use std::sync::LazyLock;

use prost::Message;
use prost::encoding::{WireType, decode_key, decode_varint, encode_key, encode_varint};
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FileDescriptorSet};

use crate::error::{PersistenceError, Result};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Field {
    Scalar,
    Message(usize),
    Repeated(usize),
    /// A map with the type of its values, if they are messages.
    Map(Option<usize>),
}

struct MessageType {
    fields: HashMap<u32, (Field, String)>,
    /// What to do if an element of this type in a repeated field changes. Without it, writing the
    /// change fails.
    identity: Option<Identity>,
}

pub(super) struct Schema {
    messages: Vec<MessageType>,
    names: HashMap<String, usize>,
}

/// How to tell whether an element of a repeated field continues one that was read.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Identity {
    /// The first values of these fields, which no server changes in an existing element.
    Key(&'static [u32]),
    /// Go never changes such an element in place. One that differs is another element, so the old one
    /// was removed. This includes lists that Go builds again for every write.
    Whole,
}

/// The types of the repeated fields in persisted messages. `doc/memory/persistence.md` has the
/// reasons.
const IDENTITIES: &[(&str, Identity)] = {
    use Identity::{Key, Whole};
    &[
        ("temporal.api.common.v1.Link", Whole),
        ("temporal.api.common.v1.Payload", Whole),
        (
            "temporal.api.common.v1.Payload.ExternalPayloadDetails",
            Whole,
        ),
        ("temporal.api.rules.v1.WorkflowRuleAction", Whole),
        ("temporal.api.version.v1.Alert", Whole),
        // run_id, build_id, binary_checksum
        ("temporal.api.workflow.v1.ResetPointInfo", Key(&[2, 7, 1])),
        // version
        (
            "temporal.server.api.deployment.v1.DeploymentVersionData",
            Key(&[1]),
        ),
        // branch_token
        ("temporal.server.api.history.v1.VersionHistory", Key(&[1])),
        // version, of which a history has one item
        (
            "temporal.server.api.history.v1.VersionHistoryItem",
            Key(&[2]),
        ),
        // rule and create_timestamp; only delete_timestamp changes
        (
            "temporal.server.api.persistence.v1.AssignmentRule",
            Key(&[1, 2]),
        ),
        (
            "temporal.server.api.persistence.v1.RedirectRule",
            Key(&[1, 2]),
        ),
        // id
        ("temporal.server.api.persistence.v1.BuildId", Key(&[1])),
        // versioned_transition and versioned_transition_offset
        (
            "temporal.server.api.persistence.v1.ChasmComponentAttributes.Task",
            Key(&[5, 6]),
        ),
        // set_ids, of which the first never changes
        (
            "temporal.server.api.persistence.v1.CompatibleVersionSet",
            Key(&[1]),
        ),
        ("temporal.server.api.persistence.v1.FailoverStatus", Whole),
        ("temporal.server.api.persistence.v1.FairnessKeyCount", Whole),
        (
            "temporal.server.api.persistence.v1.HistoryBranchRange",
            Whole,
        ),
        ("temporal.server.api.taskqueue.v1.LimiterRef", Whole),
        (
            "temporal.server.api.persistence.v1.OutboundTaskPredicateAttributes.Group",
            Whole,
        ),
        ("temporal.server.api.persistence.v1.Predicate", Whole),
        (
            "temporal.server.api.persistence.v1.QueueSlicePredicateGroup",
            Whole,
        ),
        ("temporal.server.api.persistence.v1.QueueSliceRange", Whole),
        ("temporal.server.api.persistence.v1.QueueSliceScope", Whole),
        (
            "temporal.server.api.persistence.v1.ReplicationTaskInfo",
            Whole,
        ),
        ("temporal.server.api.persistence.v1.StateMachineKey", Whole),
        (
            "temporal.server.api.persistence.v1.StateMachineTaskInfo",
            Whole,
        ),
        // deadline
        (
            "temporal.server.api.persistence.v1.StateMachineTimerGroup",
            Key(&[2]),
        ),
        (
            "temporal.server.api.persistence.v1.StateMachineTombstone",
            Whole,
        ),
        (
            "temporal.server.api.persistence.v1.StateMachineTombstoneBatch",
            Whole,
        ),
        // key
        ("temporal.server.api.persistence.v1.SubqueueInfo", Key(&[1])),
        // namespace_failover_version
        (
            "temporal.server.api.persistence.v1.VersionedTransition",
            Key(&[1]),
        ),
        ("temporal.api.worker.v1.WorkerCommand", Whole),
    ]
};

/// Repeated fields between which Go moves the whole list: `transition_history` and
/// `previous_transition_history`.
const MOVES: (&str, [u32; 2]) = (
    "temporal.server.api.persistence.v1.WorkflowExecutionInfo",
    [80, 100],
);

/// The messages of every file compiled into `temporal-proto`.
pub(super) fn schema() -> &'static Schema {
    static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
        let set = FileDescriptorSet::decode(temporal_proto::FILE_DESCRIPTOR_SET)
            .expect("the embedded descriptor set is valid");
        Schema::new(&set)
    });
    &SCHEMA
}

impl Schema {
    fn new(set: &FileDescriptorSet) -> Self {
        fn collect<'a>(
            scope: &str,
            messages: &'a [DescriptorProto],
            out: &mut Vec<(String, &'a DescriptorProto)>,
        ) {
            for message in messages {
                let name = format!("{scope}.{}", message.name());
                collect(&name, &message.nested_type, out);
                out.push((name, message));
            }
        }
        let mut all = Vec::new();
        for file in &set.file {
            let scope = match file.package() {
                "" => String::new(),
                package => format!(".{package}"),
            };
            collect(&scope, &file.message_type, &mut all);
        }
        let names: HashMap<_, _> = all
            .iter()
            .enumerate()
            .map(|(i, (name, _))| (name.clone(), i))
            .collect();
        let message_type = |field: &prost_types::FieldDescriptorProto| {
            (field.r#type() == Type::Message)
                .then(|| names.get(field.type_name()).copied())
                .flatten()
        };
        let messages = all
            .iter()
            .map(|(name, message)| {
                let fields = message
                    .field
                    .iter()
                    .map(|field| {
                        let kind = match message_type(field) {
                            None => Field::Scalar,
                            Some(nested) if field.label() != Label::Repeated => {
                                Field::Message(nested)
                            }
                            Some(nested) => {
                                let entry = all[nested].1;
                                if entry.options.as_ref().is_some_and(|o| o.map_entry()) {
                                    let value = entry.field.iter().find(|f| f.number() == 2);
                                    Field::Map(value.and_then(message_type))
                                } else {
                                    Field::Repeated(nested)
                                }
                            }
                        };
                        (field.number() as u32, (kind, field.name().to_owned()))
                    })
                    .collect();
                let identity = IDENTITIES
                    .iter()
                    .find(|(message, _)| name.strip_prefix('.') == Some(*message));
                MessageType {
                    fields,
                    identity: identity.map(|(_, identity)| *identity),
                }
            })
            .collect();
        Self { messages, names }
    }

    /// `name` without a leading dot, as in `prost::Name::full_name`.
    fn message(&self, name: &str) -> Result<usize> {
        self.names
            .get(&format!(".{name}"))
            .copied()
            .ok_or_else(|| PersistenceError::Internal(format!("no descriptor for message {name}")))
    }
}

/// The unknown fields of a message and of the messages inside it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Unknown {
    /// Encoded fields, tags included.
    fields: Vec<u8>,
    nested: Vec<(u32, Nested)>,
}

#[derive(Clone, Debug, PartialEq)]
enum Nested {
    One(Unknown),
    /// By map key, see [`Entry::key`].
    Map(Vec<(Vec<u8>, Unknown)>),
    /// By position.
    Repeated(Vec<(usize, Unknown)>),
}

impl Unknown {
    pub(super) fn is_empty(&self) -> bool {
        self.fields.is_empty() && self.nested.is_empty()
    }

    fn nested(&self, number: u32) -> Option<&Nested> {
        self.nested
            .iter()
            .find_map(|(n, nested)| (*n == number).then_some(nested))
    }

    /// Adds what was found in one occurrence of a field.
    fn add(&mut self, number: u32, found: Nested) {
        let Some((_, existing)) = self.nested.iter_mut().find(|(n, _)| *n == number) else {
            self.nested.push((number, found));
            return;
        };
        match (existing, found) {
            // A message field that occurs twice is merged.
            (Nested::One(a), Nested::One(b)) => {
                a.fields.extend(b.fields);
                for (number, nested) in b.nested {
                    a.add(number, nested);
                }
            }
            (Nested::Map(a), Nested::Map(b)) => {
                for (key, unknown) in b {
                    // The last entry of a key wins.
                    a.retain(|(k, _)| *k != key);
                    a.push((key, unknown));
                }
            }
            (Nested::Repeated(a), Nested::Repeated(b)) => a.extend(b),
            _ => unreachable!("a field has one kind"),
        }
    }
}

fn corrupt(e: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Deserialization(format!("error deserializing using Proto3 encoding: {e}"))
}

struct RawField<'a> {
    number: u32,
    wire_type: WireType,
    /// Tag and value.
    raw: &'a [u8],
    /// The value; for length-delimited fields without the length.
    value: &'a [u8],
}

struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn read(&mut self) -> Result<RawField<'a>> {
        let start = self.0;
        let mut rest = start;
        let (number, wire_type) = decode_key(&mut rest).map_err(corrupt)?;
        let mut before_value = rest;
        let len = match wire_type {
            WireType::Varint => {
                decode_varint(&mut rest).map_err(corrupt)?;
                before_value.len() - rest.len()
            }
            WireType::SixtyFourBit => 8,
            WireType::ThirtyTwoBit => 4,
            WireType::LengthDelimited => {
                let len = decode_varint(&mut rest).map_err(corrupt)?;
                before_value = rest;
                usize::try_from(len).map_err(corrupt)?
            }
            WireType::StartGroup | WireType::EndGroup => {
                return Err(corrupt("groups are not supported"));
            }
        };
        if before_value.len() < len {
            return Err(corrupt("buffer underflow"));
        }
        let (value, rest) = before_value.split_at(len);
        self.0 = rest;
        Ok(RawField {
            number,
            wire_type,
            raw: &start[..start.len() - rest.len()],
            value,
        })
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = Result<RawField<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let field = self.read();
        if field.is_err() {
            self.0 = &[];
        }
        Some(field)
    }
}

#[derive(Default)]
struct Entry<'a> {
    /// The encoded key without its tag. Empty for the default key, which prost does not write.
    key: Vec<u8>,
    value: &'a [u8],
}

impl<'a> Entry<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self> {
        let mut entry = Self::default();
        for field in Fields(bytes) {
            let field = field?;
            match field.number {
                1 => {
                    entry.key = field.value.to_vec();
                    if field.wire_type != WireType::LengthDelimited
                        && entry.key.iter().all(|b| *b == 0)
                    {
                        entry.key.clear();
                    }
                }
                2 => entry.value = field.value,
                _ => {}
            }
        }
        Ok(entry)
    }
}

/// Collects the unknown fields of an encoded message. Allocates only if there are any.
pub(super) fn collect(schema: &Schema, name: &str, bytes: &[u8]) -> Result<Unknown> {
    collect_message(schema, schema.message(name)?, bytes)
}

fn collect_message(schema: &Schema, message: usize, bytes: &[u8]) -> Result<Unknown> {
    let mut unknown = Unknown::default();
    let mut positions: Vec<(u32, usize)> = Vec::new();
    for field in Fields(bytes) {
        let field = field?;
        let Some((kind, _)) = schema.messages[message].fields.get(&field.number) else {
            unknown.fields.extend_from_slice(field.raw);
            continue;
        };
        match *kind {
            Field::Scalar | Field::Map(None) => {}
            Field::Message(nested) => {
                let found = collect_message(schema, nested, field.value)?;
                if !found.is_empty() {
                    unknown.add(field.number, Nested::One(found));
                }
            }
            Field::Map(Some(nested)) => {
                let entry = Entry::parse(field.value)?;
                let found = collect_message(schema, nested, entry.value)?;
                if !found.is_empty() {
                    unknown.add(field.number, Nested::Map(vec![(entry.key, found)]));
                }
            }
            Field::Repeated(nested) => {
                let index = match positions.iter_mut().find(|(n, _)| *n == field.number) {
                    Some((_, next)) => {
                        *next += 1;
                        *next - 1
                    }
                    None => {
                        positions.push((field.number, 1));
                        0
                    }
                };
                let found = collect_message(schema, nested, field.value)?;
                if !found.is_empty() {
                    unknown.add(field.number, Nested::Repeated(vec![(index, found)]));
                }
            }
        }
    }
    Ok(unknown)
}

/// Adds unknown fields to `new`, the encoding of the changed message.
///
/// `old` is prost's encoding of the message as it was read. Unknown fields of singular messages and
/// map values follow the field or key; they go away with it. In repeated fields they follow the
/// element, see [`carry_elements`].
pub(super) fn merge(
    schema: &Schema,
    name: &str,
    old: &[u8],
    unknown: &Unknown,
    new: &[u8],
) -> Result<Vec<u8>> {
    merge_message(schema, schema.message(name)?, old, unknown, new).map_err(|e| match e {
        MergeError::Conflict(path) => PersistenceError::UnknownFieldsConflict {
            message: name.to_owned(),
            field: path.into_iter().rev().collect::<Vec<_>>().join("."),
        },
        MergeError::Other(e) => e,
    })
}

enum MergeError {
    /// An element of a repeated field was changed and cannot be identified. Has the path to the
    /// field, innermost first.
    Conflict(Vec<String>),
    Other(PersistenceError),
}

impl MergeError {
    fn inside(mut self, field: &str) -> Self {
        if let Self::Conflict(path) = &mut self {
            path.push(field.to_owned());
        }
        self
    }
}

impl From<PersistenceError> for MergeError {
    fn from(e: PersistenceError) -> Self {
        Self::Other(e)
    }
}

fn put_bytes(out: &mut Vec<u8>, number: u32, value: &[u8]) {
    encode_key(number, WireType::LengthDelimited, out);
    encode_varint(value.len() as u64, out);
    out.extend_from_slice(value);
}

/// The values of every occurrence of a field.
fn values(bytes: &[u8], number: u32) -> Result<Vec<&[u8]>> {
    Fields(bytes)
        .filter_map(|field| match field {
            Ok(field) => (field.number == number).then_some(Ok(field.value)),
            Err(e) => Some(Err(e)),
        })
        .collect()
}

/// For each element of `new` the unknown fields it takes over, with the old element.
type Carried<'a> = Vec<Option<(&'a [u8], &'a Unknown)>>;

/// Finds the elements that continue those with unknown fields: first the ones that did not change,
/// then by [`Identity`]. An element that is not found was removed, and its unknown fields with it.
fn carry_elements<'a>(
    identity: Option<Identity>,
    old: &[&'a [u8]],
    unknown: &'a [(usize, Unknown)],
    new: &[&[u8]],
) -> Result<Carried<'a>, MergeError> {
    let conflict = || MergeError::Conflict(Vec::new());
    let mut carried: Carried = vec![None; new.len()];
    let mut taken = vec![false; new.len()];
    let mut take_equal = |element: &[u8], from: &mut usize| {
        let free = |i: &usize| !taken[*i] && new[*i] == element;
        // Prefer the original order, which matters if there are equal elements.
        let position = (*from..new.len())
            .find(free)
            .or_else(|| (0..*from).find(free))?;
        taken[position] = true;
        *from = position + 1;
        Some(position)
    };
    let mut changed = Vec::new();
    let mut from = 0;
    for (index, unknown) in unknown {
        let element = old.get(*index).copied().unwrap_or_default();
        match take_equal(element, &mut from) {
            Some(position) => carried[position] = Some((element, unknown)),
            None => changed.push((element, unknown)),
        }
    }
    if changed.is_empty() {
        return Ok(carried);
    }
    // What is left after this is new or changed.
    from = 0;
    for (index, element) in old.iter().enumerate() {
        if unknown.iter().all(|(i, _)| *i != index) {
            take_equal(element, &mut from);
        }
    }
    let candidates: Vec<usize> = (0..new.len()).filter(|i| !taken[*i]).collect();
    if candidates.is_empty() {
        return Ok(carried);
    }
    for (element, unknown) in changed {
        let fields = match identity {
            Some(Identity::Key(fields)) => fields,
            Some(Identity::Whole) => continue,
            None => return Err(conflict()),
        };
        let key = element_key(element, fields)?;
        let mut continued = None;
        for position in &candidates {
            if element_key(new[*position], fields)? == key && continued.replace(*position).is_some()
            {
                return Err(conflict());
            }
        }
        if let Some(position) = continued
            && carried[position].replace((element, unknown)).is_some()
        {
            return Err(conflict());
        }
    }
    Ok(carried)
}

fn element_key<'a>(element: &'a [u8], fields: &[u32]) -> Result<Vec<&'a [u8]>> {
    fields
        .iter()
        .map(|number| {
            Ok(values(element, *number)?
                .first()
                .copied()
                .unwrap_or_default())
        })
        .collect()
}

/// The field of the old message that a repeated field continues.
fn source_field(
    schema: &Schema,
    message: usize,
    number: u32,
    old: &[u8],
    new: &[u8],
) -> Result<u32> {
    let (name, [a, b]) = MOVES;
    if (number != a && number != b) || schema.message(name)? != message {
        return Ok(number);
    }
    let other = if number == a { b } else { a };
    let moved = values(new, other)?.is_empty()
        && !values(old, other)?.is_empty()
        && values(old, number)? != values(new, number)?;
    Ok(if moved { other } else { number })
}

fn merge_message(
    schema: &Schema,
    message: usize,
    old: &[u8],
    unknown: &Unknown,
    new: &[u8],
) -> Result<Vec<u8>, MergeError> {
    let fields = &schema.messages[message].fields;
    let mut repeated = HashMap::new();
    let has_elements = |(_, nested): &(u32, Nested)| matches!(nested, Nested::Repeated(_));
    if unknown.nested.iter().any(has_elements) {
        for (number, (kind, name)) in fields {
            let Field::Repeated(element) = kind else {
                continue;
            };
            let source = source_field(schema, message, *number, old, new)?;
            if let Some(Nested::Repeated(elements)) = unknown.nested(source) {
                let carried = carry_elements(
                    schema.messages[*element].identity,
                    &values(old, source)?,
                    elements,
                    &values(new, *number)?,
                )
                .map_err(|e| e.inside(name))?;
                repeated.insert(*number, carried.into_iter());
            }
        }
    }
    let mut out = Vec::with_capacity(new.len() + unknown.fields.len());
    for field in Fields(new) {
        let field = field?;
        let number = field.number;
        let (kind, name) = match fields.get(&number) {
            Some((kind, name)) => (Some(*kind), name.as_str()),
            None => (None, ""),
        };
        match (kind, unknown.nested(number)) {
            (Some(Field::Message(nested)), Some(Nested::One(unknown))) => {
                let old = values(old, number)?.last().copied().unwrap_or_default();
                let merged = merge_message(schema, nested, old, unknown, field.value)
                    .map_err(|e| e.inside(name))?;
                put_bytes(&mut out, number, &merged);
            }
            (Some(Field::Map(Some(nested))), Some(Nested::Map(entries))) => {
                let entry = Entry::parse(field.value)?;
                let Some((_, unknown)) = entries.iter().find(|(key, _)| *key == entry.key) else {
                    out.extend_from_slice(field.raw);
                    continue;
                };
                let mut old_value: &[u8] = &[];
                for candidate in values(old, number)? {
                    let candidate = Entry::parse(candidate)?;
                    if candidate.key == entry.key {
                        old_value = candidate.value;
                    }
                }
                let merged = merge_message(schema, nested, old_value, unknown, entry.value)
                    .map_err(|e| e.inside(name))?;
                let mut bytes = Vec::new();
                for part in Fields(field.value) {
                    let part = part?;
                    if part.number == 1 {
                        bytes.extend_from_slice(part.raw);
                    }
                }
                put_bytes(&mut bytes, 2, &merged);
                put_bytes(&mut out, number, &bytes);
            }
            (Some(Field::Repeated(nested)), _) => {
                let carried = repeated.get_mut(&number).and_then(Iterator::next).flatten();
                match carried {
                    Some((old, unknown)) => {
                        let merged = merge_message(schema, nested, old, unknown, field.value)
                            .map_err(|e| e.inside(name))?;
                        put_bytes(&mut out, number, &merged);
                    }
                    None => out.extend_from_slice(field.raw),
                }
            }
            _ => out.extend_from_slice(field.raw),
        }
    }
    out.extend_from_slice(&unknown.fields);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use prost::Name;
    use temporal_proto::temporal::server::api::persistence::v1 as pb;

    use super::*;

    /// A new repeated field in a persisted message needs a decision: see how Go changes its
    /// elements, then add their type to `IDENTITIES`.
    #[test]
    fn every_persisted_element_type_has_an_identity() {
        let roots = [
            pb::ActivityInfo::full_name(),
            pb::AllocatedTaskInfo::full_name(),
            pb::ArchivalTaskInfo::full_name(),
            pb::ChasmNodeMetadata::full_name(),
            pb::Checksum::full_name(),
            pb::ChildExecutionInfo::full_name(),
            pb::ClusterMetadata::full_name(),
            pb::HistoryBranch::full_name(),
            pb::HistoryTreeInfo::full_name(),
            pb::NamespaceDetail::full_name(),
            pb::NexusEndpoint::full_name(),
            pb::OutboundTaskInfo::full_name(),
            pb::Queue::full_name(),
            pb::QueueMetadata::full_name(),
            pb::ReplicationTaskInfo::full_name(),
            pb::RequestCancelInfo::full_name(),
            pb::ShardInfo::full_name(),
            pb::SignalInfo::full_name(),
            pb::TaskQueueInfo::full_name(),
            pb::TaskQueueUserData::full_name(),
            pb::TimerInfo::full_name(),
            pb::TimerTaskInfo::full_name(),
            pb::TransferTaskInfo::full_name(),
            pb::VisibilityTaskInfo::full_name(),
            pb::WorkflowExecutionInfo::full_name(),
            pb::WorkflowExecutionState::full_name(),
        ];
        let schema = schema();
        let mut queue: Vec<usize> = roots.iter().map(|r| schema.message(r).unwrap()).collect();
        let mut seen = HashSet::new();
        let mut elements = HashSet::new();
        while let Some(message) = queue.pop() {
            if !seen.insert(message) {
                continue;
            }
            for (kind, _) in schema.messages[message].fields.values() {
                match kind {
                    Field::Scalar | Field::Map(None) => {}
                    Field::Message(nested) | Field::Map(Some(nested)) => queue.push(*nested),
                    Field::Repeated(nested) => {
                        elements.insert(*nested);
                        queue.push(*nested);
                    }
                }
            }
        }
        let mut missing: Vec<&String> = schema
            .names
            .iter()
            .filter(|(_, i)| elements.contains(i) && schema.messages[**i].identity.is_none())
            .map(|(name, _)| name)
            .collect();
        missing.sort();
        assert!(missing.is_empty(), "no identity for {missing:#?}");

        for (name, identity) in IDENTITIES {
            let message = schema.message(name).unwrap();
            assert!(elements.contains(&message), "{name} is not persisted");
            if let Identity::Key(fields) = identity {
                for number in *fields {
                    assert!(
                        schema.messages[message].fields.contains_key(number),
                        "{name}"
                    );
                }
            }
        }
        let (name, fields) = MOVES;
        let message = &schema.messages[schema.message(name).unwrap()];
        assert_eq!(
            fields.map(|number| message.fields[&number].1.as_str()),
            ["transition_history", "previous_transition_history"]
        );
    }
}
