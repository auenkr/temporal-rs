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

pub(super) struct Schema {
    messages: Vec<HashMap<u32, Field>>,
    names: HashMap<String, usize>,
}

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
            .map(|(_, message)| {
                message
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
                        (field.number() as u32, kind)
                    })
                    .collect()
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
        let Some(kind) = schema.messages[message].get(&field.number) else {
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
/// map values follow the field or key; they go away with it. The elements of a repeated field have
/// no identity: one with unknown fields must still be there unchanged, otherwise this fails rather
/// than guess which element, if any, continues it.
pub(super) fn merge(
    schema: &Schema,
    name: &str,
    old: &[u8],
    unknown: &Unknown,
    new: &[u8],
) -> Result<Vec<u8>> {
    merge_message(schema, schema.message(name)?, old, unknown, new).map_err(|e| match e {
        MergeError::ElementChanged(number) => PersistenceError::Serialization(format!(
            "cannot write {name}: it was written by a newer server, and an element of a repeated \
             field (number {number}) that has unknown fields was changed or removed"
        )),
        MergeError::Other(e) => e,
    })
}

enum MergeError {
    ElementChanged(u32),
    Other(PersistenceError),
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

fn carry_elements<'a>(
    number: u32,
    old: &'a [u8],
    unknown: &'a [(usize, Unknown)],
    new: &[u8],
) -> Result<Carried<'a>, MergeError> {
    let old = values(old, number)?;
    let new = values(new, number)?;
    let mut carried: Carried = vec![None; new.len()];
    let mut from = 0;
    for (index, unknown) in unknown {
        let element = old.get(*index).copied().unwrap_or_default();
        let free = |i: &usize| carried[*i].is_none() && new[*i] == element;
        // Prefer the original order, which matters if there are equal elements.
        let position = (from..new.len())
            .find(free)
            .or_else(|| (0..from).find(free));
        let Some(position) = position else {
            return Err(MergeError::ElementChanged(number));
        };
        carried[position] = Some((element, unknown));
        from = position + 1;
    }
    Ok(carried)
}

fn merge_message(
    schema: &Schema,
    message: usize,
    old: &[u8],
    unknown: &Unknown,
    new: &[u8],
) -> Result<Vec<u8>, MergeError> {
    let mut repeated = HashMap::new();
    for (number, nested) in &unknown.nested {
        if let Nested::Repeated(elements) = nested {
            let carried = carry_elements(*number, old, elements, new)?;
            repeated.insert(*number, carried.into_iter());
        }
    }
    let mut out = Vec::with_capacity(new.len() + unknown.fields.len());
    for field in Fields(new) {
        let field = field?;
        let number = field.number;
        let kind = schema.messages[message].get(&number).copied();
        match (kind, unknown.nested(number)) {
            (Some(Field::Message(nested)), Some(Nested::One(unknown))) => {
                let old = values(old, number)?.last().copied().unwrap_or_default();
                let merged = merge_message(schema, nested, old, unknown, field.value)?;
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
                let merged = merge_message(schema, nested, old_value, unknown, entry.value)?;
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
            (Some(Field::Repeated(nested)), Some(Nested::Repeated(_))) => {
                let carried = repeated.get_mut(&number).and_then(Iterator::next).flatten();
                match carried {
                    Some((old, unknown)) => {
                        let merged = merge_message(schema, nested, old, unknown, field.value)?;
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
