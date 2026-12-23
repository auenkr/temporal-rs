//! Decoding with the semantics of Go's `gopkg.in/yaml.v3`.
//!
//! Go services decode several files into the same struct, so decoding updates a value in place:
//! structs merge field by field, maps merge key by key with whole values replaced, and slices are
//! replaced. Scalars keep their source text when the target is a string, YAML 1.1 booleans work
//! only for `bool` targets, and null leaves non-nullable targets unchanged.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

use base64::Engine;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Offset, Utc};
use libyaml_safer::{EventData, Parser, ScalarStyle};

use super::{Duration, Time, Value, strconv};

/// A decoding failure. Like Go, type mismatches are collected so that all of them are reported.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}", self.format())]
pub struct Error {
    problems: Vec<String>,
    type_errors: bool,
}

impl Error {
    pub fn new(problem: impl Into<String>) -> Self {
        Self {
            problems: vec![problem.into()],
            type_errors: false,
        }
    }

    fn format(&self) -> String {
        if self.type_errors {
            format!("yaml: unmarshal errors:\n  {}", self.problems.join("\n  "))
        } else {
            self.problems.join("\n")
        }
    }
}

fn fail<T>(problem: impl fmt::Display) -> Result<T, Error> {
    Err(Error::new(format!("yaml: {problem}")))
}

/// Decodes the first document of `input` into `out`. An empty document leaves `out` unchanged.
pub fn unmarshal<T: Decode>(input: &str, out: &mut T) -> Result<(), Error> {
    let document = Document::parse(input)?;
    let Some(root) = document.root else {
        return Ok(());
    };
    let mut decoder = Decoder::new(&document);
    decoder.unmarshal(root, out)?;
    decoder.finish()
}

pub fn from_str<T: Decode + Default>(input: &str) -> Result<T, Error> {
    let mut out = T::default();
    unmarshal(input, &mut out)?;
    Ok(out)
}

pub type NodeId = usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Scalar,
    Sequence,
    Mapping,
    Alias,
}

#[derive(Debug)]
struct Node {
    kind: Kind,
    /// Short form, such as `!!str`; empty for aliases.
    tag: String,
    value: String,
    quoted: bool,
    line: u64,
    children: Vec<NodeId>,
    target: NodeId,
}

#[derive(Debug)]
struct Document {
    nodes: Vec<Node>,
    root: Option<NodeId>,
}

const LONG_TAG_PREFIX: &str = "tag:yaml.org,2002:";

fn short_tag(tag: &str) -> String {
    match tag.strip_prefix(LONG_TAG_PREFIX) {
        Some(rest) => format!("!!{rest}"),
        None => tag.to_owned(),
    }
}

impl Document {
    fn parse(input: &str) -> Result<Self, Error> {
        let mut bytes = input.as_bytes();
        let mut parser = Parser::new();
        parser.set_input_string(&mut bytes);

        let mut document = Self {
            nodes: Vec::new(),
            root: None,
        };
        let mut anchors: HashMap<String, NodeId> = HashMap::new();
        let mut open: Vec<NodeId> = Vec::new();
        loop {
            let event = parser
                .parse()
                .map_err(|e| Error::new(format!("yaml: {e}")))?;
            let line = event.start_mark.line + 1;
            let (node, anchor, container) = match event.data {
                EventData::StreamStart { .. } | EventData::DocumentStart { .. } => continue,
                // yaml.Unmarshal reads only the first document.
                EventData::StreamEnd | EventData::DocumentEnd { .. } => return Ok(document),
                EventData::SequenceEnd | EventData::MappingEnd => {
                    open.pop();
                    continue;
                }
                EventData::Alias { anchor } => {
                    let Some(&target) = anchors.get(&anchor) else {
                        return fail(format_args!("unknown anchor '{anchor}' referenced"));
                    };
                    let node = Node {
                        kind: Kind::Alias,
                        tag: String::new(),
                        value: anchor,
                        quoted: false,
                        line,
                        children: Vec::new(),
                        target,
                    };
                    (node, None, false)
                }
                EventData::Scalar {
                    anchor,
                    tag,
                    value,
                    style,
                    ..
                } => {
                    let quoted = !matches!(style, ScalarStyle::Any | ScalarStyle::Plain);
                    let tag = match tag.as_deref() {
                        Some(tag) if !tag.is_empty() && tag != "!" => short_tag(tag),
                        _ if quoted => "!!str".to_owned(),
                        _ if value == "<<" => "!!merge".to_owned(),
                        _ => resolve("", &value)?.0,
                    };
                    let node = Node {
                        kind: Kind::Scalar,
                        tag,
                        value,
                        quoted,
                        line,
                        children: Vec::new(),
                        target: 0,
                    };
                    (node, anchor, false)
                }
                EventData::SequenceStart { anchor, tag, .. } => (
                    Node::container(Kind::Sequence, tag, "!!seq", line),
                    anchor,
                    true,
                ),
                EventData::MappingStart { anchor, tag, .. } => (
                    Node::container(Kind::Mapping, tag, "!!map", line),
                    anchor,
                    true,
                ),
            };
            let id = document.nodes.len();
            document.nodes.push(node);
            if let Some(anchor) = anchor {
                anchors.insert(anchor, id);
            }
            match open.last() {
                Some(&parent) => document.nodes[parent].children.push(id),
                None => document.root = Some(id),
            }
            if container {
                open.push(id);
            }
        }
    }

    fn short_tag(&self, id: NodeId) -> &str {
        let node = &self.nodes[id];
        match node.kind {
            Kind::Alias => self.short_tag(node.target),
            _ => &node.tag,
        }
    }

    fn is_merge(&self, id: NodeId) -> bool {
        let node = &self.nodes[id];
        node.kind == Kind::Scalar && node.value == "<<" && node.tag == "!!merge"
    }
}

impl Node {
    fn container(kind: Kind, tag: Option<String>, default_tag: &str, line: u64) -> Self {
        let tag = match tag.as_deref() {
            Some(tag) if !tag.is_empty() && tag != "!" => short_tag(tag),
            _ => default_tag.to_owned(),
        };
        Self {
            kind,
            tag,
            value: String::new(),
            quoted: false,
            line,
            children: Vec::new(),
            target: 0,
        }
    }
}

/// The value of a plain scalar, with its short tag. Port of `resolve.go`.
fn resolve(tag: &str, input: &str) -> Result<(String, Value), Error> {
    if !matches!(
        tag,
        "" | "!!str" | "!!bool" | "!!int" | "!!float" | "!!null" | "!!timestamp"
    ) {
        return Ok((tag.to_owned(), Value::String(input.to_owned())));
    }
    let (resolved_tag, value) = resolve_untagged(tag, input);
    if tag.is_empty() || tag == resolved_tag || tag == "!!str" {
        return Ok((resolved_tag.to_owned(), value));
    }
    if let ("!!float", Value::Int(i)) = (tag, &value) {
        return Ok(("!!float".to_owned(), Value::Float(*i as f64)));
    }
    fail(format_args!(
        "cannot decode {resolved_tag} `{input}` as a {tag}"
    ))
}

fn resolve_untagged(tag: &str, input: &str) -> (&'static str, Value) {
    let string = || ("!!str", Value::String(input.to_owned()));
    if tag == "!!str" {
        return string();
    }
    match input {
        "true" | "True" | "TRUE" => return ("!!bool", Value::Bool(true)),
        "false" | "False" | "FALSE" => return ("!!bool", Value::Bool(false)),
        "" | "~" | "null" | "Null" | "NULL" => return ("!!null", Value::Null),
        ".nan" | ".NaN" | ".NAN" => return ("!!float", Value::Float(f64::NAN)),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => {
            return ("!!float", Value::Float(f64::INFINITY));
        }
        "-.inf" | "-.Inf" | "-.INF" => return ("!!float", Value::Float(f64::NEG_INFINITY)),
        _ => {}
    }
    match input.as_bytes()[0] {
        b'.' => match strconv::parse_float(input) {
            Some(f) => ("!!float", Value::Float(f)),
            None => string(),
        },
        b'+' | b'-' | b'0'..=b'9' => {
            if matches!(tag, "" | "!!timestamp")
                && let Some(t) = parse_timestamp(input)
            {
                return ("!!timestamp", Value::Time(t));
            }
            let plain = input.replace('_', "");
            if let Some(i) = strconv::parse_int(&plain, 0) {
                return ("!!int", Value::Int(i));
            }
            if let Some(u) = strconv::parse_uint(&plain, 0) {
                return ("!!int", Value::Uint(u));
            }
            if is_yaml_float(&plain)
                && let Some(f) = strconv::parse_float(&plain)
            {
                return ("!!float", Value::Float(f));
            }
            string()
        }
        _ => string(),
    }
}

/// `^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$`
fn is_yaml_float(s: &str) -> bool {
    let s = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (mantissa, exponent) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], Some(&s[i + 1..])),
        None => (s, None),
    };
    let digits = |s: &str| s.bytes().all(|c| c.is_ascii_digit());
    let mantissa_ok = match mantissa.split_once('.') {
        Some(("", fraction)) => !fraction.is_empty() && digits(fraction),
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => !mantissa.is_empty() && digits(mantissa),
    };
    let exponent_ok = exponent.is_none_or(|e| {
        let e = e.strip_prefix(['-', '+']).unwrap_or(e);
        !e.is_empty() && digits(e)
    });
    mantissa_ok && exponent_ok
}

/// The timestamp formats `yaml.v3` accepts: a date, a date and time separated by a space, or
/// RFC 3339 with `T` or `t`. Month, day, hour, minute and second may have one digit.
fn parse_timestamp(s: &str) -> Option<Time> {
    let bytes = s.as_bytes();
    if bytes.len() < 5 || !bytes[..4].iter().all(u8::is_ascii_digit) || bytes[4] != b'-' {
        return None;
    }
    let mut rest = &s[5..];
    let year: i32 = s[..4].parse().ok()?;
    let month = short_number(&mut rest)?;
    rest = rest.strip_prefix('-')?;
    let day = short_number(&mut rest)?;
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let utc = Utc.fix();
    if rest.is_empty() {
        return Some(date.and_time(NaiveTime::MIN).and_utc().with_timezone(&utc));
    }
    let separator = rest.chars().next()?;
    if !matches!(separator, 'T' | 't' | ' ') {
        return None;
    }
    rest = &rest[1..];
    let hour = short_number(&mut rest)?;
    rest = rest.strip_prefix(':')?;
    let minute = short_number(&mut rest)?;
    rest = rest.strip_prefix(':')?;
    let second = short_number(&mut rest)?;
    let mut nanos = 0;
    if let Some(after) = rest.strip_prefix(['.', ',']) {
        let len = after.bytes().take_while(u8::is_ascii_digit).count();
        if len == 0 {
            return None;
        }
        nanos = format!("{:0<9.9}", &after[..len]).parse().ok()?;
        rest = &after[len..];
    }
    let naive = NaiveDateTime::new(
        date,
        NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)?,
    );
    if separator == ' ' {
        return rest.is_empty().then(|| naive.and_utc().with_timezone(&utc));
    }
    let offset = if rest == "Z" {
        utc
    } else {
        let bytes = rest.as_bytes();
        if bytes.len() != 6 || bytes[3] != b':' {
            return None;
        }
        let sign = match bytes[0] {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        let two = |s: Option<&str>| {
            s.filter(|s| s.bytes().all(|c| c.is_ascii_digit()))?
                .parse::<i32>()
                .ok()
        };
        let (h, m) = (two(rest.get(1..3))?, two(rest.get(4..6))?);
        if h > 24 || m > 60 {
            return None;
        }
        chrono::FixedOffset::east_opt(sign * (h * 3600 + m * 60))?
    };
    naive.and_local_timezone(offset).single()
}

fn short_number(s: &mut &str) -> Option<u32> {
    let len = s.bytes().take(2).take_while(u8::is_ascii_digit).count();
    let (digits, rest) = s.split_at(len);
    *s = rest;
    digits.parse().ok()
}

/// A type that `yaml.v3` could decode into.
///
/// Methods return whether the node was good for the type. A `false` makes the enclosing slice or
/// map drop the element, exactly as in Go; mismatches must also be reported to the decoder.
pub trait Decode {
    /// Go's name for the type, for error messages.
    fn go_type() -> String;

    /// Handles null. Only pointers, maps, slices and interfaces can be set to it.
    fn decode_null(&mut self) -> bool {
        false
    }

    fn decode_scalar(
        &mut self,
        d: &mut Decoder<'_>,
        node: NodeId,
        _tag: &str,
        _value: Value,
    ) -> Result<bool, Error> {
        d.type_error(node, &Self::go_type());
        Ok(false)
    }

    fn decode_sequence(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        d.type_error(node, &Self::go_type());
        Ok(false)
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        d.type_error(node, &Self::go_type());
        Ok(false)
    }
}

/// Set of keys already seen while a `<<` merge is being applied.
type MergedKeys = HashSet<String>;

pub struct Decoder<'a> {
    document: &'a Document,
    errors: Vec<String>,
    active_aliases: HashSet<NodeId>,
    merged: Option<MergedKeys>,
    decode_count: u64,
    alias_count: u64,
    alias_depth: u64,
}

impl<'a> Decoder<'a> {
    fn new(document: &'a Document) -> Self {
        Self {
            document,
            errors: Vec::new(),
            active_aliases: HashSet::new(),
            merged: None,
            decode_count: 0,
            alias_count: 0,
            alias_depth: 0,
        }
    }

    fn finish(self) -> Result<(), Error> {
        if self.errors.is_empty() {
            Ok(())
        } else {
            Err(Error {
                problems: self.errors,
                type_errors: true,
            })
        }
    }

    fn check_aliasing(&self) -> Result<(), Error> {
        const LOW: f64 = 400_000.0;
        const HIGH: f64 = 4_000_000.0;
        if self.alias_count > 100 && self.decode_count > 1000 {
            let count = self.decode_count as f64;
            let allowed = (0.99 - 0.89 * ((count - LOW) / (HIGH - LOW))).clamp(0.10, 0.99);
            if self.alias_count as f64 / count > allowed {
                return fail("document contains excessive aliasing");
            }
        }
        Ok(())
    }

    /// Decodes a node into `out`, returning whether it was good.
    pub fn unmarshal<T: Decode + ?Sized>(
        &mut self,
        node: NodeId,
        out: &mut T,
    ) -> Result<bool, Error> {
        self.decode_count += 1;
        if self.alias_depth > 0 {
            self.alias_count += 1;
        }
        self.check_aliasing()?;
        let document = self.document;
        let n = &document.nodes[node];
        match n.kind {
            Kind::Alias => {
                if !self.active_aliases.insert(node) {
                    return fail(format_args!("anchor '{}' value contains itself", n.value));
                }
                self.alias_depth += 1;
                let good = self.unmarshal(n.target, out)?;
                self.alias_depth -= 1;
                self.active_aliases.remove(&node);
                Ok(good)
            }
            Kind::Scalar => {
                let (tag, value) = if n.quoted && n.tag == "!!str" {
                    (n.tag.clone(), Value::String(n.value.clone()))
                } else {
                    resolve(&n.tag, &n.value)?
                };
                if tag == "!!binary" {
                    let Ok(data) = base64::engine::general_purpose::STANDARD
                        .decode(n.value.replace(['\n', '\r'], ""))
                    else {
                        return fail("!!binary value contains invalid base64 data");
                    };
                    // Go strings may hold arbitrary bytes; Rust ones may not.
                    let Ok(data) = String::from_utf8(data) else {
                        return fail("!!binary value is not valid UTF-8, which is not supported");
                    };
                    return out.decode_scalar(self, node, &tag, Value::String(data));
                }
                if value == Value::Null {
                    return Ok(out.decode_null());
                }
                out.decode_scalar(self, node, &tag, value)
            }
            Kind::Sequence => out.decode_sequence(self, node),
            Kind::Mapping => {
                if !self.check_unique_keys(node) {
                    return Ok(false);
                }
                out.decode_mapping(self, node)
            }
        }
    }

    fn check_unique_keys(&mut self, node: NodeId) -> bool {
        let document = self.document;
        let mut seen: HashMap<(u8, &str), u64> = HashMap::new();
        let mut unique = true;
        for &key in document.nodes[node].children.iter().step_by(2) {
            let key = &document.nodes[key];
            match seen.entry((key.kind as u8, &key.value)) {
                std::collections::hash_map::Entry::Occupied(first) => {
                    self.errors.push(format!(
                        "line {}: mapping key {} already defined at line {}",
                        key.line,
                        strconv::quote(&key.value),
                        first.get()
                    ));
                    unique = false;
                }
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(key.line);
                }
            }
        }
        unique
    }

    /// Records a mismatch between a node and the target type.
    pub fn type_error(&mut self, node: NodeId, go_type: &str) {
        let n = &self.document.nodes[node];
        let value = match n.kind {
            Kind::Sequence | Kind::Mapping => String::new(),
            _ if n.value.len() > 10 => {
                let head: String = n.value.chars().take(7).collect();
                format!(" `{head}...`")
            }
            _ => format!(" `{}`", n.value),
        };
        self.errors.push(format!(
            "line {}: cannot unmarshal {}{value} into {go_type}",
            n.line, n.tag
        ));
    }

    /// The source text of a scalar.
    pub fn text(&self, node: NodeId) -> &'a str {
        &self.document.nodes[node].value
    }

    /// Finds a direct entry of a mapping, for types that must read one field before another.
    pub fn child(&self, mapping: NodeId, key: &str) -> Option<NodeId> {
        let node = &self.document.nodes[mapping];
        if node.kind != Kind::Mapping {
            return None;
        }
        node.children
            .as_chunks::<2>()
            .0
            .iter()
            .find(|kv| self.document.nodes[kv[0]].value == key)
            .map(|kv| kv[1])
    }

    /// Visits the entries of a mapping that decodes into a Go struct, then applies `<<`.
    ///
    /// `field` decodes the value into the field named by the key and ignores unknown names.
    pub fn struct_fields<T: Decode>(
        &mut self,
        node: NodeId,
        out: &mut T,
        mut field: impl FnMut(&mut Self, &mut T, &str, NodeId) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        let document = self.document;
        let mut merged = self.merged.take();
        let mut merge = None;
        for entry in document.nodes[node].children.as_chunks::<2>().0 {
            if document.is_merge(entry[0]) {
                merge = Some(entry[1]);
                continue;
            }
            let mut name = String::new();
            if !self.unmarshal(entry[0], &mut name)? {
                continue;
            }
            if let Some(merged) = &mut merged
                && !merged.insert(name.clone())
            {
                continue;
            }
            field(self, out, &name, entry[1])?;
        }
        self.merged = merged;
        if let Some(merge) = merge {
            self.merge(node, merge, out)?;
        }
        Ok(true)
    }

    fn merge<T: Decode>(
        &mut self,
        parent: NodeId,
        merge: NodeId,
        out: &mut T,
    ) -> Result<(), Error> {
        let document = self.document;
        let outer = self.merged.clone();
        if self.merged.is_none() {
            let mut keys = MergedKeys::new();
            for &key in document.nodes[parent].children.iter().step_by(2) {
                let mut k = Value::Null;
                if self.unmarshal(key, &mut k)? {
                    keys.insert(k.to_string());
                }
            }
            self.merged = Some(keys);
        }
        let is_map = |id: NodeId| {
            let node = &document.nodes[id];
            let node = if node.kind == Kind::Alias {
                &document.nodes[node.target]
            } else {
                node
            };
            node.kind == Kind::Mapping
        };
        let sources = match document.nodes[merge].kind {
            Kind::Sequence => document.nodes[merge].children.clone(),
            _ => vec![merge],
        };
        for source in sources {
            if !is_map(source) {
                return fail("map merge requires map or sequence of maps as the value");
            }
            self.unmarshal(source, out)?;
        }
        self.merged = outer;
        Ok(())
    }

    fn map_entries<T: Decode, K: Decode + Default + fmt::Display>(
        &mut self,
        node: NodeId,
        out: &mut T,
        mut insert: impl FnMut(&mut Self, &mut T, K, NodeId) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        let document = self.document;
        let mut merged = self.merged.take();
        let mut merge = None;
        for entry in document.nodes[node].children.as_chunks::<2>().0 {
            if document.is_merge(entry[0]) {
                merge = Some(entry[1]);
                continue;
            }
            let mut key = K::default();
            if !self.unmarshal(entry[0], &mut key)? {
                continue;
            }
            if let Some(merged) = &mut merged
                && !merged.insert(key.to_string())
            {
                continue;
            }
            insert(self, out, key, entry[1])?;
        }
        self.merged = merged;
        if let Some(merge) = merge {
            self.merge(node, merge, out)?;
        }
        Ok(true)
    }

    fn is_null(&self, node: NodeId) -> bool {
        self.document.short_tag(node) == "!!null"
    }
}

impl Decode for String {
    fn go_type() -> String {
        "string".into()
    }

    fn decode_scalar(
        &mut self,
        d: &mut Decoder<'_>,
        node: NodeId,
        tag: &str,
        value: Value,
    ) -> Result<bool, Error> {
        *self = match value {
            Value::String(s) if tag == "!!binary" => s,
            _ => d.text(node).to_owned(),
        };
        Ok(true)
    }
}

impl Decode for bool {
    fn go_type() -> String {
        "bool".into()
    }

    fn decode_scalar(
        &mut self,
        d: &mut Decoder<'_>,
        node: NodeId,
        _: &str,
        value: Value,
    ) -> Result<bool, Error> {
        *self = match value {
            Value::Bool(b) => b,
            Value::String(s)
                if matches!(&*s, "y" | "Y" | "yes" | "Yes" | "YES" | "on" | "On" | "ON") =>
            {
                true
            }
            Value::String(s)
                if matches!(&*s, "n" | "N" | "no" | "No" | "NO" | "off" | "Off" | "OFF") =>
            {
                false
            }
            _ => {
                d.type_error(node, "bool");
                return Ok(false);
            }
        };
        Ok(true)
    }
}

macro_rules! decode_integer {
    ($($type:ty => $go:literal),* $(,)?) => {
        $(impl Decode for $type {
            fn go_type() -> String {
                $go.into()
            }

            fn decode_scalar(&mut self, d: &mut Decoder<'_>, node: NodeId, _: &str, value: Value) -> Result<bool, Error> {
                let converted = match value {
                    Value::Int(i) => <$type>::try_from(i).ok(),
                    Value::Uint(u) => <$type>::try_from(u).ok(),
                    // Go truncates floats and rejects those out of range.
                    Value::Float(f) if f >= <$type>::MIN as f64 - 0.5 && f <= <$type>::MAX as f64 => Some(f as $type),
                    _ => None,
                };
                match converted {
                    Some(v) => {
                        *self = v;
                        Ok(true)
                    }
                    None => {
                        d.type_error(node, $go);
                        Ok(false)
                    }
                }
            }
        })*
    };
}

decode_integer!(i32 => "int32", i64 => "int", u32 => "uint32", u64 => "uint");

impl Decode for f64 {
    fn go_type() -> String {
        "float64".into()
    }

    fn decode_scalar(
        &mut self,
        d: &mut Decoder<'_>,
        node: NodeId,
        _: &str,
        value: Value,
    ) -> Result<bool, Error> {
        *self = match value {
            Value::Int(i) => i as f64,
            Value::Uint(u) => u as f64,
            Value::Float(f) => f,
            _ => {
                d.type_error(node, "float64");
                return Ok(false);
            }
        };
        Ok(true)
    }
}

impl Decode for Duration {
    fn go_type() -> String {
        "time.Duration".into()
    }

    /// Bare numbers are rejected, including `0`.
    fn decode_scalar(
        &mut self,
        d: &mut Decoder<'_>,
        node: NodeId,
        _: &str,
        value: Value,
    ) -> Result<bool, Error> {
        if let Value::String(s) = &value
            && let Ok(parsed) = Self::parse(s)
        {
            *self = parsed;
            return Ok(true);
        }
        d.type_error(node, "time.Duration");
        Ok(false)
    }
}

impl<T: Decode + Default> Decode for Option<T> {
    fn go_type() -> String {
        format!("*{}", T::go_type())
    }

    fn decode_null(&mut self) -> bool {
        *self = None;
        true
    }

    fn decode_scalar(
        &mut self,
        d: &mut Decoder<'_>,
        node: NodeId,
        tag: &str,
        value: Value,
    ) -> Result<bool, Error> {
        self.get_or_insert_default()
            .decode_scalar(d, node, tag, value)
    }

    fn decode_sequence(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        self.get_or_insert_default().decode_sequence(d, node)
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        self.get_or_insert_default().decode_mapping(d, node)
    }
}

impl<T: Decode + Default> Decode for Vec<T> {
    fn go_type() -> String {
        format!("[]{}", T::go_type())
    }

    fn decode_null(&mut self) -> bool {
        self.clear();
        true
    }

    /// Elements that do not decode, including nulls for non-nullable types, are dropped.
    fn decode_sequence(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        let document = d.document;
        self.clear();
        for &child in &document.nodes[node].children {
            let mut element = T::default();
            if d.unmarshal(child, &mut element)? {
                self.push(element);
            }
        }
        Ok(true)
    }
}

impl<K: Decode + Default + Ord + fmt::Display, V: Decode + Default> Decode for BTreeMap<K, V> {
    fn go_type() -> String {
        format!("map[{}]{}", K::go_type(), V::go_type())
    }

    fn decode_null(&mut self) -> bool {
        self.clear();
        true
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        d.map_entries(node, self, |d, map: &mut Self, key: K, child| {
            let mut value = V::default();
            if d.unmarshal(child, &mut value)? || d.is_null(child) && !map.contains_key(&key) {
                map.insert(key, value);
            }
            Ok(())
        })
    }
}

impl Decode for Value {
    fn go_type() -> String {
        "interface {}".into()
    }

    fn decode_null(&mut self) -> bool {
        *self = Self::Null;
        true
    }

    fn decode_scalar(
        &mut self,
        _: &mut Decoder<'_>,
        _: NodeId,
        _: &str,
        value: Value,
    ) -> Result<bool, Error> {
        *self = value;
        Ok(true)
    }

    fn decode_sequence(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        let mut list = Vec::new();
        list.decode_sequence(d, node)?;
        *self = Self::List(list);
        Ok(true)
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        let document = d.document;
        let string_keys = document.nodes[node]
            .children
            .iter()
            .step_by(2)
            .all(|&key| matches!(document.short_tag(key), "!!str" | "!!merge"));
        if string_keys {
            let mut map = BTreeMap::<String, Value>::new();
            map.decode_mapping(d, node)?;
            *self = Self::Map(map);
        } else {
            let mut map = AnyMap::default();
            map.decode_mapping(d, node)?;
            *self = Self::AnyMap(map.0);
        }
        Ok(true)
    }
}

#[derive(Default)]
struct AnyMap(Vec<(Value, Value)>);

impl Decode for AnyMap {
    fn go_type() -> String {
        Value::AnyMap(Vec::new()).go_type().into()
    }

    fn decode_mapping(&mut self, d: &mut Decoder<'_>, node: NodeId) -> Result<bool, Error> {
        d.map_entries(node, self, |d, map: &mut Self, key: Value, child| {
            if matches!(key, Value::List(_) | Value::Map(_) | Value::AnyMap(_)) {
                return fail(format_args!("invalid map key: {key}"));
            }
            let mut value = Value::Null;
            d.unmarshal(child, &mut value)?;
            match map.0.iter_mut().find(|(k, _)| *k == key) {
                Some(entry) => entry.1 = value,
                None => map.0.push((key, value)),
            }
            Ok(())
        })
    }
}

/// Writes JSON data the way Go's `yaml.Marshal` writes the same data held in maps.
///
/// Keys keep the order of the JSON object. Go sorts them, comparing runs of digits as numbers, so
/// the order can differ for keys such as `a2` and `a10`.
pub fn to_string(value: &serde_json::Value) -> String {
    let mut out = String::new();
    write_block(&mut out, value, 0);
    out
}

/// `indent` is the column of the keys or dashes of a collection, or of the lines of a text block.
fn write_block(out: &mut String, value: &serde_json::Value, indent: usize) {
    use serde_json::Value as Json;
    let nested = |v: &Json| match v {
        Json::Array(l) => !l.is_empty(),
        Json::Object(m) => !m.is_empty(),
        _ => false,
    };
    let pad = " ".repeat(indent);
    match value {
        Json::Object(m) if !m.is_empty() => {
            // The next multiple of four, which is only two further inside a list item.
            let child = (indent + 4) / 4 * 4;
            for (key, value) in m {
                out.push_str(&pad);
                write_text(out, key, None);
                out.push(':');
                out.push(if nested(value) { '\n' } else { ' ' });
                write_block(out, value, child);
            }
        }
        Json::Array(l) if !l.is_empty() => {
            for value in l {
                out.push_str(&pad);
                out.push_str("- ");
                let mut item = String::new();
                write_block(&mut item, value, indent + 2);
                out.push_str(if nested(value) {
                    &item[indent + 2..]
                } else {
                    &item
                });
            }
        }
        Json::String(s) => {
            write_text(out, s, Some(if indent == 0 { 4 } else { indent }));
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        Json::Number(n) if n.is_f64() => {
            let f = n.as_f64().unwrap_or_default();
            out.push_str(&strconv::format_float(f));
            out.push('\n');
        }
        other => {
            out.push_str(&other.to_string());
            out.push('\n');
        }
    }
}

/// Writes a string in the style `yaml.v3` selects. `block_indent` is the indentation of a text block,
/// or `None` for a mapping key, which cannot be one.
fn write_text(out: &mut String, s: &str, block_indent: Option<usize>) {
    // Line and paragraph separators are written escaped, unlike in Go.
    let special = s
        .chars()
        .any(|c| c != '\t' && (!is_printable(c) || matches!(c, '\u{2028}' | '\u{2029}')));
    if s.contains('\n') {
        match block_indent {
            Some(indent) if !special && !s.contains(" \n") && !s.ends_with(' ') => {
                write_literal(out, s, indent);
            }
            _ => write_double_quoted(out, s),
        }
        return;
    }
    let is_string = matches!(resolve("", s), Ok((tag, _)) if tag == "!!str");
    if !is_string || is_base60_float(s) || is_old_bool(s) || special || s.contains('\t') {
        write_double_quoted(out, s);
    } else if s.starts_with(' ') || s.ends_with(' ') || has_block_indicator(s) {
        out.push('\'');
        out.push_str(&s.replace('\'', "''"));
        out.push('\'');
    } else {
        out.push_str(s);
    }
}

fn write_literal(out: &mut String, s: &str, indent: usize) {
    out.push('|');
    if s.starts_with([' ', '\n']) {
        // Go always writes its configured indentation here.
        out.push('4');
    }
    if !s.ends_with('\n') {
        out.push('-');
    } else if s == "\n" || s.ends_with("\n\n") {
        out.push('+');
    }
    out.push('\n');
    for line in s.split_inclusive('\n') {
        if line != "\n" {
            out.push_str(&" ".repeat(indent));
        }
        out.push_str(line);
    }
}

fn write_double_quoted(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        let escape = match c {
            '\0' => "\\0",
            '\x07' => "\\a",
            '\x08' => "\\b",
            '\t' => "\\t",
            '\n' => "\\n",
            '\x0b' => "\\v",
            '\x0c' => "\\f",
            '\r' => "\\r",
            '\x1b' => "\\e",
            '"' => "\\\"",
            '\\' => "\\\\",
            '\u{85}' => "\\N",
            '\u{2028}' => "\\L",
            '\u{2029}' => "\\P",
            c if is_printable(c) => {
                out.push(c);
                continue;
            }
            c => {
                let code = u32::from(c);
                out.push_str(&match code {
                    0..=0xFF => format!("\\x{code:02X}"),
                    0x100..=0xFFFF => format!("\\u{code:04X}"),
                    _ => format!("\\U{code:08X}"),
                });
                continue;
            }
        };
        out.push_str(escape);
    }
    out.push('"');
}

/// Characters outside the basic plane count as not printable in `yaml.v3`.
fn is_printable(c: char) -> bool {
    matches!(c, '\n' | ' '..='~' | '\u{A0}'..='\u{FFFD}') && c != '\u{FEFF}'
}

/// Whether a single-line string would be read as something else than plain text.
fn has_block_indicator(s: &str) -> bool {
    s.starts_with("---")
        || s.starts_with("...")
        || s.starts_with(|c: char| "#,[]{}&*!|>'\"%@`".contains(c))
        || matches!(s, "?" | "-")
        || s.starts_with("? ")
        || s.starts_with("- ")
        || s.contains(": ")
        || s.ends_with(':')
        || s.contains(" #")
}

/// Booleans of YAML 1.1, which Go still quotes.
fn is_old_bool(s: &str) -> bool {
    matches!(
        s,
        "y" | "Y"
            | "yes"
            | "Yes"
            | "YES"
            | "on"
            | "On"
            | "ON"
            | "n"
            | "N"
            | "no"
            | "No"
            | "NO"
            | "off"
            | "Off"
            | "OFF"
    )
}

/// `^[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+(?:\.[0-9_]*)?$`, numbers of YAML 1.1 such as `1:30`.
fn is_base60_float(s: &str) -> bool {
    let digits = |s: &str| s.bytes().all(|c| c.is_ascii_digit() || c == b'_');
    let s = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    let Some((first, rest)) = whole.split_once(':') else {
        return false;
    };
    first.starts_with(|c: char| c.is_ascii_digit())
        && digits(first)
        && digits(fraction)
        && rest
            .split(':')
            .all(|part| matches!(part.as_bytes(), [b'0'..=b'9'] | [b'0'..=b'5', b'0'..=b'9']))
}

/// Renders a decoded value as JSON with the names and duration format of Go's YAML output.
pub trait ToJson {
    fn to_json(&self) -> serde_json::Value;
}

macro_rules! to_json {
    ($($type:ty),*) => {
        $(impl ToJson for $type {
            fn to_json(&self) -> serde_json::Value {
                self.clone().into()
            }
        })*
    };
}

to_json!(bool, String, i32, i64, u32, u64, f64);

impl ToJson for Duration {
    fn to_json(&self) -> serde_json::Value {
        self.to_string().into()
    }
}

impl ToJson for Value {
    fn to_json(&self) -> serde_json::Value {
        Value::to_json(self)
    }
}

impl<T: ToJson> ToJson for Option<T> {
    fn to_json(&self) -> serde_json::Value {
        self.as_ref().map_or(serde_json::Value::Null, T::to_json)
    }
}

impl<T: ToJson> ToJson for Vec<T> {
    fn to_json(&self) -> serde_json::Value {
        self.iter().map(T::to_json).collect()
    }
}

impl<K: fmt::Display, V: ToJson> ToJson for BTreeMap<K, V> {
    fn to_json(&self) -> serde_json::Value {
        self.iter()
            .map(|(k, v)| (k.to_string(), v.to_json()))
            .collect()
    }
}

/// Defines structs that decode like Go structs with `yaml` tags.
///
/// ```
/// temporal_common::yaml_struct! {
///     /// Listener settings.
///     #[derive(Eq)]
///     pub struct Listener {
///         pub port: i64 = "port",
///         pub bind_on_ip: String = "bindOnIP",
///     }
/// }
///
/// let listener: Listener = temporal_common::go::yaml::from_str("port: 7233").unwrap();
/// assert_eq!(listener.port, 7233);
/// ```
#[macro_export]
macro_rules! yaml_struct {
    ($(
        $(#[$meta:meta])*
        pub struct $name:ident {
            $($(#[$field_meta:meta])* pub $field:ident: $type:ty = $yaml:literal,)*
        }
    )*) => {
        $(
            $(#[$meta])*
            #[derive(Clone, Debug, Default, PartialEq)]
            pub struct $name {
                $($(#[$field_meta])* pub $field: $type,)*
            }

            impl $crate::go::yaml::Decode for $name {
                fn go_type() -> String {
                    stringify!($name).into()
                }

                fn decode_mapping(
                    &mut self,
                    d: &mut $crate::go::yaml::Decoder<'_>,
                    node: $crate::go::yaml::NodeId,
                ) -> Result<bool, $crate::go::yaml::Error> {
                    d.struct_fields(node, self, |d, out, name, value| {
                        match name {
                            $($yaml => {
                                d.unmarshal(value, &mut out.$field)?;
                            })*
                            _ => {}
                        }
                        Ok(())
                    })
                }
            }

            impl $crate::go::yaml::ToJson for $name {
                fn to_json(&self) -> $crate::go::yaml::JsonValue {
                    [$(($yaml.to_owned(), $crate::go::yaml::ToJson::to_json(&self.$field)),)*]
                        .into_iter()
                        .collect()
                }
            }
        )*
    };
}

pub use serde_json::Value as JsonValue;

#[cfg(test)]
mod tests {
    use super::*;

    yaml_struct! {
        pub struct Inner {
            pub name: String = "name",
            pub on: bool = "on",
            pub wait: Duration = "wait",
        }
        pub struct Outer {
            pub inner: Inner = "inner",
            pub pointer: Option<Inner> = "pointer",
            pub list: Vec<String> = "list",
            pub map: BTreeMap<String, Inner> = "map",
            pub number: i32 = "number",
            pub any: Value = "any",
        }
    }

    #[test]
    fn merges_files_like_go() {
        let mut out = Outer::default();
        unmarshal(
            "inner: {name: a, on: yes, wait: 1m}\npointer: {name: p}\nlist: [x, y]\nmap: {k: {name: m, on: true}, l: {}}",
            &mut out,
        )
        .unwrap();
        unmarshal(
            "inner: {name: b}\npointer: {on: on}\nlist: [z]\nmap: {k: {on: true}}\nnumber:\n",
            &mut out,
        )
        .unwrap();
        assert_eq!(
            out.inner,
            Inner {
                name: "b".into(),
                on: true,
                wait: Duration::MINUTE
            }
        );
        assert_eq!(out.pointer.as_ref().unwrap().name, "p");
        assert!(out.pointer.as_ref().unwrap().on);
        assert_eq!(out.list, ["z"]);
        // Map values are replaced rather than merged.
        assert_eq!(out.map["k"].name, "");
        assert_eq!(out.map.len(), 2);
        unmarshal("pointer: ~\nlist: ~\ninner: ~", &mut out).unwrap();
        assert_eq!((out.pointer, out.list.len()), (None, 0));
        assert_eq!(out.inner.name, "b");
    }

    #[test]
    fn scalars_follow_go_rules() {
        let out: Outer =
            from_str("inner: {name: 0x10}\nlist: [1, true, ~, 'n']\nnumber: 1e2").unwrap();
        assert_eq!(out.inner.name, "0x10");
        assert_eq!(out.list, ["1", "true", "n"]);
        assert_eq!(out.number, 100);
        for bad in [
            "inner: {on: 1}",
            "inner: {wait: 0}",
            "number: '1'",
            "number: 3000000000",
            "list: a",
            "inner: []",
        ] {
            assert!(from_str::<Outer>(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn untyped_values() {
        let value = |s: &str| from_str::<Value>(s).unwrap();
        assert_eq!(value("0b101"), Value::Int(5));
        assert_eq!(value("0o17"), Value::Int(15));
        assert_eq!(value("18446744073709551615"), Value::Uint(u64::MAX));
        assert_eq!(value("1_000"), Value::Int(1000));
        assert_eq!(value("yes"), Value::from("yes"));
        assert_eq!(value("!!str 12"), Value::from("12"));
        assert_eq!(value("!!float 12"), Value::Float(12.0));
        assert!(matches!(
            value("2001-12-14t21:59:43.10-05:00"),
            Value::Time(_)
        ));
        assert!(matches!(value("2001-1-2"), Value::Time(_)));
        assert!(matches!(value("{1: a, b: c}"), Value::AnyMap(m) if m.len() == 2));
        assert!(from_str::<Value>("!!int abc").is_err());
        assert!(from_str::<Value>("{a: 1, a: 2}").is_err());
    }

    #[test]
    fn merge_keys() {
        let out: Outer =
            from_str("map:\n  a: &a {name: x, on: true}\n  b:\n    <<: *a\n    name: y\n").unwrap();
        assert_eq!(
            out.map["b"],
            Inner {
                name: "y".into(),
                on: true,
                wait: Duration::ZERO
            }
        );
    }

    #[test]
    fn writes_yaml_that_reads_back() {
        let json = serde_json::json!({
            "a": {"b": [1, "2", "yes", "x: y", "", "10s"], "empty": {}, "none": null},
            "list": [{"k": "v", "l": [true, 1.5]}, [1, [2]], []],
            "1": "line\nbreak \"q\" #",
        });
        let text = to_string(&json);
        assert!(text.contains("\na:\n    b:\n        - 1\n"), "{text}");
        assert_eq!(from_str::<Value>(&text).unwrap().to_json(), json, "{text}");
    }

    #[test]
    fn writes_strings_in_the_style_of_go() {
        for (text, want) in [
            ("localhost:7233", "localhost:7233"),
            ("file:///tmp/a", "file:///tmp/a"),
            ("./config/a.yaml", "./config/a.yaml"),
            ("a b", "a b"),
            ("-a", "-a"),
            ("a#b", "a#b"),
            ("<<", "<<"),
            ("******", "'******'"),
            ("- a", "'- a'"),
            ("a: b", "'a: b'"),
            ("a:", "'a:'"),
            ("a #b", "'a #b'"),
            (" a", "' a'"),
            ("'a", "'''a'"),
            ("--- a", "'--- a'"),
            ("", r#""""#),
            ("yes", r#""yes""#),
            ("yEs", "yEs"),
            ("true", r#""true""#),
            ("10", r#""10""#),
            ("1:30", r#""1:30""#),
            ("1:60", "1:60"),
            ("2020-01-01", r#""2020-01-01""#),
            ("a\tb", r#""a\tb""#),
            ("\u{1}\u{1F600}", r#""\x01\U0001F600""#),
            ("\u{e9}", "\u{e9}"),
        ] {
            let written = to_string(&text.into());
            assert_eq!(written, format!("{want}\n"));
            assert_eq!(from_str::<Value>(&written).unwrap().to_json(), text);
        }
    }

    #[test]
    fn writes_text_blocks_and_indentation_like_go() {
        let json = serde_json::json!({
            "a": "x\n\ny",
            "b": [{"c": {"d": "x\n"}, "e": [[1]]}, "x\ny\n\n"],
            "f": "x \ny",
        });
        let text = to_string(&json);
        assert_eq!(
            text,
            "a: |-\n    x\n\n    y\nb:\n    - c:\n        d: |\n            x\n      e:\n        - - 1\n    - |+\n      x\n      y\n\nf: \"x \\ny\"\n"
        );
        assert_eq!(from_str::<Value>(&text).unwrap().to_json(), json);
    }

    #[test]
    fn writes_floats_like_go() {
        for (f, want) in [
            (0.0, "0"),
            (0.5, "0.5"),
            (100000.0, "100000"),
            (1e6, "1e+06"),
        ] {
            assert_eq!(to_string(&f.into()), format!("{want}\n"));
        }
    }

    #[test]
    fn only_first_document_is_read() {
        assert_eq!(from_str::<Value>("1\n---\n2").unwrap(), Value::Int(1));
        assert_eq!(from_str::<Value>("").unwrap(), Value::Null);
    }
}
