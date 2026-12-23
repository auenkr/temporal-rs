//! Built-in and sprig functions.

use std::cmp::Ordering;

use base64::Engine;

use super::truth;
use crate::go::{Value, strconv};

/// Functions of `text/template` itself.
pub const BUILTINS: &[&str] = &[
    "and",
    "eq",
    "ge",
    "gt",
    "index",
    "le",
    "len",
    "lt",
    "ne",
    "not",
    "or",
    "print",
    "printf",
    "println",
];

/// Functions of sprig.
pub const SPRIG: &[&str] = &[
    "all",
    "any",
    "atoi",
    "b64dec",
    "b64enc",
    "cat",
    "coalesce",
    "contains",
    "default",
    "empty",
    "env",
    "fail",
    "first",
    "hasPrefix",
    "hasSuffix",
    "indent",
    "join",
    "last",
    "list",
    "lower",
    "nindent",
    "quote",
    "repeat",
    "replace",
    "split",
    "splitList",
    "squote",
    "ternary",
    "toString",
    "toStrings",
    "trim",
    "trimAll",
    "trimPrefix",
    "trimSuffix",
    "trimall",
    "trunc",
    "tuple",
    "upper",
];

type Result<T> = std::result::Result<T, String>;

pub fn call(name: &str, args: Vec<Value>, env: &dyn Fn(&str) -> String) -> Result<Value> {
    let args = Args(args);
    Ok(match name {
        "eq" | "ne" | "lt" | "le" | "gt" | "ge" => compare(name, &args)?.into(),
        "not" => (!truth(args.exactly::<1>()?[0])).into(),
        "len" => match args.exactly::<1>()?[0] {
            Value::String(s) => Value::Int(s.len() as i64),
            Value::List(l) => Value::Int(l.len() as i64),
            Value::Map(m) => Value::Int(m.len() as i64),
            other => return Err(format!("len of type {}", other.go_type())),
        },
        "index" => index(&args)?,
        "print" => sprint(&args.0).into(),
        "println" => {
            let words: Vec<_> = args.0.iter().map(Value::to_string).collect();
            format!("{}\n", words.join(" ")).into()
        }
        "printf" => sprintf(&args)?.into(),

        "env" => env(args.strings::<1>()?[0]).into(),
        "fail" => return Err(args.strings::<1>()?[0].to_owned()),
        "default" => match args.0.as_slice() {
            [] => return Err("wrong number of args: want at least 1 got 0".into()),
            [_, given, ..] if truth(given) => given.clone(),
            [default, ..] => default.clone(),
        },
        "coalesce" => args
            .0
            .iter()
            .find(|v| truth(v))
            .cloned()
            .unwrap_or_default(),
        "all" => args.0.iter().all(truth).into(),
        "any" => args.0.iter().any(truth).into(),
        "empty" => (!truth(args.exactly::<1>()?[0])).into(),
        "ternary" => {
            let [yes, no, condition] = args.exactly()?;
            match condition {
                Value::Bool(true) => yes.clone(),
                Value::Bool(false) => no.clone(),
                other => return Err(wrong_type(other, "bool")),
            }
        }

        "lower" => args.strings::<1>()?[0].to_lowercase().into(),
        "upper" => args.strings::<1>()?[0].to_uppercase().into(),
        "trim" => args.strings::<1>()?[0].trim().into(),
        "trimAll" | "trimall" => {
            let [cutset, s] = args.strings()?;
            s.trim_matches(|c| cutset.contains(c)).into()
        }
        "trimPrefix" => {
            let [prefix, s] = args.strings()?;
            s.strip_prefix(prefix).unwrap_or(s).into()
        }
        "trimSuffix" => {
            let [suffix, s] = args.strings()?;
            s.strip_suffix(suffix).unwrap_or(s).into()
        }
        "contains" => {
            let [needle, s] = args.strings()?;
            s.contains(needle).into()
        }
        "hasPrefix" => {
            let [prefix, s] = args.strings()?;
            s.starts_with(prefix).into()
        }
        "hasSuffix" => {
            let [suffix, s] = args.strings()?;
            s.ends_with(suffix).into()
        }
        "replace" => {
            let [old, new, s] = args.strings()?;
            s.replace(old, new).into()
        }
        "repeat" => {
            let (count, s) = args.int_and_string()?;
            let count = usize::try_from(count).map_err(|_| "negative Repeat count")?;
            s.repeat(count).into()
        }
        "trunc" => {
            let (count, s) = args.int_and_string()?;
            let len = s.len() as i64;
            let cut = if count < 0 && len + count > 0 {
                s.get((len + count) as usize..)
            } else if count >= 0 && len > count {
                s.get(..count as usize)
            } else {
                Some(s)
            };
            cut.ok_or("trunc splits a character")?.into()
        }
        "indent" | "nindent" => {
            let (count, s) = args.int_and_string()?;
            let pad = " ".repeat(usize::try_from(count).map_err(|_| "negative Repeat count")?);
            let newline = if name == "nindent" { "\n" } else { "" };
            format!("{newline}{pad}{}", s.replace('\n', &format!("\n{pad}"))).into()
        }
        "quote" => {
            let quoted: Vec<_> = args
                .present()
                .map(|v| strconv::quote(&v.to_string()))
                .collect();
            quoted.join(" ").into()
        }
        "squote" => {
            let quoted: Vec<_> = args.present().map(|v| format!("'{v}'")).collect();
            quoted.join(" ").into()
        }
        "cat" => {
            let words: Vec<_> = args.present().map(Value::to_string).collect();
            words.join(" ").into()
        }
        "toString" => match args.exactly::<1>()?[0] {
            Value::Null => "<nil>".into(),
            value => value.to_string().into(),
        },
        "atoi" => Value::Int(strconv::parse_int(args.strings::<1>()?[0], 10).unwrap_or(0)),
        "b64enc" => {
            let encoder = base64::engine::general_purpose::STANDARD;
            encoder.encode(args.strings::<1>()?[0]).into()
        }
        // Go returns the error text as the value; a broken secret should stop the server instead.
        "b64dec" => {
            let text = args.strings::<1>()?[0].replace(['\r', '\n'], "");
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(|e| format!("illegal base64 data: {e}"))?;
            String::from_utf8(bytes)
                .map_err(|_| "decoded data is not UTF-8")?
                .into()
        }

        "list" | "tuple" => Value::List(args.0),
        "split" => {
            let [separator, s] = args.strings()?;
            let parts = split(s, separator).into_iter().enumerate();
            Value::Map(parts.map(|(i, part)| (format!("_{i}"), part)).collect())
        }
        "splitList" => {
            let [separator, s] = args.strings()?;
            Value::List(split(s, separator))
        }
        "toStrings" => Value::List(
            strings(args.exactly::<1>()?[0])
                .into_iter()
                .map(Value::from)
                .collect(),
        ),
        "join" => {
            let [separator, list] = args.exactly()?;
            strings(list).join(string(separator)?).into()
        }
        "first" | "last" => match args.exactly::<1>()?[0] {
            Value::List(l) => if name == "first" { l.first() } else { l.last() }
                .cloned()
                .unwrap_or_default(),
            other => return Err(format!("cannot find {name} on type {}", other.go_type())),
        },
        _ => return Err("function is not supported by the Rust server".into()),
    })
}

struct Args(Vec<Value>);

impl Args {
    fn exactly<const N: usize>(&self) -> Result<[&Value; N]> {
        let args: Vec<_> = self.0.iter().collect();
        let got = args.len();
        args.try_into()
            .map_err(|_| format!("wrong number of args: want {N} got {got}"))
    }

    fn strings<const N: usize>(&self) -> Result<[&str; N]> {
        let mut out = [""; N];
        for (slot, value) in out.iter_mut().zip(self.exactly::<N>()?) {
            *slot = string(value)?;
        }
        Ok(out)
    }

    fn int_and_string(&self) -> Result<(i64, &str)> {
        match self.exactly()? {
            [Value::Int(i), s] => Ok((*i, string(s)?)),
            [other, _] => Err(wrong_type(other, "int")),
        }
    }

    fn present(&self) -> impl Iterator<Item = &Value> {
        self.0.iter().filter(|v| **v != Value::Null)
    }
}

fn string(value: &Value) -> Result<&str> {
    value.as_str().ok_or_else(|| wrong_type(value, "string"))
}

fn wrong_type(value: &Value, want: &str) -> String {
    format!(
        "wrong type for value; expected {want}; got {}",
        value.go_type()
    )
}

/// `strings.Split`, which splits into characters when the separator is empty.
fn split(s: &str, separator: &str) -> Vec<Value> {
    if separator.is_empty() {
        s.chars().map(|c| c.to_string().into()).collect()
    } else {
        s.split(separator).map(Value::from).collect()
    }
}

fn strings(value: &Value) -> Vec<String> {
    match value {
        Value::Null => Vec::new(),
        Value::List(l) => l
            .iter()
            .filter(|v| **v != Value::Null)
            .map(Value::to_string)
            .collect(),
        other => vec![other.to_string()],
    }
}

fn index(args: &Args) -> Result<Value> {
    let (base, keys) = args
        .0
        .split_first()
        .ok_or("wrong number of args: want at least 1 got 0")?;
    let mut value = base.clone();
    for key in keys {
        value = match (value, key) {
            (Value::List(l), Value::Int(i)) => usize::try_from(*i)
                .ok()
                .and_then(|i| l.get(i).cloned())
                .ok_or_else(|| format!("index out of range: {i}"))?,
            (Value::Map(mut m), Value::String(k)) => m.remove(k).unwrap_or_else(|| "".into()),
            (other, _) => return Err(format!("can't index item of type {}", other.go_type())),
        };
    }
    Ok(value)
}

fn compare(name: &str, args: &Args) -> Result<bool> {
    if name == "eq" {
        let (first, rest) = args
            .0
            .split_first()
            .ok_or("missing argument for comparison")?;
        if rest.is_empty() {
            return Err("missing argument for comparison".into());
        }
        for other in rest {
            if equal(first, other)? {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    let [a, b] = args.exactly()?;
    if name == "ne" {
        return Ok(!equal(a, b)?);
    }
    let ordering = match (a, b) {
        (Value::Int(a), Value::Int(b)) => a.cmp(b),
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Float(a), Value::Float(b)) => match a.partial_cmp(b) {
            Some(ordering) => ordering,
            None => return Ok(false),
        },
        _ => return Err("incompatible types for comparison".into()),
    };
    Ok(match name {
        "lt" => ordering == Ordering::Less,
        "le" => ordering != Ordering::Greater,
        "gt" => ordering == Ordering::Greater,
        _ => ordering != Ordering::Less,
    })
}

fn equal(a: &Value, b: &Value) -> Result<bool> {
    match (a, b) {
        (Value::Null, _) | (_, Value::Null) => Ok(a == b),
        (Value::Bool(_), Value::Bool(_))
        | (Value::Int(_), Value::Int(_))
        | (Value::Float(_), Value::Float(_))
        | (Value::String(_), Value::String(_)) => Ok(a == b),
        _ => Err("incompatible types for comparison".into()),
    }
}

/// `fmt.Sprint`: operands are separated by a space only when neither is a string.
fn sprint(args: &[Value]) -> String {
    let mut out = String::new();
    for (i, arg) in args.iter().enumerate() {
        if i > 0 && arg.as_str().is_none() && args[i - 1].as_str().is_none() {
            out.push(' ');
        }
        out.push_str(&arg.to_string());
    }
    out
}

/// `fmt.Sprintf` for verbs without flags, width or precision.
fn sprintf(args: &Args) -> Result<String> {
    let (format, args) = args
        .0
        .split_first()
        .ok_or("wrong number of args: want at least 1")?;
    let mut args = args.iter();
    let mut out = String::new();
    let mut chars = string(format)?.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let verb = chars.next().ok_or("incomplete format")?;
        if verb == '%' {
            out.push('%');
            continue;
        }
        let arg = args.next().ok_or("missing argument for format")?;
        match (verb, arg) {
            ('v', _) | ('s', Value::String(_)) | ('d', Value::Int(_)) => {
                out.push_str(&arg.to_string());
            }
            ('q', Value::String(s)) => out.push_str(&strconv::quote(s)),
            _ => {
                return Err(format!(
                    "format %{verb} with {} is not supported by the Rust server",
                    arg.go_type()
                ));
            }
        }
    }
    if args.next().is_some() {
        return Err("extra arguments for format".into());
    }
    Ok(out)
}
