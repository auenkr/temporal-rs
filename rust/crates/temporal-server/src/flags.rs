//! Flag parsing with the semantics of Go's `flag` package plus the environment variable and alias
//! handling of `urfave/cli/v2` v2.27.7, which the Go server uses.
//!
//! Generic Rust argument parsers differ in ways that break existing deployments: Go accepts
//! `-config-file x` and `--c x`, stops at the first positional argument, and lets environment
//! variables count as "set".

use std::collections::BTreeMap;

pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    String,
    Bool,
    StringSlice,
}

#[derive(Debug)]
pub struct Flag {
    /// Canonical name first, then aliases.
    pub names: &'static [&'static str],
    pub kind: Kind,
    pub default: &'static [&'static str],
    pub env: &'static [&'static str],
    pub usage: &'static str,
    pub hidden: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Value {
    values: Vec<String>,
    set: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Parsed {
    values: BTreeMap<&'static str, Value>,
    /// Everything from the first positional argument onwards.
    pub args: Vec<String>,
}

impl Parsed {
    /// True if the flag was given on the command line or through the environment.
    pub fn is_set(&self, name: &str) -> bool {
        self.values.get(name).is_some_and(|v| v.set)
    }

    pub fn string(&self, name: &str) -> &str {
        self.values
            .get(name)
            .and_then(|v| v.values.first())
            .map_or("", String::as_str)
    }

    pub fn bool(&self, name: &str) -> bool {
        self.string(name) == "true"
    }

    pub fn strings(&self, name: &str) -> &[String] {
        self.values.get(name).map_or(&[], |v| v.values.as_slice())
    }
}

/// Go's `strconv.ParseBool`.
fn parse_bool(value: &str) -> Result<bool, String> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(format!(
            "strconv.ParseBool: parsing {value:?}: invalid syntax"
        )),
    }
}

fn split_slice(value: &str) -> impl Iterator<Item = String> + '_ {
    value.split(',').map(|part| part.trim().to_owned())
}

fn initial_value(flag: &Flag, env: Env<'_>) -> Result<Value, String> {
    let from_env = flag
        .env
        .iter()
        .find_map(|name| env(name).map(|value| (*name, value)));
    let Some((source, raw)) = from_env else {
        return Ok(Value {
            values: flag.default.iter().map(|s| (*s).to_owned()).collect(),
            set: false,
        });
    };
    let values = match flag.kind {
        Kind::String => vec![raw],
        Kind::StringSlice => split_slice(&raw).collect(),
        // A variable that is defined but empty means false.
        Kind::Bool if raw.is_empty() => vec!["false".to_owned()],
        Kind::Bool => {
            let parsed = parse_bool(&raw).map_err(|err| {
                format!(
                    "could not parse {raw:?} as bool value from environment variable {source:?} for flag {}: {err}",
                    flag.names[0]
                )
            })?;
            vec![parsed.to_string()]
        }
    };
    Ok(Value { values, set: true })
}

pub fn parse(flags: &'static [Flag], args: &[String], env: Env<'_>) -> Result<Parsed, String> {
    let mut values = BTreeMap::new();
    for flag in flags {
        values.insert(flag.names[0], initial_value(flag, env)?);
    }

    // Which spelling was used on the command line for each flag.
    let mut spelled: BTreeMap<&'static str, &'static str> = BTreeMap::new();
    let mut rest = args;
    while let Some((arg, tail)) = rest.split_first() {
        if arg.len() < 2 || !arg.starts_with('-') {
            break;
        }
        rest = tail;
        if arg == "--" {
            break;
        }
        let body = arg.strip_prefix("--").unwrap_or(&arg[1..]);
        if body.is_empty() || body.starts_with('-') || body.starts_with('=') {
            return Err(format!("bad flag syntax: {arg}"));
        }
        let (name, inline) = match body.split_once('=') {
            Some((name, value)) => (name, Some(value.to_owned())),
            None => (body, None),
        };
        let Some((flag, spelling)) = flags.iter().find_map(|flag| {
            let spelling = flag.names.iter().find(|candidate| **candidate == name)?;
            Some((flag, *spelling))
        }) else {
            return Err(format!("flag provided but not defined: -{name}"));
        };

        let raw = match (flag.kind, inline) {
            (_, Some(value)) => value,
            (Kind::Bool, None) => "true".to_owned(),
            (_, None) => {
                let Some((value, tail)) = rest.split_first() else {
                    return Err(format!("flag needs an argument: -{name}"));
                };
                rest = tail;
                value.clone()
            }
        };

        let canonical = flag.names[0];
        let first_use = match spelled.insert(canonical, spelling) {
            Some(previous) if previous != spelling => {
                return Err(format!(
                    "Cannot use two forms of the same flag: {spelling} {previous}"
                ));
            }
            previous => previous.is_none(),
        };
        let slot = values.get_mut(canonical).expect("every flag has a value");
        slot.set = true;
        match flag.kind {
            Kind::String => slot.values = vec![raw],
            Kind::Bool => {
                let parsed = parse_bool(&raw).map_err(|_| {
                    format!("invalid boolean value {raw:?} for -{name}: parse error")
                })?;
                slot.values = vec![parsed.to_string()];
            }
            Kind::StringSlice => {
                // The first command line use replaces the default or environment value.
                if first_use {
                    slot.values.clear();
                }
                slot.values.extend(split_slice(&raw));
            }
        }
    }

    Ok(Parsed {
        values,
        args: rest.to_vec(),
    })
}
