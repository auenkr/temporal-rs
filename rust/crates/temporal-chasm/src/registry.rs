//! Persisted type indices of the CHASM registry. Component and task IDs have separate namespaces.

use std::collections::{BTreeMap, HashMap};

use crate::type_id::{fully_qualified_name, generate_type_id};

#[derive(Default)]
pub struct Registry {
    components: Types,
    tasks: Types,
}

#[derive(Default)]
pub struct Types {
    names: BTreeMap<u32, String>,
    ids: HashMap<String, u32>,
}

fn validate(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("name must not be empty".into());
    }
    if name.starts_with(|c: char| c.is_ascii_digit())
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(format!("invalid CHASM identifier {name:?}"));
    }
    Ok(())
}

impl Registry {
    pub fn components(&self) -> &Types {
        &self.components
    }

    pub fn tasks(&self) -> &Types {
        &self.tasks
    }

    pub fn register_component(
        &mut self,
        library: &str,
        name: &str,
        fields: &[&str],
    ) -> Result<u32, String> {
        if let Some(field) = fields.iter().find(|f| f.starts_with("__chasm")) {
            return Err(format!("reserved CHASM field name {field}"));
        }
        self.components.insert(library, name, true)
    }

    pub fn register_task(&mut self, library: &str, name: &str) -> Result<u32, String> {
        self.tasks.insert(library, name, false)
    }
}

impl Types {
    fn insert(&mut self, library: &str, name: &str, component: bool) -> Result<u32, String> {
        validate(library)?;
        validate(name)?;
        let fqn = fully_qualified_name(library, name);
        let id = generate_type_id(&fqn);
        if component && id == 0 {
            return Err(format!("reserved archetype ID for {fqn}"));
        }
        if let Some(existing) = self.names.get(&id) {
            if existing == &fqn {
                return Err(format!("{fqn} is already registered"));
            }
            return Err(format!("ID {id} collision between {fqn} and {existing}"));
        }
        self.names.insert(id, fqn.clone());
        self.ids.insert(fqn, id);
        Ok(id)
    }

    pub fn name(&self, id: u32) -> Option<&str> {
        self.names.get(&id).map(String::as_str)
    }

    pub fn id(&self, name: &str) -> Option<u32> {
        self.ids.get(name).copied()
    }

    pub fn iter(&self) -> impl Iterator<Item = (u32, &str)> {
        self.names.iter().map(|(&id, name)| (id, name.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_registrations_without_modifying_indices() {
        let mut r = Registry::default();
        for name in ["", "1a", "a.b", "é", "a\n"] {
            assert!(r.register_task(name, "_").is_err());
            assert!(r.register_component("_", name, &[]).is_err());
        }
        assert!(r.register_component("L", "A", &["__chasmX"]).is_err());
        let id = r.register_component("L", "A", &[]).unwrap();
        assert!(r.register_component("L", "A", &[]).is_err());
        assert_eq!(r.register_task("L", "A").unwrap(), id);
        assert_eq!(r.components().name(id), Some("L.A"));
        assert_eq!(r.tasks().id("L.A"), Some(id));
    }

    #[test]
    #[ignore = "needs the Go registry fixture from evals/chasm"]
    fn go_registry() {
        let path = std::env::var("CHASM_IDS").unwrap() + ".types";
        let data = std::fs::read_to_string(path).unwrap();
        let mut r = Registry::default();
        for line in data.lines() {
            let mut parts = line.split_whitespace();
            let kind = parts.next().unwrap();
            let id: u32 = parts.next().unwrap().parse().unwrap();
            let (lib, name) = parts.next().unwrap().split_once('.').unwrap();
            let actual = match kind {
                "component" => r.register_component(lib, name, &[]),
                "task" => r.register_task(lib, name),
                _ => panic!("unexpected type {kind}"),
            };
            assert_eq!(actual.unwrap(), id);
        }
        let mut output = String::new();
        for (kind, types) in [("component", r.components()), ("task", r.tasks())] {
            use std::fmt::Write;
            for (id, name) in types.iter() {
                writeln!(output, "{kind} {id} {name}").unwrap();
            }
        }
        assert!(!output.is_empty());
        assert_eq!(output, data);
    }
}
