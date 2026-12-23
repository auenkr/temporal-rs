//! Generates what Go gets from getters and `genroutingkeyextractor`: access to the fields that
//! interceptors look for in requests, and the list of methods that the frontend serves.

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::{env, fs};

use heck::{ToSnakeCase, ToUpperCamelCase};
use prost_reflect::{
    DescriptorPool, ExtensionDescriptor, Kind, MessageDescriptor, MethodDescriptor,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const SERVICES: [&str; 3] = [
    "temporal.api.workflowservice.v1.WorkflowService",
    "temporal.api.operatorservice.v1.OperatorService",
    "temporal.server.api.adminservice.v1.AdminService",
];

fn main() -> Result<()> {
    println!("cargo::rerun-if-changed=build.rs");
    let pool = DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET)?;
    let annotation = pool
        .get_extension_by_name("temporal.api.protometa.v1.request_header")
        .ok_or("no request_header extension")?;

    let mut requests = String::new();
    let mut methods = String::from("&[\n");
    let mut seen = BTreeSet::new();
    for name in SERVICES {
        let service = pool
            .get_service_by_name(name)
            .ok_or_else(|| format!("no service {name}"))?;
        for method in service.methods() {
            let _ = writeln!(methods, "    \"/{name}/{}\",", method.name());
            let input = method.input();
            if !seen.insert(input.full_name().to_owned()) {
                return Err(format!("{} is used by two methods", input.full_name()).into());
            }
            request(&mut requests, &method, &input, &annotation)?;
        }
    }
    methods.push(']');

    let out = PathBuf::from(env::var("OUT_DIR")?);
    fs::write(out.join("requests.rs"), requests)?;
    fs::write(out.join("methods.rs"), methods)?;
    Ok(())
}

fn request(
    out: &mut String,
    method: &MethodDescriptor,
    input: &MessageDescriptor,
    annotation: &ExtensionDescriptor,
) -> Result<()> {
    let module = input
        .package_name()
        .split('.')
        .map(ToSnakeCase::to_snake_case)
        .collect::<Vec<_>>()
        .join("::");
    let _ = writeln!(
        out,
        "impl ApiRequest for ::temporal_proto::{module}::{} {{",
        input.name().to_upper_camel_case()
    );
    let has = |name: &str, kind: Kind| {
        input
            .get_field_by_name(name)
            .is_some_and(|f| f.kind() == kind && !f.is_list() && !f.supports_presence())
    };
    for name in ["namespace", "namespace_id", "workflow_id"] {
        if has(name, Kind::String) {
            let _ = writeln!(
                out,
                "    fn {name}(&self) -> Option<&str> {{ Some(&self.{name}) }}"
            );
        }
    }
    if has("namespace", Kind::String) {
        out.push_str(
            "    fn namespace_mut(&mut self) -> Option<&mut String> { Some(&mut self.namespace) }\n",
        );
    }
    if has("task_token", Kind::Bytes) {
        out.push_str("    fn task_token(&self) -> Option<&[u8]> { Some(&self.task_token) }\n");
    }
    if let Some(path) = resource_id_path(method, annotation)? {
        let value =
            accessor(input, &path).map_err(|err| format!("{}: {err}", method.full_name()))?;
        let id = if path == "resource_id" {
            // The value is `prefix:<id>`.
            format!("{value}.split_once(':').map_or(\"\", |(_, id)| id)")
        } else {
            value
        };
        let strategy = if path.rsplit('.').next() == Some("poller_group_id") {
            "PollerGroup"
        } else {
            "Default"
        };
        let _ = writeln!(
            out,
            "    fn annotated_routing_key(&self) -> RoutingKey {{\n        \
             RoutingKey {{ id: {id}.to_owned(), strategy: RoutingStrategy::{strategy} }}\n    }}"
        );
    }
    out.push_str("}\n");
    Ok(())
}

/// The field path in the `temporal-resource-id` annotation of a method.
fn resource_id_path(
    method: &MethodDescriptor,
    annotation: &ExtensionDescriptor,
) -> Result<Option<String>> {
    let options = method.options();
    let headers = options.get_extension(annotation);
    for header in headers.as_list().unwrap_or_default() {
        let header = header.as_message().ok_or("annotation is not a message")?;
        let text = |name: &str| {
            header
                .get_field_by_name(name)
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_default()
        };
        if text("header") != "temporal-resource-id" {
            continue;
        }
        let value = text("value");
        let paths: Vec<&str> = value
            .split('{')
            .skip(1)
            .filter_map(|rest| rest.split_once('}').map(|(path, _)| path))
            .collect();
        return match paths.as_slice() {
            [path] => Ok(Some((*path).to_owned())),
            _ => Err(format!("{}: unexpected annotation {value:?}", method.full_name()).into()),
        };
    }
    Ok(None)
}

/// An expression of type `&str` for a field path; empty if a message on the way is not set.
fn accessor(input: &MessageDescriptor, path: &str) -> Result<String> {
    let mut message = input.clone();
    let mut parts = path.split('.').peekable();
    let mut value = String::from("Some(self)");
    while let Some(part) = parts.next() {
        let field = message
            .get_field_by_name(part)
            .ok_or_else(|| format!("no field {part} in {}", message.full_name()))?;
        if field.containing_oneof().is_some() || field.is_list() {
            return Err(format!("field {part} of {path} is not a plain field").into());
        }
        match (field.kind(), parts.peek()) {
            (Kind::Message(next), Some(_)) => {
                let _ = write!(value, ".and_then(|m| m.{part}.as_ref())");
                message = next;
            }
            (Kind::String, None) => {
                let _ = write!(value, ".map_or(\"\", |m| m.{part}.as_str())");
            }
            _ => return Err(format!("field {part} of {path} has an unexpected type").into()),
        }
    }
    Ok(value)
}
