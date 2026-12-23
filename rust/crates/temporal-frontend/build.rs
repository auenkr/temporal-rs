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

/// The WorkflowService methods for the whole cluster.
const WITHOUT_NAMESPACE: [&str; 4] = [
    "GetClusterInfo",
    "GetSystemInfo",
    "GetSearchAttributes",
    "ListNamespaces",
];

fn main() -> Result<()> {
    println!("cargo::rerun-if-changed=build.rs");
    let pool = DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET)?;
    let annotation = pool
        .get_extension_by_name("temporal.api.protometa.v1.request_header")
        .ok_or("no request_header extension")?;

    let mut requests = String::new();
    let mut methods = String::from("&[\n");
    let mut services = String::new();
    let mut seen = BTreeSet::new();
    for name in SERVICES {
        let service = pool
            .get_service_by_name(name)
            .ok_or_else(|| format!("no service {name}"))?;
        let path = format!(
            "{}::{}_server::{}",
            module(service.package_name()),
            service.name().to_snake_case(),
            service.name()
        );
        let _ = writeln!(
            services,
            "#[tonic::async_trait]\nimpl<T: {path}> {path} for Intercepted<T> {{"
        );
        for method in service.methods() {
            let _ = writeln!(methods, "    \"/{name}/{}\",", method.name());
            let input = method.input();
            if !seen.insert(input.full_name().to_owned()) {
                return Err(format!("{} is used by two methods", input.full_name()).into());
            }
            request(&mut requests, &method, &input, &annotation)?;
            forward(&mut services, &path, &method);
        }
        services.push_str("}\n");
    }
    methods.push(']');

    let out = PathBuf::from(env::var("OUT_DIR")?);
    fs::write(out.join("requests.rs"), requests)?;
    fs::write(out.join("methods.rs"), methods)?;
    fs::write(out.join("services.rs"), services)?;
    Ok(())
}

/// The module of a protobuf package.
fn module(package: &str) -> String {
    let parts: Vec<_> = package.split('.').map(ToSnakeCase::to_snake_case).collect();
    format!("::temporal_proto::{}", parts.join("::"))
}

fn message_type(message: &MessageDescriptor) -> String {
    format!(
        "{}::{}",
        module(message.package_name()),
        message.name().to_upper_camel_case()
    )
}

/// A method that calls the same method of the handler through the chain.
fn forward(out: &mut String, service: &str, method: &MethodDescriptor) {
    let function = method.name().to_snake_case();
    let request = message_type(&method.input());
    let response = message_type(&method.output());
    let full_name = format!("/{}/{}", method.parent_service().full_name(), method.name());
    let (request, response, call) = if method.is_client_streaming() {
        (
            format!("tonic::Streaming<{request}>"),
            format!("tonic::codegen::BoxStream<{response}>"),
            "stream",
        )
    } else {
        (request, response, "unary")
    };
    let _ = writeln!(
        out,
        "    async fn {function}(&self, request: tonic::Request<{request}>)\n        \
         -> Result<tonic::Response<{response}>, tonic::Status> {{\n        \
         self.chain.{call}(\"{full_name}\", request, |request| \
         <T as {service}>::{function}(&self.handler, request)).await\n    }}"
    );
}

fn request(
    out: &mut String,
    method: &MethodDescriptor,
    input: &MessageDescriptor,
    annotation: &ExtensionDescriptor,
) -> Result<()> {
    let _ = writeln!(out, "impl ApiRequest for {} {{", message_type(input));
    let module = module(input.package_name());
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
    if let Some(oneof) = input
        .get_field_by_name("namespace")
        .and_then(|field| field.containing_oneof())
        .filter(|oneof| oneof.fields().len() > 1)
    {
        let _ = writeln!(
            out,
            "    fn namespace(&self) -> Option<&str> {{\n        \
             use {module}::{}::{};\n        \
             Some(match &self.{} {{ Some({1}::Namespace(name)) => name, _ => \"\" }})\n    }}",
            input.name().to_snake_case(),
            oneof.name().to_upper_camel_case(),
            oneof.name(),
        );
    }
    // Interceptors need the namespace of every other WorkflowService request.
    if method.parent_service().full_name() == SERVICES[0]
        && !has("namespace", Kind::String)
        && !WITHOUT_NAMESPACE.contains(&method.name())
    {
        return Err(format!("{} has no namespace", input.full_name()).into());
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
