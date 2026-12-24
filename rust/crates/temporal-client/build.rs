//! Generates what Go's `genrpcwrappers` does: how each history and matching request finds its host,
//! and the wrappers for metrics and retries of all clients.

use std::error::Error;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::{env, fs};

use heck::{ToSnakeCase, ToUpperCamelCase};
use prost_reflect::{
    DescriptorPool, ExtensionDescriptor, FieldDescriptor, Kind, MessageDescriptor, MethodDescriptor,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// The prefix of operation names in metrics, and the service.
const SERVICES: [(&str, &str); 8] = [
    (
        "ActivityClient",
        "temporal.server.chasm.lib.activity.proto.v1.ActivityService",
    ),
    (
        "NexusOperationClient",
        "temporal.server.chasm.lib.nexusoperation.proto.v1.NexusOperationService",
    ),
    (
        "SchedulerClient",
        "temporal.server.chasm.lib.scheduler.proto.v1.SchedulerService",
    ),
    (
        "HistoryClient",
        "temporal.server.api.historyservice.v1.HistoryService",
    ),
    (
        "MatchingClient",
        "temporal.server.api.matchingservice.v1.MatchingService",
    ),
    (
        "FrontendClient",
        "temporal.api.workflowservice.v1.WorkflowService",
    ),
    (
        "AdminClient",
        "temporal.server.api.adminservice.v1.AdminService",
    ),
    (
        "OperatorClient",
        "temporal.api.operatorservice.v1.OperatorService",
    ),
];

/// Matching methods whose requests go to any partition of the task queue, with the type of the queue.
const BALANCED: [(&str, &str, &str); 7] = [
    ("AddActivityTask", "Activity", "Write"),
    ("AddWorkflowTask", "Workflow", "Write"),
    ("QueryWorkflow", "Workflow", "Write"),
    ("DispatchNexusTask", "Nexus", "Write"),
    ("PollActivityTaskQueue", "Activity", "Read"),
    ("PollWorkflowTaskQueue", "Workflow", "Read"),
    ("PollNexusTaskQueue", "Nexus", "Read"),
];

/// The namespace and task queue type of matching requests that do not say it themselves.
fn matching_kind(method: &str) -> Option<&'static str> {
    Some(match method {
        "GetWorkerBuildIdCompatibility"
        | "UpdateWorkerBuildIdCompatibility"
        | "RespondQueryTaskCompleted"
        | "ListTaskQueuePartitions"
        | "SyncDeploymentUserData"
        | "CheckTaskQueueUserDataPropagation"
        | "ApplyTaskQueueUserDataReplicationEvent"
        | "GetWorkerVersioningRules"
        | "UpdateWorkerVersioningRules"
        | "UpdateFairnessState"
        | "UpdateTaskQueueConfig" => "Workflow",
        "RespondNexusTaskCompleted" | "RespondNexusTaskFailed" => "Nexus",
        _ => return None,
    })
}

/// The default timeout, a variant of `Limit`.
fn limit(prefix: &str, method: &str) -> &'static str {
    match (prefix, method) {
        (_, "SyncWorkflowState") => "StateSync",
        ("AdminClient", "GetReplicationMessages")
        | (
            "FrontendClient",
            "ListArchivedWorkflowExecutions" | "PollActivityTaskQueue" | "PollWorkflowTaskQueue",
        )
        | (
            "MatchingClient",
            "GetTaskQueueUserData"
            | "ListNexusEndpoints"
            | "PollActivityTaskQueue"
            | "PollWorkflowTaskQueue"
            | "PollNexusTaskQueue",
        ) => "Long",
        _ => "Default",
    }
}

fn main() -> Result<()> {
    println!("cargo::rerun-if-changed=build.rs");
    let pool = DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET)?;
    let routing = pool
        .get_extension_by_name("temporal.server.api.historyservice.v1.routing")
        .ok_or("no routing extension")?;
    let mut out = String::new();
    for (prefix, name) in SERVICES {
        let service = pool
            .get_service_by_name(name)
            .ok_or_else(|| format!("no service {name}"))?;
        let path = format!(
            "{}::{}_server::{}",
            module(service.package_name()),
            service.name().to_snake_case(),
            service.name()
        );
        let methods: Vec<_> = service
            .methods()
            .filter(|method| match prefix {
                "ActivityClient" => matches!(
                    method.name(),
                    "RequestCancelActivityExecution"
                        | "TerminateActivityExecution"
                        | "DeleteActivityExecution"
                ),
                "NexusOperationClient" => matches!(
                    method.name(),
                    "RequestCancelNexusOperation"
                        | "TerminateNexusOperation"
                        | "DeleteNexusOperation"
                ),
                _ => true,
            })
            .map(|method| Method::new(method, prefix, &path))
            .collect();
        let client = match prefix {
            "HistoryClient" | "ActivityClient" | "NexusOperationClient" | "SchedulerClient" => {
                "RoutedHistoryClient"
            }
            "MatchingClient" => "RoutedMatchingClient",
            _ => "DirectClient",
        };
        implement(&mut out, &path, "", client, &methods, |method| {
            if method.streaming {
                return Ok(method.forward_stream());
            }
            Ok(match prefix {
                "ActivityClient" | "NexusOperationClient" => {
                    let field = if prefix == "ActivityClient" {
                        "activity_id"
                    } else {
                        "operation_id"
                    };
                    format!(
                        r#"let m = request.get_ref();
                    let id = m.frontend_request.as_ref().map(|r| r.{field}.as_str()).unwrap_or_default();
                    let shard = self.workflow_shard(&m.namespace_id,id);
                    self.unary("{}",shard,request,Limit::Default).await"#,
                        method.path
                    )
                }
                "SchedulerClient" => {
                    let id = match method.name.as_str() {
                        "CreateFromMigrationState" => {
                            "m.state.as_ref().and_then(|s| s.scheduler_state.as_ref())\
                             .map(|s| s.schedule_id.as_str()).unwrap_or_default()"
                        }
                        "CreateSentinel" | "MigrateToWorkflow" => "m.schedule_id.as_str()",
                        _ => {
                            "m.frontend_request.as_ref()\
                             .map(|r| r.schedule_id.as_str()).unwrap_or_default()"
                        }
                    };
                    format!(
                        r#"let m = request.get_ref();
                    let id = {id};
                    let shard = self.workflow_shard(&m.namespace_id, id);
                    self.unary("{}", shard, request, Limit::Default).await"#,
                        method.path
                    )
                }
                "HistoryClient" => history(method, &routing)
                    .map_err(|error| format!("{}: {error}", method.name))?,
                "MatchingClient" => {
                    matching(method).map_err(|error| format!("{}: {error}", method.name))?
                }
                _ => format!(
                    "self.unary(\"{}\", request, Limit::{}).await",
                    method.path, method.limit
                ),
            })
        })?;
        let generic = format!("<S: {path} + ?Sized>");
        implement(&mut out, &path, &generic, "Metered<S>", &methods, metered)?;
        implement(
            &mut out,
            &path,
            &generic,
            "Retryable<S>",
            &methods,
            retryable,
        )?;
    }
    fs::write(PathBuf::from(env::var("OUT_DIR")?).join("clients.rs"), out)?;
    Ok(())
}

struct Method {
    name: String,
    prefix: &'static str,
    /// For HTTP.
    path: String,
    function: String,
    input: MessageDescriptor,
    request: String,
    response: String,
    limit: &'static str,
    streaming: bool,
    service: String,
}

impl Method {
    fn new(method: MethodDescriptor, prefix: &'static str, service: &str) -> Self {
        let name = method.name().to_owned();
        Self {
            path: format!("/{}/{name}", method.parent_service().full_name()),
            function: name.to_snake_case(),
            request: message_type(&method.input()),
            response: message_type(&method.output()),
            input: method.input(),
            limit: limit(prefix, &name),
            streaming: method.is_client_streaming(),
            service: service.to_owned(),
            prefix,
            name,
        }
    }

    /// Serves a stream through `ReplicationStreams`.
    fn forward_stream(&self) -> String {
        "let (metadata, _, incoming) = request.into_parts();\n        \
         let call = ReplicationStreams::open(self, metadata).await?;\n        \
         Ok(forward(incoming, call))"
            .into()
    }

    fn call_inner(&self) -> String {
        format!(
            "<S as {}>::{}(&self.inner, request)",
            self.service, self.function
        )
    }
}

fn implement(
    out: &mut String,
    service: &str,
    generics: &str,
    client: &str,
    methods: &[Method],
    body: impl Fn(&Method) -> Result<String>,
) -> Result<()> {
    writeln!(
        out,
        "#[tonic::async_trait]\nimpl{generics} {service} for {client} {{"
    )?;
    for method in methods {
        let (request, response) = if method.streaming {
            (
                format!("tonic::Streaming<{}>", method.request),
                format!("tonic::codegen::BoxStream<{}>", method.response),
            )
        } else {
            (method.request.clone(), method.response.clone())
        };
        writeln!(
            out,
            "    async fn {}(&self, request: tonic::Request<{request}>)\n        \
             -> Result<tonic::Response<{response}>, tonic::Status> {{\n        {}\n    }}",
            method.function,
            body(method)?
        )?;
    }
    out.push_str("}\n");
    Ok(())
}

fn metered(method: &Method) -> Result<String> {
    let operation = format!("\"{}{}\"", method.prefix, method.name);
    let mut before = String::new();
    let operation = match (method.prefix, method.name.as_str()) {
        ("HistoryClient", "StartNexusOperation" | "CancelNexusOperation") => {
            let text = |field: &str| access(&method.input, &format!("request.{field}")).text();
            format!(
                "&{{ let m = request.get_ref(); format!(\"{}{}_{{}}_{{}}\", {}, {}) }}",
                method.prefix,
                method.name,
                text("service")?,
                text("operation")?
            )
        }
        ("MatchingClient", name) if BALANCED.iter().any(|(n, ..)| *n == name) => {
            let queue = find_one(&method.input, "task_queue", 2)?;
            write!(
                before,
                "{{\n            let m = request.get_ref();\n            \
                 recording.forwarded({}, {});\n        }}\n        ",
                forwarded_source(&method.input)?,
                access(&method.input, &queue).message()?
            )?;
            operation
        }
        _ => operation,
    };
    Ok(format!(
        "let recording = self.start({operation}, request.metadata());\n        {before}\
         recording.finish({}.await)",
        method.call_inner()
    ))
}

fn retryable(method: &Method) -> Result<String> {
    if method.streaming {
        // The messages can only be read once, and so the client cannot try again.
        return Ok(format!("{}.await", method.call_inner()));
    }
    if (method.prefix, method.name.as_str()) == ("MatchingClient", "GrantEagerDispatch") {
        // Grants consume tokens, so failures after admission must not be retried.
        return Ok(format!(
            "let request = eager_dispatch(request);\n        {}.await",
            method.call_inner()
        ));
    }
    let poll = method.prefix == "MatchingClient"
        && BALANCED
            .iter()
            .any(|(name, _, side)| *name == method.name && *side == "Read");
    Ok(format!(
        "self.run({poll}, request, |request| {}).await",
        method.call_inner()
    ))
}

fn history(method: &Method, routing: &ExtensionDescriptor) -> Result<String> {
    let input = &method.input;
    let options = input.options();
    let options = options.get_extension(routing);
    let options = options.as_message().ok_or("the option is not a message")?;
    let flag = |name: &str| {
        options
            .get_field_by_name(name)
            .and_then(|value| value.as_bool())
            .unwrap_or_default()
    };
    let path = |name: &str| {
        options
            .get_field_by_name(name)
            .and_then(|value| value.as_str().map(str::to_owned))
            .filter(|path| !path.is_empty())
    };
    if flag("custom") {
        return Ok(format!("self.send_{}(request).await", method.function));
    }
    let namespace = path("namespace_id").unwrap_or_else(|| "namespace_id".into());
    let namespace = || access(input, &namespace).text();
    let shard = match (
        flag("any_host"),
        path("shard_id"),
        path("workflow_id"),
        path("task_token"),
        path("task_infos"),
        path("chasm_component_ref"),
    ) {
        (true, None, None, None, None, None) => "self.random_shard()".into(),
        (false, Some(shard), None, None, None, None) => access(input, &shard).number()?,
        (false, None, Some(workflow), None, None, None) => format!(
            "self.workflow_shard({}, {})",
            namespace()?,
            access(input, &workflow).text()?
        ),
        (false, None, None, Some(token), None, None) => format!(
            "self.token_shard({}, {})?",
            namespace()?,
            access(input, &token).bytes()?
        ),
        (false, None, None, None, Some(infos), None) => format!(
            "{{\n            \
             let info = m.{infos}.first().ok_or_else(missing_task_infos)?;\n            \
             self.workflow_shard(&info.namespace_id, &info.workflow_id)\n        }}"
        ),
        (false, None, None, None, None, Some(component)) => format!(
            "self.component_shard({})?",
            access(input, &component).bytes()?
        ),
        (false, None, Some(workflow), None, None, Some(component)) => format!(
            "self.workflow_or_component_shard({}, {}, {})?",
            namespace()?,
            access(input, &workflow).text()?,
            access(input, &component).bytes()?
        ),
        _ => return Err("there must be exactly one way of routing".into()),
    };
    let message = if shard.contains("m.") {
        "let m = request.get_ref();\n        "
    } else {
        ""
    };
    Ok(format!(
        "{message}let shard = {shard};\n        \
         self.unary(\"{}\", shard, request, Limit::{}).await",
        method.path, method.limit
    ))
}

fn matching(method: &Method) -> Result<String> {
    let input = &method.input;
    let (path, limit) = (&method.path, method.limit);
    let namespace = || access(input, "namespace_id").text();
    if let Some((_, kind, side)) = BALANCED.iter().find(|(name, ..)| *name == method.name) {
        let queue = find_one(input, "task_queue", 2)?;
        return Ok(format!(
            "let call = Call::new(request);\n        let m = &*call.message;\n        \
             let target = self.resolve({}, {}, TaskQueueType::{kind}, {});\n        \
             self.balanced(\"{path}\", Side::{side}, Limit::{limit}, call, target, |m, partition| {{\n            \
             if let Some(queue) = {} {{ queue.name = partition.rpc_name(); }}\n        }}).await",
            access(input, &queue).message()?,
            namespace()?,
            forwarded_source(input)?,
            access(input, &queue).message_mut(),
        ));
    }
    if method.name == "GrantEagerDispatch" {
        return Ok(format!(
            "let call = Call::new(request);\n        let m = &*call.message;\n        \
             let target = resolve_normal({}, {})?;\n        \
             self.balanced(\"{path}\", Side::Grant, Limit::{limit}, call, target, |m, partition| {{\n            \
             if let Some(queue) = m.task_queue_partition.as_mut() {{ set_partition(queue, partition); }}\n        \
             }}).await",
            access(input, "task_queue_partition").message()?,
            namespace()?,
        ));
    }
    let named = |queue: &str, namespace: &str, kind: &str| {
        format!("Partition::from_rpc_name({queue}, {namespace}, {kind})?")
    };
    let kind = |kind: &str| format!("TaskQueueType::{kind}");
    let partition = match method.name.as_str() {
        // Any host will do.
        "GetBuildIdTaskQueueMapping" => named(
            "&format!(\"not-applicable-{}\", rand::random::<u32>())",
            &namespace()?,
            &kind("Unspecified"),
        ),
        // All requests of a namespace go to the same host.
        "UpdateTaskQueueUserData"
        | "ReplicateTaskQueueUserData"
        | "RecordWorkerHeartbeat"
        | "ListWorkers"
        | "CountWorkers"
        | "DescribeWorker" => named("\"not-applicable\"", &namespace()?, &kind("Unspecified")),
        // All requests go to the same host.
        "CreateNexusEndpoint"
        | "UpdateNexusEndpoint"
        | "ListNexusEndpoints"
        | "DeleteNexusEndpoint" => named(
            "\"not-applicable\"",
            "\"not-applicable\"",
            &kind("Unspecified"),
        ),
        name => {
            let fixed = matching_kind(name);
            if fixed.is_none() && input.get_field_by_name("task_queue_partition").is_some() {
                format!(
                    "partition_of({}, {})",
                    access(input, "task_queue_partition").message()?,
                    namespace()?
                )
            } else {
                let queue = access(input, &find_one(input, "task_queue", 2)?);
                let number = match fixed {
                    Some(fixed) => format!("{}.into()", kind(fixed)),
                    None => access(input, &find_one(input, "task_queue_type", 2)?).number()?,
                };
                if matches!(queue.field()?.kind(), Kind::String) {
                    format!(
                        "Partition::from_rpc_name({}, {}, queue_type({number}))?",
                        queue.text()?,
                        namespace()?
                    )
                } else {
                    format!(
                        "queue_partition({}, {}, {number})?",
                        queue.message()?,
                        namespace()?
                    )
                }
            }
        }
    };
    let message = if partition.contains("m.") {
        "let m = request.get_ref();\n        "
    } else {
        ""
    };
    Ok(format!(
        "{message}let partition = {partition};\n        \
         self.unary(\"{path}\", &partition, request, Limit::{limit}).await"
    ))
}

/// Where a forwarded request comes from.
fn forwarded_source(input: &MessageDescriptor) -> Result<String> {
    if input.get_field_by_name("forwarded_source").is_some() {
        access(input, "forwarded_source").text()
    } else {
        access(input, "forward_info.source_partition").text()
    }
}

/// The only field with this name in a message and the messages in it, up to a number of levels.
fn find_one(message: &MessageDescriptor, name: &str, depth: usize) -> Result<String> {
    fn find(
        message: &MessageDescriptor,
        name: &str,
        depth: usize,
        at: &str,
        out: &mut Vec<String>,
    ) {
        if depth == 0 {
            return;
        }
        for field in message.fields() {
            if field.containing_oneof().is_some() || field.is_list() || field.is_map() {
                continue;
            }
            let path = format!("{at}{}", field.name());
            if let Kind::Message(inner) = field.kind() {
                find(&inner, name, depth - 1, &format!("{path}."), out);
            }
            if field.name() == name {
                out.push(path);
            }
        }
    }
    let mut found = Vec::new();
    find(message, name, depth, "", &mut found);
    match found.as_slice() {
        [path] => Ok(path.clone()),
        _ => Err(format!("{name} is not unique: {found:?}").into()),
    }
}

/// Reads the field at a path in `m`, or its default if a message on the way is missing.
struct Access {
    root: MessageDescriptor,
    path: String,
}

fn access(root: &MessageDescriptor, path: &str) -> Access {
    Access {
        root: root.clone(),
        path: path.to_owned(),
    }
}

impl Access {
    fn field(&self) -> Result<FieldDescriptor> {
        let mut message = self.root.clone();
        let mut parts = self.path.split('.').peekable();
        while let Some(part) = parts.next() {
            let field = message
                .get_field_by_name(part)
                .ok_or_else(|| format!("no field {part} in {}", message.full_name()))?;
            if field.containing_oneof().is_some() || field.is_list() {
                return Err(format!("{part} in {} is not a plain field", self.path).into());
            }
            if parts.peek().is_none() {
                return Ok(field);
            }
            let Kind::Message(inner) = field.kind() else {
                return Err(format!("{part} in {} is not a message", self.path).into());
            };
            message = inner;
        }
        Err("empty path".into())
    }

    /// The message that has the field, as an `Option`, and the name of the field.
    fn parent(&self) -> (Option<String>, &str) {
        let Some((parents, name)) = self.path.rsplit_once('.') else {
            return (None, &self.path);
        };
        let mut parents = parents.split('.');
        let mut value = format!("m.{}.as_ref()", parents.next().unwrap_or_default());
        for parent in parents {
            let _ = write!(value, ".and_then(|m| m.{parent}.as_ref())");
        }
        (Some(value), name)
    }

    fn check(&self, expected: &str, matches: impl Fn(&Kind) -> bool) -> Result<()> {
        let kind = self.field()?.kind();
        if matches(&kind) {
            return Ok(());
        }
        Err(format!("{} is {kind:?} instead of {expected}", self.path).into())
    }

    fn text(&self) -> Result<String> {
        self.check("a string", |kind| matches!(kind, Kind::String))?;
        Ok(match self.parent() {
            (None, name) => format!("m.{name}.as_str()"),
            (Some(parent), name) => format!("{parent}.map_or(\"\", |m| m.{name}.as_str())"),
        })
    }

    fn bytes(&self) -> Result<String> {
        self.check("bytes", |kind| matches!(kind, Kind::Bytes))?;
        Ok(match self.parent() {
            (None, name) => format!("&m.{name}[..]"),
            (Some(parent), name) => format!("{parent}.map_or(&[][..], |m| &m.{name}[..])"),
        })
    }

    fn number(&self) -> Result<String> {
        self.check("a number", |kind| {
            matches!(kind, Kind::Int32 | Kind::Enum(_))
        })?;
        Ok(match self.parent() {
            (None, name) => format!("m.{name}"),
            (Some(parent), name) => format!("{parent}.map_or(0, |m| m.{name})"),
        })
    }

    fn message(&self) -> Result<String> {
        self.check("a message", |kind| matches!(kind, Kind::Message(_)))?;
        Ok(match self.parent() {
            (None, name) => format!("m.{name}.as_ref()"),
            (Some(parent), name) => format!("{parent}.and_then(|m| m.{name}.as_ref())"),
        })
    }

    fn message_mut(&self) -> String {
        let mut parts = self.path.split('.');
        let mut value = format!("m.{}.as_mut()", parts.next().unwrap_or_default());
        for part in parts {
            let _ = write!(value, ".and_then(|m| m.{part}.as_mut())");
        }
        value
    }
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
