//! Links of Nexus requests, which are URLs, and their Temporal form (`common/nexus/link_converter.go`
//! and the link header in `nexusrpc/api.go`).

use temporal_common::enums::GoEnum;
use temporal_common::go::strconv;
use temporal_proto::temporal::api::common::v1::{
    Execution, Link,
    link::{
        Activity, Callback, NexusOperation, Variant, Workflow, WorkflowEvent,
        workflow_event::{EventReference, Reference, RequestIdReference},
    },
};
use temporal_proto::temporal::api::enums::v1::{EventType, ExecutionType};

use crate::url::{Url, encode_query, escape_segment, parse_query, unescape_segment};

const SCHEME: &str = "temporal";

const WORKFLOW_EVENT: &str = "temporal.api.common.v1.Link.WorkflowEvent";
const WORKFLOW: &str = "temporal.api.common.v1.Link.Workflow";
const NEXUS_OPERATION: &str = "temporal.api.common.v1.Link.NexusOperation";
const ACTIVITY: &str = "temporal.api.common.v1.Link.Activity";
const CALLBACK: &str = "temporal.api.common.v1.Link.Callback";

const EVENT_REFERENCE: &str = "EventReference";
const REQUEST_ID_REFERENCE: &str = "RequestIdReference";

const EXECUTION_TYPES: [(ExecutionType, &str); 3] = [
    (ExecutionType::Workflow, "workflows"),
    (ExecutionType::Activity, "activities"),
    (ExecutionType::NexusOperation, "nexus-operations"),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NexusLink {
    pub url: Url,
    /// Says how to read the URL.
    pub r#type: String,
}

fn parameter(key: &str, value: impl Into<String>) -> (String, String) {
    (key.to_owned(), value.into())
}

fn event_type_name(value: i32) -> String {
    EventType::go_name_of(value).into_owned()
}

fn reference_query(reference: &Reference) -> String {
    let mut parameters = Vec::new();
    let event_type = match reference {
        Reference::EventRef(event) => {
            parameters.push(parameter("referenceType", EVENT_REFERENCE));
            if event.event_id > 0 {
                parameters.push(parameter("eventID", event.event_id.to_string()));
            }
            event.event_type
        }
        Reference::RequestIdRef(request) => {
            parameters.push(parameter("referenceType", REQUEST_ID_REFERENCE));
            parameters.push(parameter("requestID", request.request_id.as_str()));
            request.event_type
        }
    };
    parameters.push(parameter("eventType", event_type_name(event_type)));
    encode_query(parameters)
}

impl NexusLink {
    fn new(r#type: &str, segments: &[&str], query: String) -> Option<Self> {
        let url = Url::from_path(SCHEME, &format!("/{}", segments.join("/")), query).ok()?;
        let r#type = r#type.to_owned();
        Some(Self { url, r#type })
    }

    /// `None` for links without a Nexus form.
    pub fn from_link(link: &Link) -> Option<Self> {
        let id = |text: &str| escape_segment(text);
        match link.variant.as_ref()? {
            Variant::WorkflowEvent(event) => Self::from_workflow_event(event),
            Variant::Workflow(workflow) => {
                let query = if workflow.reason.is_empty() {
                    String::new()
                } else {
                    encode_query(vec![parameter("reason", workflow.reason.as_str())])
                };
                let (namespace, workflow_id, run_id) = (
                    id(&workflow.namespace),
                    id(&workflow.workflow_id),
                    id(&workflow.run_id),
                );
                let path = ["namespaces", &namespace, "workflows", &workflow_id, &run_id];
                Self::new(WORKFLOW, &path, query)
            }
            Variant::NexusOperation(operation) => {
                let (namespace, operation_id, run_id) = (
                    id(&operation.namespace),
                    id(&operation.operation_id),
                    id(&operation.run_id),
                );
                let path = [
                    "namespaces",
                    &namespace,
                    "nexus-operations",
                    &operation_id,
                    &run_id,
                    "details",
                ];
                Self::new(NEXUS_OPERATION, &path, String::new())
            }
            Variant::Activity(activity) => {
                let (namespace, activity_id, run_id) = (
                    id(&activity.namespace),
                    id(&activity.activity_id),
                    id(&activity.run_id),
                );
                let path = [
                    "namespaces",
                    &namespace,
                    "activities",
                    &activity_id,
                    &run_id,
                    "details",
                ];
                Self::new(ACTIVITY, &path, String::new())
            }
            Variant::Callback(callback) => {
                let execution = callback.execution.clone().unwrap_or_default();
                let mut types = EXECUTION_TYPES.iter();
                let (_, execution_type) =
                    types.find(|(value, _)| *value == execution.r#type())?;
                let components = callback.component_path.iter();
                let query = components
                    .map(|segment| parameter("componentPath", segment.as_str()))
                    .collect();
                let (namespace, business_id, run_id, request_id) = (
                    id(&callback.namespace),
                    id(&execution.business_id),
                    id(&execution.run_id),
                    id(&callback.request_id),
                );
                let path = [
                    "namespaces",
                    &namespace,
                    execution_type,
                    &business_id,
                    &run_id,
                    "callbacks",
                    &request_id,
                ];
                Self::new(CALLBACK, &path, encode_query(query))
            }
            Variant::BatchJob(_) => None,
        }
    }

    pub fn from_workflow_event(event: &WorkflowEvent) -> Option<Self> {
        let (namespace, workflow_id, run_id) = (
            escape_segment(&event.namespace),
            escape_segment(&event.workflow_id),
            escape_segment(&event.run_id),
        );
        let path = [
            "namespaces",
            &namespace,
            "workflows",
            &workflow_id,
            &run_id,
            "history",
        ];
        let query = event.reference.as_ref().map(reference_query);
        Self::new(WORKFLOW_EVENT, &path, query.unwrap_or_default())
    }

    /// The parts of the path between the slashes, if it has the form of `pattern`, where `*` stands
    /// for a part that varies.
    fn segments<const N: usize>(&self, pattern: &str) -> Result<[String; N], String> {
        let name = self.r#type.rsplit('.').next().unwrap_or_default();
        let failed = |message: &str| format!("failed to parse link to Link_{name}: {message}");
        if self.url.scheme != SCHEME {
            return Err(failed(&format!("invalid scheme: {}", self.url.scheme)));
        }
        let path = self.url.escaped_path();
        let (mut path, mut pattern) = (path.split('/'), pattern.split('/'));
        let mut segments = Vec::new();
        loop {
            match (path.next(), pattern.next()) {
                (None, None) => break,
                (Some(segment), Some("*")) if !segment.is_empty() => {
                    segments.push(unescape_segment(segment).map_err(|error| failed(&error))?);
                }
                (Some(segment), Some(expected)) if expected == segment => {}
                _ => return Err(failed("malformed URL path")),
            }
        }
        segments
            .try_into()
            .map_err(|_| failed("malformed URL path"))
    }

    /// The Temporal form of the link.
    pub fn to_link(&self) -> Result<Link, String> {
        let (query, _) = parse_query(&self.url.query);
        let first = |key: &str| {
            let value = query.iter().find(|(name, _)| name == key);
            value.map_or("", |(_, value)| value.as_str())
        };
        let variant = match self.r#type.as_str() {
            WORKFLOW_EVENT => {
                let [namespace, workflow_id, run_id] =
                    self.segments("/namespaces/*/workflows/*/*/history")?;
                let failed = |e: String| format!("failed to parse link to Link_WorkflowEvent: {e}");
                let event_type = || {
                    let event_type = EventType::parse_go_name(first("eventType"));
                    event_type.map(|value| value as i32).map_err(failed)
                };
                let reference = match first("referenceType") {
                    EVENT_REFERENCE => {
                        let id = first("eventID");
                        let event_id = match id {
                            "" => 0,
                            id => strconv::parse_int(id, 10).ok_or_else(|| {
                                failed(format!("invalid event ID {}", strconv::quote(id)))
                            })?,
                        };
                        Reference::EventRef(EventReference {
                            event_id,
                            event_type: event_type()?,
                        })
                    }
                    REQUEST_ID_REFERENCE => Reference::RequestIdRef(RequestIdReference {
                        request_id: first("requestID").to_owned(),
                        event_type: event_type()?,
                    }),
                    other => {
                        let other = strconv::quote(other);
                        return Err(failed(format!("unknown reference type: {other}")));
                    }
                };
                Variant::WorkflowEvent(WorkflowEvent {
                    namespace,
                    workflow_id,
                    run_id,
                    reference: Some(reference),
                })
            }
            WORKFLOW => {
                let [namespace, workflow_id, run_id] =
                    self.segments("/namespaces/*/workflows/*/*")?;
                Variant::Workflow(Workflow {
                    namespace,
                    workflow_id,
                    run_id,
                    reason: first("reason").to_owned(),
                })
            }
            NEXUS_OPERATION => {
                let [namespace, operation_id, run_id] =
                    self.segments("/namespaces/*/nexus-operations/*/*/details")?;
                Variant::NexusOperation(NexusOperation {
                    namespace,
                    operation_id,
                    run_id,
                })
            }
            ACTIVITY => {
                let [namespace, activity_id, run_id] =
                    self.segments("/namespaces/*/activities/*/*/details")?;
                Variant::Activity(Activity {
                    namespace,
                    activity_id,
                    run_id,
                })
            }
            CALLBACK => {
                let [namespace, execution_type, business_id, run_id, request_id] =
                    self.segments("/namespaces/*/*/*/*/callbacks/*")?;
                let mut types = EXECUTION_TYPES.iter();
                let Some((kind, _)) = types.find(|(_, name)| *name == execution_type) else {
                    return Err(format!(
                        "failed to parse link to Link_Callback: unsupported execution type: {}",
                        strconv::quote(&execution_type)
                    ));
                };
                let components = query.iter().filter(|(key, _)| key == "componentPath");
                Variant::Callback(Callback {
                    namespace,
                    execution: Some(Execution {
                        r#type: *kind as i32,
                        business_id,
                        run_id,
                    }),
                    component_path: components.map(|(_, value)| value.clone()).collect(),
                    request_id,
                })
            }
            _ => return Err("invalid Nexus link data type".to_owned()),
        };
        Ok(Link {
            variant: Some(variant),
        })
    }

    fn check(&self) -> Result<(), String> {
        let url = self.url.to_string();
        if url.is_empty() {
            return Err("url is empty".to_owned());
        }
        if parse_query(&self.url.query).1 {
            return Err(format!("url query not percent-encoded: {url}"));
        }
        if self.r#type.is_empty() {
            return Err("link type is empty".to_owned());
        }
        let valid = |c: u8| c.is_ascii_alphanumeric() || b"_./".contains(&c);
        if !self.r#type.bytes().all(valid) {
            return Err(
                "link type contains invalid char (valid chars: alphanumeric, '_', '.', '/')"
                    .to_owned(),
            );
        }
        Ok(())
    }

    /// The value of the link header.
    pub fn encode(&self) -> Result<String, String> {
        let failed = |error| format!("failed to encode link: {error}");
        self.check().map_err(failed)?;
        Ok(format!(r#"<{}>; type="{}""#, self.url, self.r#type))
    }

    /// Reads one link of a header.
    pub fn decode(text: &str) -> Result<Self, String> {
        let failed = |message: String| format!("failed to parse link header: {message}");
        let text = text.trim();
        let malformed = || failed(format!("invalid format: {text}"));
        if text.is_empty() {
            return Err(failed("value is empty".to_owned()));
        }
        let rest = text.strip_prefix('<').ok_or_else(malformed)?;
        let (url, parameters) = rest.split_once('>').ok_or_else(malformed)?;
        let url = url.trim();
        if url.is_empty() {
            return Err(failed("url is empty".to_owned()));
        }
        let url = Url::parse(url).map_err(|_| failed(format!("invalid url: {url}")))?;
        let mut parameters = parameters.split(';').map(str::trim);
        if parameters.next() != Some("") {
            return Err(malformed());
        }
        let mut link = Self {
            url,
            r#type: String::new(),
        };
        let mut has_parameters = false;
        for parameter in parameters {
            has_parameters = true;
            if parameter.is_empty() {
                return Err(failed(format!("parameter is empty: {text}")));
            }
            let Some((key, value)) = parameter.split_once('=') else {
                return Err(failed(format!("invalid parameter format: {parameter}")));
            };
            let value = value.trim();
            if value.starts_with('"') != value.ends_with('"') || value == "\"" {
                return Err(failed(format!(
                    "parameter value missing double-quote: {parameter}"
                )));
            }
            if key.trim() == "type" {
                let unquoted = value.strip_prefix('"').and_then(|v| v.strip_suffix('"'));
                link.r#type = unquoted.unwrap_or(value).to_owned();
                link.check().map_err(failed)?;
            }
        }
        if !has_parameters {
            return Err(malformed());
        }
        if link.r#type.is_empty() {
            return Err(failed(format!(r#""type" key not found: {text}"#)));
        }
        Ok(link)
    }
}

/// The Temporal form of the links that have one. The others are only logged: links are not essential.
pub fn to_links(links: &[NexusLink]) -> Vec<Link> {
    let convert = |link: &NexusLink| {
        link.to_link()
            .inspect_err(|error| {
                tracing::warn!(%error, r#type = link.r#type, url = %link.url, "failed to parse Nexus link");
            })
            .ok()
    };
    links.iter().filter_map(convert).collect()
}
