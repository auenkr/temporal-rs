//! Completion callbacks that clients attach to executions (`common/callbacks`).

use std::sync::Arc;

use temporal_common::{
    error::ServiceError,
    log::tags,
    metrics::{Handler, Tag, defs},
    tqid,
};
use temporal_dynamicconfig::{
    Collection, Global, Namespace, Property,
    converters::{AddressMatchRules, CallbackKind},
    keys,
};
use temporal_namespace::Registry;
use temporal_nexus::{
    CALLBACK_TOKEN_HEADER, OPERATION_TOKEN_HEADER, SYSTEM_CALLBACK_URL, url::Url,
};
use temporal_proto::temporal::api::common::v1::{
    Callback,
    callback::{self, Variant},
};

use crate::{len, size};

mod chasm;
#[cfg(test)]
mod tests;

pub use chasm::NEXUS_COMPLETION_HANDLER_URL;

/// Header with the ID of an operation that older workers send.
const OPERATION_ID_HEADER: &str = "nexus-operation-id";

/// The callbacks of an execution.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub count: i64,
    /// In bytes.
    pub total_size: i64,
}

impl Usage {
    pub fn of(callbacks: &[Callback]) -> Self {
        Self {
            count: len(callbacks.len()),
            total_size: callbacks.iter().map(|c| len(size::callback(c))).sum(),
        }
    }
}

pub fn kind_of(callback: &Callback) -> Option<CallbackKind> {
    match callback.variant {
        Some(Variant::Nexus(_)) => Some(CallbackKind::Nexus),
        Some(Variant::NexusHandler(_)) => Some(CallbackKind::NexusHandler),
        Some(Variant::Internal(_)) | None => None,
    }
}

/// Checks a callback URL against the addresses that the namespace allows. The first rule for the host
/// decides whether it needs HTTPS.
pub fn validate_address(rules: &AddressMatchRules, raw: &str) -> Result<(), String> {
    if raw == SYSTEM_CALLBACK_URL || raw == NEXUS_COMPLETION_HANDLER_URL {
        return Ok(());
    }
    let url = Url::parse(raw).map_err(|e| format!("invalid callback url: {e}"))?;
    if url.scheme != "http" && url.scheme != "https" {
        return Err(format!("invalid url: unknown scheme: {url}"));
    }
    if url.host.is_empty() {
        return Err("invalid url: missing host".into());
    }
    let host = String::from_utf8_lossy(&url.host);
    match rules.0.iter().find(|rule| rule.regex.is_match(&host)) {
        Some(rule) if rule.allow_insecure || url.scheme == "https" => Ok(()),
        Some(_) => Err(format!(
            "invalid url: callback address does not allow insecure connections: {url}"
        )),
        None => Err(format!(
            "invalid url: url does not match any configured callback address: {url}"
        )),
    }
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub total_max_size: Property<i64, Namespace>,
    pub max_per_execution: Property<i64, Namespace>,
    pub max_id_length: Property<i64, Global>,

    pub url_max_length: Property<i64, Namespace>,
    pub header_max_size: Property<i64, Namespace>,
    pub allowed_addresses: Property<AddressMatchRules, Namespace>,
    /// Rejects headers of clients on callbacks within Temporal.
    pub reject_system_headers: Property<bool, Namespace>,

    pub max_service_name_length: Property<i64, Namespace>,
    pub max_operation_name_length: Property<i64, Namespace>,
    pub source_context_max_size: Property<i64, Namespace>,
}

impl Limits {
    pub fn new(config: &Arc<Collection>) -> Self {
        use keys::{callback, nexus_operation};
        Self {
            total_max_size: callback::TOTAL_MAX_SIZE_PER_EXECUTION.get(config),
            max_per_execution: callback::MAX_PER_EXECUTION.get(config),
            max_id_length: keys::MAX_ID_LENGTH_LIMIT.get(config),
            url_max_length: keys::FRONTEND_CALLBACK_URL_MAX_LENGTH.get(config),
            header_max_size: keys::FRONTEND_CALLBACK_HEADER_MAX_SIZE.get(config),
            allowed_addresses: callback::ALLOWED_ADDRESSES.get(config),
            reject_system_headers: keys::FRONTEND_REJECT_NEXUS_SYSTEM_CALLBACK_HEADERS.get(config),
            max_service_name_length: nexus_operation::MAX_SERVICE_NAME_LENGTH.get(config),
            max_operation_name_length: nexus_operation::MAX_OPERATION_NAME_LENGTH.get(config),
            source_context_max_size: callback::NEXUS_HANDLER_SOURCE_CONTEXT_MAX_SIZE.get(config),
        }
    }
}

pub struct Validator {
    limits: Limits,
    registry: Arc<Registry>,
    metrics: Handler,
}

impl Validator {
    pub fn new(limits: Limits, registry: Arc<Registry>, metrics: Handler) -> Self {
        Self {
            limits,
            registry,
            metrics,
        }
    }

    /// Checks the callbacks of a request, and converts the keys of their headers to lower case. Only
    /// the `enabled` kinds may be attached to this sort of execution.
    pub async fn validate(
        &self,
        namespace: &str,
        callbacks: &mut [Callback],
        enabled: &[CallbackKind],
    ) -> Result<(), ServiceError> {
        let max = self.limits.max_per_execution.value(namespace);
        if len(callbacks.len()) > max {
            return Err(ServiceError::invalid_argument(format!(
                "cannot attach more than {max} callbacks to an execution"
            )));
        }
        for callback in callbacks {
            if let Some(kind) = kind_of(callback)
                && !enabled.contains(&kind)
            {
                return Err(ServiceError::invalid_argument(format!(
                    "{} callbacks are not enabled for this execution type",
                    kind.name()
                )));
            }
            match &mut callback.variant {
                Some(Variant::Nexus(nexus)) => self.validate_nexus(namespace, nexus).await?,
                Some(Variant::NexusHandler(handler)) => {
                    self.validate_handler(namespace, handler)?
                }
                Some(Variant::Internal(_)) => {
                    return Err(ServiceError::unimplemented(
                        "unknown callback variant: *common.Callback_Internal_",
                    ));
                }
                None => {
                    return Err(ServiceError::unimplemented(
                        "unknown callback variant: <nil>",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Checks the totals an execution reaches with new callbacks. Both starting an execution and
    /// attaching to one must do this.
    pub fn validate_additions(
        &self,
        namespace: &str,
        new: &[Callback],
        existing: Usage,
    ) -> Result<(), ServiceError> {
        let added = Usage::of(new);
        let max = self.limits.max_per_execution.value(namespace);
        if existing.count + added.count > max {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {max} callbacks to an execution \
                 ({} callbacks already attached)",
                existing.count
            )));
        }
        let max = self.limits.total_max_size.value(namespace);
        if existing.total_size + added.total_size > max {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {max} bytes of callbacks to an execution \
                 ({} bytes already attached, {} more requested)",
                existing.total_size, added.total_size
            )));
        }
        Ok(())
    }

    async fn validate_nexus(
        &self,
        namespace: &str,
        nexus: &mut callback::Nexus,
    ) -> Result<(), ServiceError> {
        let max = self.limits.url_max_length.value(namespace);
        if len(nexus.url.len()) > max {
            return Err(ServiceError::invalid_argument(format!(
                "invalid url: url length longer than max length allowed of {max}"
            )));
        }
        let rules = self.limits.allowed_addresses.value(namespace);
        validate_address(&rules, &nexus.url).map_err(ServiceError::invalid_argument)?;

        let size = nexus.header.iter().map(|(k, v)| len(k.len() + v.len()));
        let max = self.limits.header_max_size.value(namespace);
        if size.sum::<i64>() > max {
            return Err(ServiceError::invalid_argument(format!(
                "invalid header: header size longer than max allowed size of {max}"
            )));
        }
        let header = std::mem::take(&mut nexus.header).into_iter();
        nexus.header = header.map(|(k, v)| (to_lower(&k), v)).collect();

        if nexus.url == NEXUS_COMPLETION_HANDLER_URL {
            return self.validate_internal(namespace, nexus).await;
        }
        self.check_user_headers(namespace, nexus)
    }

    /// Counts and possibly rejects headers that the Nexus protocol does not need.
    fn check_user_headers(
        &self,
        namespace: &str,
        nexus: &callback::Nexus,
    ) -> Result<(), ServiceError> {
        let expected = [
            CALLBACK_TOKEN_HEADER,
            OPERATION_TOKEN_HEADER,
            OPERATION_ID_HEADER,
        ];
        // In order, because the map is sorted.
        let keys: Vec<&str> = nexus
            .header
            .keys()
            .map(String::as_str)
            .filter(|key| !expected.contains(key))
            .collect();
        if keys.is_empty() {
            return Ok(());
        }
        let system = nexus.url == SYSTEM_CALLBACK_URL;
        let rejected = system && self.limits.reject_system_headers.value(namespace);
        let url_type = if system { "system" } else { "http" };
        defs::NEXUS_HEADER_USAGE_COUNTER
            .with(&self.metrics)
            .record_with(
                1,
                &[
                    Tag::new("callback_url_type", url_type),
                    Tag::new("rejected", rejected.to_string()),
                ],
            );
        if !rejected {
            return Ok(());
        }
        tracing::info!(
            { tags::WORKFLOW_NAMESPACE } = namespace,
            { tags::NEXUS_STAGE } = tags::nexus_stage::NEXUS_STAGE_HANDLER_INBOUND,
            callback_url_type = url_type,
            header_count = keys.len(),
            "Nexus callback with user headers rejected"
        );
        Err(ServiceError::invalid_argument(format!(
            "nexus callback headers are not allowed: {}",
            keys.join(", ")
        )))
    }

    fn validate_handler(
        &self,
        namespace: &str,
        handler: &callback::NexusHandler,
    ) -> Result<(), ServiceError> {
        let limits = &self.limits;
        tqid::validate(&handler.task_queue_name, limits.max_id_length.get())?;
        for (name, value, max) in [
            ("service", &handler.service, &limits.max_service_name_length),
            (
                "operation",
                &handler.operation,
                &limits.max_operation_name_length,
            ),
        ] {
            if value.is_empty() {
                return Err(ServiceError::invalid_argument(format!(
                    "{name} is required"
                )));
            }
            let (length, max) = (len(value.len()), max.value(namespace));
            if length > max {
                return Err(ServiceError::invalid_argument(format!(
                    "{name} exceeds length limit. Length={length} Limit={max}"
                )));
            }
        }
        let size = handler.source_context.as_ref().map_or(0, size::payload);
        let (size, max) = (len(size), limits.source_context_max_size.value(namespace));
        if size > max {
            return Err(ServiceError::invalid_argument(format!(
                "source_context exceeds size limit. Length={size} Limit={max}"
            )));
        }
        Ok(())
    }

    /// Checks that a callback to a component stays in the namespace of the request.
    async fn validate_internal(
        &self,
        namespace: &str,
        nexus: &callback::Nexus,
    ) -> Result<(), ServiceError> {
        let invalid = |message: String| Err(ServiceError::invalid_argument(message));
        let token = nexus.header.get(CALLBACK_TOKEN_HEADER);
        let Some(token) = token.filter(|token| !token.is_empty()) else {
            return invalid("missing internal callback token".into());
        };
        let component = match chasm::unpack_nexus_callback_token(token) {
            Ok(Ok(component)) => component,
            Ok(Err(e)) => {
                return invalid(format!(
                    "invalid internal callback component reference: {e}"
                ));
            }
            Err(e) => return invalid(format!("invalid internal callback token: {e}")),
        };
        if component.namespace_id.is_empty() || component.business_id.is_empty() {
            return invalid(
                "internal callback component reference requires namespace and business IDs".into(),
            );
        }
        if component.namespace_id != self.registry.by_name(namespace).await?.id() {
            return invalid("internal callback must target the same namespace".into());
        }
        Ok(())
    }
}

/// Go's `strings.ToLower`, which maps each character to exactly one.
fn to_lower(s: &str) -> String {
    s.chars()
        .map(|c| c.to_lowercase().next().unwrap_or(c))
        .collect()
}
