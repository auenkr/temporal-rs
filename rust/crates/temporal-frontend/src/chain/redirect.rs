//! Sends requests to the cluster in which their namespace is active
//! (`common/rpc/interceptor/{redirection,dc_redirection_policy}.go`).

use std::sync::Arc;

use temporal_common::{
    api,
    error::{ErrorKind, ServiceError},
    go::strconv::parse_bool,
    headers,
    metrics::{
        Handler,
        defs::{
            CLIENT_DUPLICATED_REDIRECTS, CLIENT_REDIRECTION_FAILURES, CLIENT_REDIRECTION_LATENCY,
            CLIENT_REDIRECTION_REQUESTS, names::DC_REDIRECTION_ROLE_TAG_VALUE,
        },
        tags,
    },
};
use temporal_dynamicconfig::{Collection, Namespace as PerNamespace, Property, keys};
use temporal_namespace::Namespace;
use tonic::{
    metadata::{AsciiMetadataValue, MetadataMap},
    transport::Channel,
};

use super::{Call, Chain, Invoke, Reply, telemetry::type_name};
use crate::{
    redirection::{API_HEADER, CONTEXT_HEADER, SOURCE_CELL_HEADER, is_global, is_selected},
    request::ApiRequest,
};

/// Connections to the frontends of other clusters.
pub trait RemoteFrontends: Send + Sync {
    fn channel(&self, cluster: &str) -> Result<Channel, ServiceError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Off,
    Selected,
    All,
}

pub(super) struct Policy {
    mode: Mode,
    current: String,
    enabled: Property<bool, PerNamespace>,
    only_selected: Property<bool, PerNamespace>,
}

/// Where a request goes first.
#[derive(Debug, PartialEq, Eq)]
struct Target {
    cluster: String,
    /// Whether to follow an error that says that the namespace is active elsewhere.
    follow: bool,
}

impl Policy {
    /// `name` is `dcRedirectionPolicy.policy` in the configuration.
    pub fn new(name: &str, current: &str, config: &Arc<Collection>) -> Result<Self, String> {
        let mode = match name {
            "" | "noop" => Mode::Off,
            "selected-apis-forwarding" => Mode::Selected,
            "all-apis-forwarding" => Mode::All,
            _ => return Err(format!("Unknown DC redirection policy {name}")),
        };
        Ok(Self {
            mode,
            current: current.to_owned(),
            enabled: keys::ENABLE_NAMESPACE_NOT_ACTIVE_AUTO_FORWARDING.get(config),
            only_selected: keys::FORCE_NAMESPACE_SELECTED_API_AUTO_FORWARDING.get(config),
        })
    }

    fn target(&self, method: &str, namespace: &Namespace) -> Target {
        let forwards = self.mode != Mode::Off
            && namespace.is_global()
            && self.enabled.value(namespace.name())
            && (is_selected(method)
                || (self.mode == Mode::All && !self.only_selected.value(namespace.name())));
        let cluster = if forwards {
            namespace.active_cluster_name()
        } else {
            &self.current
        };
        Target {
            cluster: cluster.to_owned(),
            follow: forwards,
        }
    }
}

/// Clients can turn redirection off.
fn wanted(metadata: &MetadataMap) -> bool {
    parse_bool(&headers::get(metadata, CONTEXT_HEADER)).unwrap_or(true)
}

impl Chain {
    pub(super) async fn redirect(
        &self,
        call: &Call,
        request: &dyn ApiRequest,
        target: &dyn Invoke,
    ) -> Result<Reply, ServiceError> {
        if !is_global(call.method) || !wanted(&call.metadata) {
            return self.serve(call, request, target).await;
        }
        let name = call.namespace.clone()?;
        let metrics = self.metrics.with_tags(&[
            tags::operation(&format!(
                "DCRedirection{}",
                api::method_name(call.method)
            )),
            tags::service_role(DC_REDIRECTION_ROLE_TAG_VALUE),
        ]);
        let start = tokio::time::Instant::now();
        self.count_duplicate(call, &name, &metrics).await;

        let mut goal = Target {
            cluster: self.policy.current.clone(),
            follow: false,
        };
        if self.policy.mode != Mode::Off {
            goal = self
                .policy
                .target(call.method, &*self.namespaces.registry.by_name(&name).await?);
        }
        let mut result = self.send(call, request, target, &goal.cluster).await;
        if goal.follow
            && let Err(error) = &result
            && let ErrorKind::NamespaceNotActive(detail) = error.kind()
        {
            goal.cluster.clone_from(&detail.active_cluster);
            result = self.send(call, request, target, &goal.cluster).await;
        }

        if goal.cluster != self.policy.current {
            let metrics = metrics.with_tags(&[tags::target_cluster(&goal.cluster)]);
            CLIENT_REDIRECTION_LATENCY
                .with(&metrics)
                .record(start.elapsed().into());
            let metrics = metrics.with_tags(&[tags::namespace(&name)]);
            CLIENT_REDIRECTION_REQUESTS.with(&metrics).record(1);
            if let Err(error) = &result {
                CLIENT_REDIRECTION_FAILURES
                    .with(&metrics)
                    .record_with(1, &[tags::service_error_type(&type_name(error))]);
            }
        }
        result
    }

    async fn send(
        &self,
        call: &Call,
        request: &dyn ApiRequest,
        target: &dyn Invoke,
        cluster: &str,
    ) -> Result<Reply, ServiceError> {
        if cluster == self.policy.current {
            return self.serve(call, request, target).await;
        }
        let channel = self.remote.channel(cluster)?;
        let mut metadata = MetadataMap::new();
        headers::propagate(&call.metadata, &mut metadata);
        metadata.insert(API_HEADER, AsciiMetadataValue::from_static("true"));
        headers::set(&mut metadata, SOURCE_CELL_HEADER, &self.policy.current);
        target
            .remote(channel, call.method, request, metadata, call.remaining())
            .await
    }

    /// Counts requests that another cluster sent here although the namespace is not active here.
    async fn count_duplicate(&self, call: &Call, name: &str, metrics: &Handler) {
        let source = headers::get(&call.metadata, SOURCE_CELL_HEADER);
        let current = &self.policy.current;
        if source.is_empty() || source == *current {
            return;
        }
        let Ok(namespace) = self.namespaces.registry.by_name(name).await else {
            return;
        };
        if !namespace.is_active_in(current) {
            CLIENT_DUPLICATED_REDIRECTS.with(metrics).record_with(
                1,
                &[
                    tags::namespace(namespace.name()),
                    tags::source_cluster(&source),
                ],
            );
        }
    }
}

#[cfg(test)]
mod tests;
