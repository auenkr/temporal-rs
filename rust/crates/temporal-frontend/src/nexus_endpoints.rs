//! The Nexus endpoint methods of OperatorService (`service/frontend/nexus_endpoint_client.go`).
//!
//! Matching owns the table and makes all changes. Reads go to the database, so that they see earlier
//! writes.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use async_trait::async_trait;
use prost::Message as _;
use temporal_common::{
    clock::hybrid,
    error::{ErrorKind, ServiceError},
    go::strconv::quote,
    tqid,
};
use temporal_dynamicconfig::{Collection, Global, Namespace, Property, keys};
use temporal_namespace::Registry;
use temporal_nexus::url::Url;
use temporal_persistence::{
    PersistenceError,
    manager::nexus_endpoint::{ListNexusEndpointsResponse as Page, NexusEndpointEntry as Row},
    time,
    types::ListNexusEndpointsRequest as PageRequest,
};
use temporal_proto::temporal::{
    api::{
        nexus::v1::{
            Endpoint, EndpointSpec, EndpointTarget,
            endpoint_target::{self, Variant},
        },
        operatorservice::v1::*,
    },
    server::api::{
        matchingservice::v1::{self as matching, matching_service_server::MatchingService},
        persistence::v1::{
            NexusEndpointEntry, NexusEndpointSpec, NexusEndpointTarget,
            nexus_endpoint_target::{self, Variant as StoredVariant},
        },
    },
};
use tonic::{Request, Status};

use crate::{errors::parse_uuid, workflow_handler::Context};

const NAME_PATTERN: &str = r"^[a-zA-Z][a-zA-Z0-9\-]*[a-zA-Z0-9]$";
const LIST_ERROR: &str = "error listing Nexus endpoints";

/// Reads the table of endpoints.
#[async_trait]
pub trait Endpoints: Send + Sync {
    async fn get(&self, id: &str) -> Result<Row, PersistenceError>;

    async fn list(&self, request: &PageRequest) -> Result<Page, PersistenceError>;
}

pub struct NexusEndpoints {
    registry: Arc<Registry>,
    matching: Arc<dyn MatchingService>,
    endpoints: Arc<dyn Endpoints>,
    max_name_length: Property<i64, Global>,
    max_task_queue_length: Property<i64, Global>,
    max_description_size: Property<i64, Namespace>,
    max_url_length: Property<i64, Global>,
    default_page_size: Property<i64, Global>,
    max_page_size: Property<i64, Global>,
}

/// The pattern matches as a whole, so there is no need for a regular expression.
fn matches_pattern(name: &str) -> bool {
    let bytes = name.as_bytes();
    let [first, middle @ .., last] = bytes else {
        return false;
    };
    first.is_ascii_alphabetic()
        && last.is_ascii_alphanumeric()
        && middle.iter().all(|c| c.is_ascii_alphanumeric() || *c == b'-')
}

/// `rpc.RequestIssues`
fn check(issues: Vec<String>) -> Result<(), ServiceError> {
    if issues.is_empty() {
        return Ok(());
    }
    Err(ServiceError::invalid_argument(issues.join(", ")))
}

fn id_issues(id: &str) -> Vec<String> {
    if id.is_empty() {
        return vec!["endpoint ID not set".into()];
    }
    let problem = parse_uuid(id).err();
    let problem = problem.map(|e| format!("malformed endpoint ID: {}", quote(&e)));
    problem.into_iter().collect()
}

/// `transformServiceError`
fn hide(error: ServiceError, message: &str) -> ServiceError {
    if matches!(error.kind(), ErrorKind::NotFound(_)) {
        return error;
    }
    tracing::error!(%error, "{message}");
    ServiceError::internal(message)
}

fn entry(row: Row) -> NexusEndpointEntry {
    NexusEndpointEntry {
        version: row.version,
        id: row.id,
        endpoint: Some(row.endpoint.into_message()),
    }
}

impl NexusEndpoints {
    pub fn new(
        config: &Arc<Collection>,
        registry: Arc<Registry>,
        matching: Arc<dyn MatchingService>,
        endpoints: Arc<dyn Endpoints>,
    ) -> Self {
        Self {
            registry,
            matching,
            endpoints,
            max_name_length: keys::NEXUS_ENDPOINT_NAME_MAX_LENGTH.get(config),
            max_task_queue_length: keys::MAX_ID_LENGTH_LIMIT.get(config),
            max_description_size: keys::NEXUS_ENDPOINT_DESCRIPTION_MAX_SIZE.get(config),
            max_url_length: keys::NEXUS_ENDPOINT_EXTERNAL_URL_MAX_LENGTH.get(config),
            default_page_size: keys::NEXUS_ENDPOINT_LIST_DEFAULT_PAGE_SIZE.get(config),
            max_page_size: keys::NEXUS_ENDPOINT_LIST_MAX_PAGE_SIZE.get(config),
        }
    }

    fn name_issues(&self, name: &str) -> Vec<String> {
        if name.is_empty() {
            return vec!["endpoint name not set".into()];
        }
        let mut issues = Vec::new();
        let max = self.max_name_length.get();
        if name.len() as i64 > max {
            issues.push(format!("endpoint name exceeds length limit of {max}"));
        }
        if !matches_pattern(name) {
            issues.push(format!(
                "endpoint name must match the regex: {}",
                quote(NAME_PATTERN)
            ));
        }
        issues
    }

    fn url_issue(&self, url: &str) -> Option<String> {
        let max = self.max_url_length.get();
        if url.is_empty() {
            return Some("empty target URL".into());
        }
        if url.len() as i64 > max {
            return Some(format!("target URL length exceeds limit of {max}"));
        }
        match Url::parse(url) {
            Err(e) => Some(format!("invalid target URL: {e}")),
            Ok(url) if url.scheme != "http" && url.scheme != "https" => Some(format!(
                "invalid target URL scheme: {}, expected http or https",
                quote(&url.scheme)
            )),
            Ok(_) => None,
        }
    }

    async fn validate(&self, spec: &EndpointSpec) -> Result<(), ServiceError> {
        let mut issues = self.name_issues(&spec.name);
        let target = spec.target.as_ref();
        match target.and_then(|target| target.variant.as_ref()) {
            None => {
                issues.push("empty target variant".into());
                return check(issues);
            }
            Some(Variant::Worker(worker)) => {
                if worker.namespace.is_empty() {
                    issues.push("target namespace not set".into());
                } else if let Err(e) = self.registry.by_name(&worker.namespace).await {
                    return Err(ServiceError::failed_precondition(format!(
                        "could not verify namespace referenced by target exists: {}",
                        e.message()
                    )));
                }
                let max = self.max_task_queue_length.get();
                if let Err(e) = tqid::validate(&worker.task_queue, max) {
                    issues.push(format!("invalid target task queue: {}", quote(e.message())));
                }
            }
            Some(Variant::External(external)) => issues.extend(self.url_issue(&external.url)),
        }
        // Endpoints belong to no namespace.
        let max = self.max_description_size.value("");
        let size = spec.description.as_ref().map_or(0, |d| d.encoded_len());
        if size as i64 > max {
            issues.push(format!("description size exceeds limit of {max}"));
        }
        check(issues)
    }

    /// Checks a specification and replaces the name of its namespace.
    async fn to_stored(
        &self,
        spec: Option<EndpointSpec>,
    ) -> Result<NexusEndpointSpec, ServiceError> {
        let spec = spec.unwrap_or_default();
        self.validate(&spec).await?;
        let variant = match spec.target.and_then(|target| target.variant) {
            Some(Variant::External(external)) => {
                StoredVariant::External(nexus_endpoint_target::External { url: external.url })
            }
            Some(Variant::Worker(worker)) => {
                let namespace = self.registry.by_name(&worker.namespace).await;
                let namespace = namespace.map_err(|e| hide(e, "internal error"))?;
                StoredVariant::Worker(nexus_endpoint_target::Worker {
                    namespace_id: namespace.id().to_owned(),
                    task_queue: worker.task_queue,
                })
            }
            None => {
                return Err(ServiceError::invalid_argument(
                    "unknown endpoint target variant",
                ));
            }
        };
        Ok(NexusEndpointSpec {
            name: spec.name,
            description: spec.description,
            target: Some(NexusEndpointTarget {
                variant: Some(variant),
            }),
        })
    }

    /// `endpointPersistedEntryToExternalAPI`
    async fn to_public(&self, entry: Option<NexusEndpointEntry>) -> Result<Endpoint, ServiceError> {
        let entry = entry.unwrap_or_default();
        let stored = entry.endpoint.unwrap_or_default();
        let spec = stored
            .spec
            .ok_or_else(|| ServiceError::internal("empty endpoint spec"))?;
        let variant = match spec.target.and_then(|target| target.variant) {
            None => None,
            Some(StoredVariant::External(external)) => {
                Some(Variant::External(endpoint_target::External {
                    url: external.url,
                }))
            }
            Some(StoredVariant::Worker(worker)) => {
                let namespace = self.registry.by_id(&worker.namespace_id).await?;
                Some(Variant::Worker(endpoint_target::Worker {
                    namespace: namespace.name().to_owned(),
                    task_queue: worker.task_queue,
                }))
            }
        };
        // Set only if there were modifications, which the UI relies on.
        let modified =
            (entry.version > 1).then(|| time::to_proto(hybrid::utc(stored.clock.as_ref())));
        Ok(Endpoint {
            version: entry.version,
            url_prefix: format!("/nexus/endpoints/{}/services", entry.id),
            id: entry.id,
            spec: Some(EndpointSpec {
                name: spec.name,
                description: spec.description,
                target: variant.map(|variant| EndpointTarget {
                    variant: Some(variant),
                }),
            }),
            created_time: stored.created_time,
            last_modified_time: modified,
        })
    }

    pub(crate) async fn create(
        &self,
        request: Request<CreateNexusEndpointRequest>,
    ) -> Result<CreateNexusEndpointResponse, Status> {
        let (context, request) = Context::split(request);
        let request = matching::CreateNexusEndpointRequest {
            spec: Some(self.to_stored(request.spec).await?),
        };
        let response = self
            .matching
            .create_nexus_endpoint(context.call(request))
            .await?;
        Ok(CreateNexusEndpointResponse {
            endpoint: Some(self.to_public(response.into_inner().entry).await?),
        })
    }

    pub(crate) async fn update(
        &self,
        request: Request<UpdateNexusEndpointRequest>,
    ) -> Result<UpdateNexusEndpointResponse, Status> {
        let (context, request) = Context::split(request);
        let request = matching::UpdateNexusEndpointRequest {
            spec: Some(self.to_stored(request.spec).await?),
            id: request.id,
            version: request.version,
        };
        let response = self
            .matching
            .update_nexus_endpoint(context.call(request))
            .await?;
        let endpoint = self.to_public(response.into_inner().entry).await;
        Ok(UpdateNexusEndpointResponse {
            endpoint: Some(endpoint.map_err(|e| hide(e, "internal error"))?),
        })
    }

    pub(crate) async fn delete(
        &self,
        request: Request<DeleteNexusEndpointRequest>,
    ) -> Result<DeleteNexusEndpointResponse, Status> {
        let (context, request) = Context::split(request);
        let mut issues = id_issues(&request.id);
        if request.version <= 0 {
            issues.push("endpoint version is non-positive".into());
        }
        check(issues)?;
        // Matching gets no version, as in Go.
        let request = matching::DeleteNexusEndpointRequest { id: request.id };
        self.matching
            .delete_nexus_endpoint(context.call(request))
            .await?;
        Ok(DeleteNexusEndpointResponse::default())
    }

    pub(crate) async fn get(
        &self,
        request: Request<GetNexusEndpointRequest>,
    ) -> Result<GetNexusEndpointResponse, Status> {
        let id = request.into_inner().id;
        check(id_issues(&id))?;
        let message = format!("error looking up Nexus endpoint with ID `{id}`");
        let row = self.endpoints.get(&id).await;
        let row = row.map_err(|e| hide(e.into(), &message))?;
        let endpoint = self.to_public(Some(entry(row))).await;
        Ok(GetNexusEndpointResponse {
            endpoint: Some(endpoint.map_err(|e| hide(e, &message))?),
        })
    }

    async fn page(&self, page_size: i32, next_page_token: Vec<u8>) -> Result<Page, ServiceError> {
        let request = PageRequest {
            last_known_table_version: 0,
            next_page_token,
            page_size,
        };
        self.endpoints.list(&request).await.map_err(|error| {
            tracing::error!(%error, page_size, "error listing Nexus endpoints from persistence");
            ServiceError::internal(LIST_ERROR)
        })
    }

    async fn listed(&self, row: Row) -> Result<Endpoint, ServiceError> {
        let endpoint = self.to_public(Some(entry(row))).await;
        endpoint.map_err(|e| hide(e, LIST_ERROR))
    }

    pub(crate) async fn list(
        &self,
        request: Request<ListNexusEndpointsRequest>,
    ) -> Result<ListNexusEndpointsResponse, Status> {
        let request = request.into_inner();
        let default = self.default_page_size.get() as i32;
        if !request.name.is_empty() {
            return Ok(self.find(&request.name, default).await?);
        }
        let max = self.max_page_size.get();
        let page_size = match request.page_size {
            0 => default,
            size if size < 0 => {
                return Err(ServiceError::invalid_argument("page_size is negative").into());
            }
            size if i64::from(size) > max => {
                return Err(ServiceError::invalid_argument(format!(
                    "page_size exceeds limit of {max}"
                ))
                .into());
            }
            size => size,
        };
        let page = self.page(page_size, request.next_page_token).await?;
        let mut endpoints = Vec::with_capacity(page.entries.len());
        for row in page.entries {
            endpoints.push(self.listed(row).await?);
        }
        Ok(ListNexusEndpointsResponse {
            next_page_token: page.next_page_token,
            endpoints,
        })
    }

    /// `listAndFilterByName`
    async fn find(
        &self,
        name: &str,
        page_size: i32,
    ) -> Result<ListNexusEndpointsResponse, ServiceError> {
        let mut token = Vec::new();
        loop {
            let page = self.page(page_size, token).await?;
            let mut rows = page.entries.into_iter();
            let row = rows.find(|row| row.endpoint.spec.as_ref().is_some_and(|s| s.name == name));
            if let Some(row) = row {
                return Ok(ListNexusEndpointsResponse {
                    endpoints: vec![self.listed(row).await?],
                    ..Default::default()
                });
            }
            token = page.next_page_token;
            if token.is_empty() {
                return Ok(ListNexusEndpointsResponse::default());
            }
        }
    }
}
