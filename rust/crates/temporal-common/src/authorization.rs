//! Who may call which API (`common/authorization`): a [`ClaimMapper`] turns credentials into
//! [`Claims`], and an [`Authorizer`] decides with them. [`Gate`] applies both to a request.

use std::{any::Any, collections::HashMap, ops::BitOr, sync::Arc, time::Instant};

use async_trait::async_trait;
use temporal_proto::temporal::api::{
    command::v1::command::Attributes, common::v1::Principal,
    workflowservice::v1::RespondWorkflowTaskCompletedRequest,
};
use tonic::metadata::MetadataMap;

use crate::{
    api::{self, Access, Scope},
    error::ServiceError,
    headers,
    log::tags as log_tags,
    metrics::{Handler, defs, tags},
};

mod jwt;
mod keys;

pub use jwt::JwtClaimMapper;
pub use keys::{KeyOptions, KeySet};

pub const DEFAULT_AUTH_HEADER: &str = "authorization";
pub const DEFAULT_AUTH_EXTRA_HEADER: &str = "authorization-extras";

const UNAUTHORIZED: &str = "Request unauthorized.";

/// A set of roles. Roles are ordered: administrators can do what writers can, and so on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Role(u8);

impl Role {
    pub const UNDEFINED: Self = Self(0);
    pub const WORKER: Self = Self(1);
    pub const READER: Self = Self(2);
    pub const WRITER: Self = Self(4);
    pub const ADMIN: Self = Self(8);
}

impl BitOr for Role {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// What is known about a caller.
#[derive(Clone, Debug, Default)]
pub struct Claims {
    pub subject: String,
    /// The role in all namespaces and for the cluster.
    pub system: Role,
    pub namespaces: HashMap<String, Role>,
    /// How the caller was authenticated, such as `jwt`.
    pub auth_type: String,
    /// Anything else that a claim mapper wants to tell an authorizer.
    pub extensions: Option<Arc<dyn Any + Send + Sync>>,
}

impl Claims {
    fn admin() -> Self {
        Self {
            system: Role::ADMIN,
            ..Default::default()
        }
    }
}

/// The credentials of a caller.
#[derive(Clone, Debug, Default)]
pub struct AuthInfo {
    /// The value of the authorization header.
    pub token: String,
    /// The DER encoding of the verified client certificate.
    pub client_certificate: Option<Vec<u8>>,
    /// The value of the header with additional data.
    pub extra_data: String,
    /// The audience that tokens must have; empty for any.
    pub audience: String,
}

pub trait ClaimMapper: Send + Sync {
    /// An error rejects the request.
    fn claims(&self, auth: &AuthInfo) -> Result<Claims, ServiceError>;

    /// Whether callers without a token and certificate have no claims, without asking this.
    fn auth_info_required(&self) -> bool {
        true
    }
}

/// Makes every caller an administrator.
pub struct NoopClaimMapper;

impl ClaimMapper for NoopClaimMapper {
    fn claims(&self, _: &AuthInfo) -> Result<Claims, ServiceError> {
        Ok(Claims::admin())
    }

    fn auth_info_required(&self) -> bool {
        false
    }
}

/// For the internal frontend, which only services can reach.
pub struct InternalClaimMapper;

impl ClaimMapper for InternalClaimMapper {
    fn claims(&self, _: &AuthInfo) -> Result<Claims, ServiceError> {
        Ok(Claims {
            subject: "internal".into(),
            auth_type: "temporal".into(),
            ..Claims::admin()
        })
    }

    fn auth_info_required(&self) -> bool {
        false
    }
}

/// What a caller wants to do.
#[derive(Clone, Copy)]
pub struct CallTarget<'a> {
    /// The full method name, such as
    /// `/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution`.
    pub api: &'a str,
    /// Empty if the call is not for a namespace.
    pub namespace: &'a str,
    pub nexus_endpoint: &'a str,
    /// The request message, if there is one.
    pub request: Option<&'a (dyn Any + Send + Sync)>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Decision {
    /// Services downstream learn who the principal is.
    Allow(Option<Principal>),
    /// Callers see the reason, which may be empty.
    Deny(String),
}

#[derive(Debug)]
pub enum AuthorizerError {
    /// A decision to deny a request with this error, which callers see.
    NotFound(ServiceError),
    /// The authorizer could not decide.
    Failed(ServiceError),
}

#[async_trait]
pub trait Authorizer: Send + Sync {
    async fn authorize(
        &self,
        claims: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<Decision, AuthorizerError>;
}

/// Allows everything.
pub struct NoopAuthorizer;

#[async_trait]
impl Authorizer for NoopAuthorizer {
    async fn authorize(
        &self,
        _: Option<&Claims>,
        _: &CallTarget<'_>,
    ) -> Result<Decision, AuthorizerError> {
        Ok(Decision::Allow(None))
    }
}

/// Compares the roles in the claims with what the API needs.
pub struct DefaultAuthorizer;

#[async_trait]
impl Authorizer for DefaultAuthorizer {
    async fn authorize(
        &self,
        claims: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<Decision, AuthorizerError> {
        Ok(decide(claims, target))
    }
}

fn decide(claims: Option<&Claims>, target: &CallTarget<'_>) -> Decision {
    if is_health_check(target.api) {
        return Decision::Allow(None);
    }
    let denied = Decision::Deny(String::new());
    let Some(claims) = claims else {
        return denied;
    };
    let metadata = api::metadata(target.api);
    let role = match metadata.scope {
        Scope::Cluster => claims.system,
        Scope::Namespace => {
            let role = claims.namespaces.get(target.namespace);
            claims.system | role.copied().unwrap_or_default()
        }
        Scope::Unknown => return denied,
    };
    let required = match metadata.access {
        Access::ReadOnly => Role::READER,
        Access::Write => Role::WRITER,
        Access::Admin | Access::Unknown => Role::ADMIN,
    };
    if role < required {
        return denied;
    }
    Decision::Allow(Some(Principal {
        r#type: claims.auth_type.clone(),
        name: claims.subject.clone(),
        ..Default::default()
    }))
}

/// APIs that everybody may call.
pub fn is_health_check(api: &str) -> bool {
    matches!(
        api,
        "/grpc.health.v1.Health/Check"
            | "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
    )
}

type Flag = Arc<dyn Fn() -> bool + Send + Sync>;
type NamespaceFlag = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Authorizes requests that arrive at the frontend.
pub struct Gate {
    pub claim_mapper: Arc<dyn ClaimMapper>,
    pub authorizer: Arc<dyn Authorizer>,
    pub metrics: Handler,
    /// Whether a namespace exists, and so may appear in metrics.
    pub namespace_exists: NamespaceFlag,
    pub audience: String,
    /// Empty for [`DEFAULT_AUTH_HEADER`].
    pub auth_header: String,
    /// Empty for [`DEFAULT_AUTH_EXTRA_HEADER`].
    pub auth_extra_header: String,
    /// `frontend.exposeAuthorizerErrors`
    pub expose_authorizer_errors: Flag,
    /// `system.enableCrossNamespaceCommands`
    pub enable_cross_namespace_commands: Flag,
    /// `frontend.enablePrincipalHeader`
    pub enable_principal_header: NamespaceFlag,
}

impl Gate {
    /// Authorizes a request and sets the principal headers in its metadata. Returns the claims
    /// of the caller, if any.
    pub async fn check(
        &self,
        metadata: &mut MetadataMap,
        client_certificate: Option<&[u8]>,
        target: &CallTarget<'_>,
    ) -> Result<Option<Claims>, ServiceError> {
        let claims = self
            .auth_info(metadata, client_certificate)
            .map(|auth| self.claims(&auth, target.api))
            .transpose()?;
        // Callers must not choose their principal.
        headers::strip_principal(metadata);
        let principal = self.authorize(claims.as_ref(), target).await?;
        if principal.is_some() && (self.enable_principal_header)(target.namespace) {
            headers::set_principal(metadata, principal.as_ref());
        }
        self.authorize_commands(claims.as_ref(), target).await?;
        Ok(claims)
    }

    /// The credentials in a request. `None` if there are none and the claim mapper needs some.
    pub fn auth_info(
        &self,
        metadata: &MetadataMap,
        client_certificate: Option<&[u8]>,
    ) -> Option<AuthInfo> {
        let header = |name: &str, default: &str| {
            let name = if name.is_empty() { default } else { name };
            headers::get(metadata, &name.to_ascii_lowercase())
        };
        let token = header(&self.auth_header, DEFAULT_AUTH_HEADER);
        let missing = token.is_empty() && client_certificate.is_none();
        if missing && self.claim_mapper.auth_info_required() {
            return None;
        }
        Some(AuthInfo {
            token,
            client_certificate: client_certificate.map(<[u8]>::to_vec),
            extra_data: header(&self.auth_extra_header, DEFAULT_AUTH_EXTRA_HEADER),
            audience: self.audience.clone(),
        })
    }

    pub fn claims(&self, auth: &AuthInfo, api: &str) -> Result<Claims, ServiceError> {
        self.claim_mapper.claims(auth).map_err(|e| {
            tracing::error!({ log_tags::ERROR } = %e, { log_tags::NEXUS_STAGE } = api::nexus_stage(api), "Authorization error");
            unauthorized("")
        })
    }

    /// Asks the authorizer. Callers only learn details that it wants them to know.
    pub async fn authorize(
        &self,
        claims: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<Option<Principal>, ServiceError> {
        // This runs before the namespace is validated.
        let known = !target.namespace.is_empty() && (self.namespace_exists)(target.namespace);
        let namespace = if known {
            tags::namespace(target.namespace)
        } else {
            tags::namespace_unknown()
        };
        let metrics = self
            .metrics
            .with_tags(&[tags::operation(defs::names::AUTHORIZATION_SCOPE), namespace]);

        let start = Instant::now();
        let result = self.authorizer.authorize(claims, target).await;
        defs::SERVICE_AUTHORIZATION_LATENCY
            .with(&metrics)
            .record(start.elapsed().into());
        match result {
            Ok(Decision::Allow(principal)) => Ok(principal),
            Ok(Decision::Deny(reason)) => {
                defs::SERVICE_ERR_UNAUTHORIZED_COUNTER
                    .with(&metrics)
                    .record(1);
                Err(unauthorized(reason))
            }
            Err(AuthorizerError::NotFound(e)) => {
                defs::SERVICE_ERR_UNAUTHORIZED_COUNTER
                    .with(&metrics)
                    .record(1);
                Err(e)
            }
            Err(AuthorizerError::Failed(e)) => {
                defs::SERVICE_ERR_AUTHORIZE_FAILED_COUNTER
                    .with(&metrics)
                    .record(1);
                tracing::error!({ log_tags::ERROR } = %e, { log_tags::NEXUS_STAGE } = api::nexus_stage(target.api), "Authorization error");
                Err(if (self.expose_authorizer_errors)() {
                    e
                } else {
                    unauthorized("")
                })
            }
        }
    }

    /// Workflows can act on other namespaces with commands, for which the worker needs the same
    /// permission as for calling the API.
    // The namespaces of commands are deprecated, but servers still honour them.
    #[allow(deprecated)]
    async fn authorize_commands(
        &self,
        claims: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<(), ServiceError> {
        let request = target
            .request
            .and_then(|request| request.downcast_ref::<RespondWorkflowTaskCompletedRequest>());
        let Some(request) = request.filter(|_| (self.enable_cross_namespace_commands)()) else {
            return Ok(());
        };
        let mut checked = Vec::new();
        for command in &request.commands {
            let (namespace, method) = match &command.attributes {
                Some(Attributes::SignalExternalWorkflowExecutionCommandAttributes(a)) => {
                    (&*a.namespace, "SignalWorkflowExecution")
                }
                Some(Attributes::StartChildWorkflowExecutionCommandAttributes(a)) => {
                    (&*a.namespace, "StartWorkflowExecution")
                }
                Some(Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(a)) => {
                    (&*a.namespace, "RequestCancelWorkflowExecution")
                }
                _ => continue,
            };
            if namespace.is_empty()
                || namespace == target.namespace
                || checked.contains(&(namespace, method))
            {
                continue;
            }
            let api = format!("{}{method}", api::WORKFLOW_SERVICE);
            let target = CallTarget {
                api: &api,
                namespace,
                nexus_endpoint: "",
                request: target.request,
            };
            self.authorize(claims, &target).await?;
            checked.push((namespace, method));
        }
        Ok(())
    }
}

fn unauthorized(reason: impl Into<String>) -> ServiceError {
    ServiceError::permission_denied(UNAUTHORIZED, reason)
}

#[cfg(test)]
mod tests;
