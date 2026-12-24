use std::sync::atomic::{AtomicBool, Ordering};

use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use temporal_proto::temporal::api::command::v1::{
    Command, SignalExternalWorkflowExecutionCommandAttributes,
};
use tonic::Code;

use super::*;
use crate::metrics::Capture;

const START: &str = "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution";
const LIST: &str = "/temporal.api.workflowservice.v1.WorkflowService/ListNamespaces";
const COMPLETE: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted";

fn target<'a>(api: &'a str, namespace: &'a str) -> CallTarget<'a> {
    CallTarget {
        api,
        namespace,
        nexus_endpoint: "",
        request: None,
    }
}

/// Signs tokens, and knows the key set to check them with.
struct Signer(EcdsaKeyPair);

impl Signer {
    fn new() -> Self {
        Self(EcdsaKeyPair::generate(&ECDSA_P256_SHA256_FIXED_SIGNING).unwrap())
    }

    fn keys(&self) -> KeySet {
        let point = self.0.public_key().as_ref();
        let encode = |bytes| URL_SAFE_NO_PAD.encode(bytes);
        let set = json!({"keys": [{
            "kty": "EC", "crv": "P-256", "kid": "key",
            "x": encode(&point[1..33]), "y": encode(&point[33..]),
        }]});
        KeySet::from_json(set.to_string().as_bytes())
    }

    fn token(&self, header: Value, claims: Value) -> String {
        let encode = |value: Value| URL_SAFE_NO_PAD.encode(value.to_string());
        let message = format!("{}.{}", encode(header), encode(claims));
        let signature = self
            .0
            .sign(&SystemRandom::new(), message.as_bytes())
            .unwrap();
        format!("Bearer {message}.{}", URL_SAFE_NO_PAD.encode(signature))
    }
}

fn gate(claim_mapper: impl ClaimMapper + 'static, metrics: &Arc<Capture>) -> Gate {
    Gate {
        claim_mapper: Arc::new(claim_mapper),
        authorizer: Arc::new(DefaultAuthorizer),
        metrics: metrics.handler(),
        namespace_exists: Arc::new(|namespace| namespace == "ns"),
        audience: String::new(),
        auth_header: String::new(),
        auth_extra_header: String::new(),
        expose_authorizer_errors: Arc::new(|| false),
        enable_cross_namespace_commands: Arc::new(|| true),
        enable_principal_header: Arc::new(|_| true),
    }
}

fn with_token(token: &str) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    headers::set(&mut metadata, DEFAULT_AUTH_HEADER, token);
    headers::set(&mut metadata, headers::PRINCIPAL_NAME, "spoofed");
    metadata
}

#[test]
fn tokens() {
    let signer = Signer::new();
    let mapper = JwtClaimMapper::new(signer.keys(), "", "");
    let header = json!({"alg": "ES256", "kid": "key"});
    let claims = json!({"sub": "me", "aud": "here", "permissions": ["ns:write"]});
    let map = |token: String, audience: &str| {
        mapper.claims(&AuthInfo {
            token,
            audience: audience.into(),
            ..Default::default()
        })
    };

    let token = signer.token(header.clone(), claims.clone());
    let mapped = map(token.clone(), "here").unwrap();
    assert_eq!((&*mapped.subject, &*mapped.auth_type), ("me", "jwt"));
    assert_eq!(mapped.namespaces["ns"], Role::WRITER);
    assert!(map(token.clone(), "there").is_err());
    assert_eq!(map(String::new(), "").unwrap().subject, "");

    let other = Signer::new().token(header.clone(), claims.clone());
    for invalid in [
        other,
        token.replace("Bearer", "Basic"),
        token.replace("Bearer ", ""),
        format!("{token}."),
        signer.token(json!({"alg": "ES256"}), claims.clone()),
        signer.token(json!({"alg": "none", "kid": "key"}), claims.clone()),
        signer.token(json!({"alg": "ES256", "kid": "other"}), claims),
        signer.token(header.clone(), json!({"sub": 1})),
        signer.token(header, json!({"sub": "me", "exp": 1})),
    ] {
        let error = map(invalid.clone(), "").unwrap_err();
        assert_eq!(error.code(), Code::PermissionDenied, "{invalid}");
    }
}

#[test]
fn default_decisions() {
    let claims = Claims {
        subject: "me".into(),
        auth_type: "jwt".into(),
        system: Role::READER,
        namespaces: HashMap::from([("ns".to_owned(), Role::WRITER)]),
        extensions: None,
    };
    let allowed = |claims: Option<&Claims>, api: &str, namespace: &str| {
        matches!(decide(claims, &target(api, namespace)), Decision::Allow(_))
    };
    assert!(allowed(Some(&claims), START, "ns"));
    assert!(!allowed(Some(&claims), START, "other"));
    assert!(allowed(Some(&claims), LIST, ""));
    assert!(!allowed(None, LIST, ""));
    assert!(!allowed(Some(&Claims::admin()), "/other/Method", "ns"));
    assert!(allowed(None, "/grpc.health.v1.Health/Check", ""));
    assert_eq!(
        decide(Some(&claims), &target(START, "ns")),
        Decision::Allow(Some(Principal {
            r#type: "jwt".into(),
            name: "me".into(),
            ..Default::default()
        }))
    );
}

#[tokio::test]
async fn requests() {
    let signer = Signer::new();
    let metrics = Arc::<Capture>::default();
    let gate = gate(JwtClaimMapper::new(signer.keys(), "", ""), &metrics);
    let header = json!({"alg": "ES256", "kid": "key"});
    let token = signer.token(header, json!({"sub": "me", "permissions": ["ns:write"]}));

    let mut metadata = with_token(&token);
    let claims = gate.check(&mut metadata, None, &target(START, "ns")).await;
    assert_eq!(claims.unwrap().unwrap().subject, "me");
    assert_eq!(headers::get(&metadata, headers::PRINCIPAL_NAME), "me");

    let error = gate
        .check(&mut with_token("Bearer x"), None, &target(START, "ns"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::PermissionDenied);
    assert_eq!(error.to_string(), UNAUTHORIZED);

    // Without credentials there are no claims.
    let mut metadata = with_token("");
    let result = gate.check(&mut metadata, None, &target(LIST, "")).await;
    assert!(result.is_err());
    assert!(metadata.get(headers::PRINCIPAL_NAME).is_none());

    let denied = metrics.named("service_errors_unauthorized");
    assert_eq!(denied.len(), 1);
    assert_eq!(denied[0].tags["namespace"], "_unknown_");
    assert_eq!(denied[0].tags["operation"], "Authorization");
}

#[tokio::test]
#[allow(deprecated)]
async fn commands_for_other_namespaces() {
    let signer = Signer::new();
    let metrics = Arc::<Capture>::default();
    let mut gate = gate(JwtClaimMapper::new(signer.keys(), "", ""), &metrics);
    let enabled = Arc::new(AtomicBool::new(true));
    let flag = enabled.clone();
    gate.enable_cross_namespace_commands = Arc::new(move || flag.load(Ordering::Relaxed));
    let header = json!({"alg": "ES256", "kid": "key"});
    let permissions = json!({"sub": "me", "permissions": ["ns:write", "friend:write"]});
    let token = signer.token(header, permissions);

    let complete = async |namespace: &str| {
        let attributes = SignalExternalWorkflowExecutionCommandAttributes {
            namespace: namespace.into(),
            ..Default::default()
        };
        let request = RespondWorkflowTaskCompletedRequest {
            commands: vec![Command {
                attributes: Some(
                    Attributes::SignalExternalWorkflowExecutionCommandAttributes(attributes),
                ),
                ..Default::default()
            }],
            ..Default::default()
        };
        let target = CallTarget {
            request: Some(&request),
            ..target(COMPLETE, "ns")
        };
        gate.check(&mut with_token(&token), None, &target)
            .await
            .is_ok()
    };
    assert!(complete("friend").await && complete("").await);
    assert!(!complete("stranger").await);
    enabled.store(false, Ordering::Relaxed);
    assert!(complete("stranger").await);
}

#[test]
fn namespace_batch_and_operator_permissions() {
    for (service, method, minimum) in [
        (
            "workflowservice.v1.WorkflowService",
            "UpdateNamespace",
            Role::ADMIN,
        ),
        (
            "workflowservice.v1.WorkflowService",
            "StartBatchOperation",
            Role::WRITER,
        ),
        (
            "workflowservice.v1.WorkflowService",
            "StopBatchOperation",
            Role::WRITER,
        ),
        (
            "workflowservice.v1.WorkflowService",
            "ListBatchOperations",
            Role::READER,
        ),
        (
            "workflowservice.v1.WorkflowService",
            "DescribeBatchOperation",
            Role::READER,
        ),
        (
            "operatorservice.v1.OperatorService",
            "AddSearchAttributes",
            Role::ADMIN,
        ),
        (
            "operatorservice.v1.OperatorService",
            "RemoveSearchAttributes",
            Role::ADMIN,
        ),
        (
            "operatorservice.v1.OperatorService",
            "ListSearchAttributes",
            Role::READER,
        ),
    ] {
        let api = format!("/temporal.api.{service}/{method}");
        for role in [Role::READER, Role::WRITER, Role::ADMIN] {
            let claims = Claims {
                namespaces: [("ns".to_owned(), role)].into(),
                ..Default::default()
            };
            assert_eq!(
                matches!(
                    decide(Some(&claims), &target(&api, "ns")),
                    Decision::Allow(_)
                ),
                role >= minimum,
                "{method}: {role:?}"
            );
            assert!(matches!(
                decide(Some(&claims), &target(&api, "other")),
                Decision::Deny(_)
            ));
        }
    }
}
