//! Compares the validators with the pinned Go server on generated requests. Needs the output of
//! `reference/`, see `.github/workflows/validation.yml`.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use base64::{Engine, prelude::BASE64_STANDARD};
use prost::Message;
use serde::Deserialize;
use temporal_common::{
    error::ServiceError,
    go::{Duration, Value},
    metrics::Handler,
};
use temporal_dynamicconfig::{
    Collection, ConstrainedValue, Constraints, Property, StaticClient, Values,
    converters::{self, AddressMatchRules, CallbackKind},
};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord, Registry};
use temporal_nexus::url::Url;
use temporal_proto::temporal::{
    api::{
        common::v1::TimeSkippingConfig,
        workflowservice::v1::SignalWithStartWorkflowExecutionRequest,
    },
    server::api::persistence::v1::{
        NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
    },
};
use temporal_searchattribute::NoopMapper;
use temporal_validation::{
    callbacks, links, search_attributes::testing::translator, time_skipping,
    workflow::RequestValidator,
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Rule {
    pattern: String,
    allow_insecure: bool,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Failure {
    code: i32,
    message: String,
}

/// See `testCase` in the reference program.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Case {
    kind: String,
    namespace: String,
    #[serde(rename = "URL")]
    url: String,
    host: String,
    text: String,
    parse_error: String,
    rules: Vec<Rule>,
    limits: Vec<i64>,
    reject: bool,
    kinds: Vec<String>,
    links: Vec<String>,
    callbacks: Vec<String>,
    before: String,
    after: Vec<String>,
    dropped: String,
    error: Option<Failure>,
    additions: Option<Failure>,
}

fn bytes(encoded: &str) -> Vec<u8> {
    BASE64_STANDARD.decode(encoded).unwrap()
}

fn message<M: Message + Default>(encoded: &str) -> M {
    M::decode(bytes(encoded).as_slice()).unwrap()
}

fn messages<M: Message + Default>(encoded: &[String]) -> Vec<M> {
    encoded.iter().map(|m| message(m)).collect()
}

fn failure(result: Result<(), ServiceError>) -> Option<Failure> {
    result.err().map(|e| Failure {
        code: e.code() as i32,
        message: e.message().to_owned(),
    })
}

fn rules(rules: &[Rule]) -> AddressMatchRules {
    let rules = rules.iter().map(|rule| {
        let entry = [
            ("Pattern".to_owned(), Value::from(rule.pattern.as_str())),
            ("AllowInsecure".to_owned(), Value::from(rule.allow_insecure)),
        ];
        Value::Map(entry.into())
    });
    converters::allowed_addresses(&Value::List(rules.collect())).unwrap()
}

/// Has only the namespace `ns` with the ID `ns-id`.
struct Store;

#[async_trait]
impl NamespacePersistence for Store {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        if lookup != Lookup::Name("ns") {
            let (Lookup::Id(key) | Lookup::Name(key)) = lookup;
            return Err(ServiceError::namespace_not_found(key));
        }
        Ok(NamespaceRecord {
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: "ns-id".into(),
                    name: "ns".into(),
                    ..Default::default()
                }),
                config: Some(NamespaceConfig::default()),
                replication_config: Some(NamespaceReplicationConfig::default()),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        Ok(NamespacePage::default())
    }
}

/// The differences from Go.
struct Diff(Vec<String>);

impl Diff {
    fn check<T: PartialEq + std::fmt::Debug>(&mut self, what: &str, rust: &T, go: &T) {
        if rust != go {
            self.0
                .push(format!("{what}:\n    rust {rust:?}\n    go   {go:?}"));
        }
    }
}

fn check_address(case: &Case, diff: &mut Diff) {
    match Url::parse(&case.url) {
        Ok(url) => {
            diff.check("parse error", &String::new(), &case.parse_error);
            diff.check("host", &url.host, &bytes(&case.host));
            diff.check("text", &url.to_string(), &case.text);
        }
        Err(e) => diff.check("parse error", &e, &case.parse_error),
    }
    let error = callbacks::validate_address(&rules(&case.rules), &case.url).err();
    let expected = case.error.as_ref().map(|e| e.message.clone());
    diff.check("error", &error, &expected);
}

fn check_links(case: &Case, diff: &mut Diff) {
    let limit = |i: usize| Property::fixed(case.limits[i]);
    let validator = links::Validator {
        max_links_per_request: limit(0),
        link_max_size: limit(1),
        max_links_per_execution: limit(2),
        total_links_max_size: limit(3),
    };
    let mut all = messages(&case.links);
    let error = failure(validator.validate("ns", &all, &messages(&case.callbacks)));
    diff.check("error", &error, &case.error);
    let existing = links::Usage {
        count: case.limits[4],
        total_size: case.limits[5],
    };
    let additions = failure(validator.validate_additions("ns", &all, existing));
    diff.check("additions", &additions, &case.additions);
    let dropped = validator.sanitize("ns", &mut all).unwrap_or_default();
    diff.check("dropped", &dropped, &case.dropped);
    diff.check("sanitized", &all, &messages(&case.after));
}

/// Go adds a random space to the texts of its protobuf library, to keep programs from relying on them.
fn without_protobuf_error(failure: Option<Failure>) -> Option<Failure> {
    failure.map(|mut f| {
        let prefix = "invalid internal callback component reference: ";
        if f.message.starts_with(prefix) {
            f.message.truncate(prefix.len());
        }
        f
    })
}

async fn check_callbacks(case: &Case, registry: &Arc<Registry>, diff: &mut Diff) {
    let limit = |i: usize| Property::fixed(case.limits[i]);
    let limits = callbacks::Limits {
        max_per_execution: limit(0),
        total_max_size: limit(1),
        max_id_length: Property::fixed(case.limits[2]),
        url_max_length: limit(3),
        header_max_size: limit(4),
        allowed_addresses: Property::fixed(rules(&case.rules)),
        reject_system_headers: Property::fixed(case.reject),
        max_service_name_length: limit(5),
        max_operation_name_length: limit(6),
        source_context_max_size: limit(7),
    };
    let validator = callbacks::Validator::new(limits, registry.clone(), Handler::noop());
    let mut all = messages(&case.callbacks);
    let existing = callbacks::Usage {
        count: case.limits[8],
        total_size: case.limits[9],
    };
    let additions = failure(validator.validate_additions(&case.namespace, &all, existing));
    diff.check("additions", &additions, &case.additions);
    let kinds = [CallbackKind::Nexus, CallbackKind::NexusHandler];
    let enabled: Vec<_> = kinds
        .into_iter()
        .filter(|kind| case.kinds.iter().any(|name| name == kind.name()))
        .collect();
    assert_eq!(enabled.len(), case.kinds.len(), "{:?}", case.kinds);
    let result = validator.validate(&case.namespace, &mut all, &enabled);
    let error = failure(result.await);
    diff.check(
        "error",
        &without_protobuf_error(error),
        &without_protobuf_error(case.error.clone()),
    );
    diff.check("normalized", &all, &messages(&case.after));
}

fn check_time_skipping(case: &Case, diff: &mut Diff) {
    let limits = time_skipping::Limits {
        workflow_enabled: Property::fixed(true),
        max_skip_per_session: Property::fixed(case.limits[0]),
        max_accumulated_duration: Property::fixed(Duration(case.limits[1])),
    };
    let mut config: TimeSkippingConfig = message(&case.before);
    let error = failure(limits.validate(Some(&mut config), "ns"));
    diff.check("error", &error, &case.error);
    diff.check("populated", &config, &message(&case.after[0]));
}

async fn check_request(case: &Case, validator: &RequestValidator, diff: &mut Diff) {
    let mut request: SignalWithStartWorkflowExecutionRequest = message(&case.before);
    let error = failure(validator.validate_signal_with_start(&mut request).await);
    diff.check("error", &error, &case.error);
    diff.check("populated", &request, &message(&case.after[0]));
}

/// With the settings of the reference program.
fn request_validator() -> RequestValidator {
    let in_namespace = Constraints {
        namespace: "ns".into(),
        ..Default::default()
    };
    let settings = [
        (
            "limit.maxidlength",
            Constraints::default(),
            Value::from(100),
        ),
        (
            "system.workflowtimeskippingenabled",
            in_namespace,
            Value::from(true),
        ),
    ];
    let settings = settings.map(|(key, constraints, value)| {
        let values = vec![ConstrainedValue::new(constraints, value)];
        (key.to_owned(), Arc::new(Values::from(values)))
    });
    let config = Collection::new(Arc::new(StaticClient::new(settings.into())));
    let links = links::Validator::new(&config);
    RequestValidator::new(&config, translator(NoopMapper), links, Handler::noop())
}

#[derive(Debug, Default)]
struct Count {
    accepted: usize,
    rejected: usize,
}

#[tokio::test]
#[ignore = "needs the output of the Go reference program"]
async fn validates_like_go() {
    let path = std::env::var("VALIDATION_REFERENCE").expect("VALIDATION_REFERENCE");
    let cases = std::fs::read_to_string(path).unwrap();
    let registry = Registry::new(
        Arc::new(Store),
        "active",
        Property::fixed(Duration::SECOND),
        Property::fixed(false),
        &Handler::noop(),
    );
    let requests = request_validator();

    let mut counts = BTreeMap::<String, Count>::new();
    let mut errors = BTreeMap::<String, usize>::new();
    let mut failed = 0;
    for line in cases.lines() {
        let case: Case = serde_json::from_str(line).unwrap();
        let mut diff = Diff(Vec::new());
        match case.kind.as_str() {
            "address" => check_address(&case, &mut diff),
            "links" => check_links(&case, &mut diff),
            "callbacks" => check_callbacks(&case, &registry, &mut diff).await,
            "time_skipping" => check_time_skipping(&case, &mut diff),
            "signal_with_start" => check_request(&case, &requests, &mut diff).await,
            kind => panic!("unknown kind {kind}"),
        }
        if !diff.0.is_empty() {
            failed += 1;
            if failed <= 40 {
                println!("{line}\n  {}", diff.0.join("\n  "));
            }
        }
        for error in [&case.error, &case.additions].into_iter().flatten() {
            let start: String = error.message.chars().take(50).collect();
            *errors.entry(start).or_default() += 1;
        }
        let count = counts.entry(case.kind).or_default();
        if case.error.is_none() {
            count.accepted += 1;
        } else {
            count.rejected += 1;
        }
    }
    // To see in the log what the requests cover. Errors with generated text near the start are rare.
    errors.retain(|_, count| *count >= 20);
    println!("{counts:#?}\n{errors:#?}");
    assert_eq!(failed, 0, "cases differ from Go");
    assert_eq!(counts.len(), 5);
    for (kind, count) in counts {
        assert!(
            count.accepted > 100 && count.rejected > 100,
            "{kind}: {count:?}"
        );
    }
}
