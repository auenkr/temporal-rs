use std::sync::Arc;

use async_trait::async_trait;
use prost::Message;
use temporal_common::{
    error::ErrorKind,
    go::{Duration, Value},
    metrics::{Capture, RecordedValue},
};
use temporal_dynamicconfig::converters;
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentRef, NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};

use super::*;
use crate::testing::{nexus, nexus_callback, nexus_handler, nexus_handler_callback};

const ALL: &[CallbackKind] = &[CallbackKind::Nexus, CallbackKind::NexusHandler];
const NAMESPACE: &str = "source-ns";

/// Has only the namespace [`NAMESPACE`] with the ID `source-ns-id`.
struct Store;

#[async_trait]
impl NamespacePersistence for Store {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        if lookup != Lookup::Name(NAMESPACE) {
            let (Lookup::Id(key) | Lookup::Name(key)) = lookup;
            return Err(ServiceError::namespace_not_found(key));
        }
        Ok(NamespaceRecord {
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: "source-ns-id".into(),
                    name: NAMESPACE.into(),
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

fn rules(rules: &[(&str, bool)]) -> AddressMatchRules {
    let rules = rules.iter().map(|(pattern, allow_insecure)| {
        let entry = [
            ("Pattern".to_owned(), Value::from(*pattern)),
            ("AllowInsecure".to_owned(), Value::from(*allow_insecure)),
        ];
        Value::Map(entry.into())
    });
    converters::allowed_addresses(&Value::List(rules.collect())).unwrap()
}

fn limits() -> Limits {
    Limits {
        total_max_size: Property::fixed(2 * 1024 * 1024),
        max_per_execution: Property::fixed(10),
        max_id_length: Property::fixed(10),
        url_max_length: Property::fixed(1000),
        header_max_size: Property::fixed(4096),
        allowed_addresses: Property::fixed(rules(&[("*", true)])),
        reject_system_headers: Property::fixed(false),
        max_service_name_length: Property::fixed(40),
        max_operation_name_length: Property::fixed(40),
        source_context_max_size: Property::fixed(1000),
    }
}

fn validator_with(limits: Limits, metrics: Handler) -> Validator {
    let registry = Registry::new(
        Arc::new(Store),
        "active",
        Property::fixed(Duration::SECOND),
        Property::fixed(false),
        &Handler::noop(),
    );
    Validator::new(limits, registry, metrics)
}

fn validator(change: impl FnOnce(&mut Limits)) -> Validator {
    let mut limits = limits();
    change(&mut limits);
    validator_with(limits, Handler::noop())
}

async fn check(validator: &Validator, callback: Callback) -> Result<Callback, ServiceError> {
    let mut callbacks = [callback];
    validator.validate(NAMESPACE, &mut callbacks, ALL).await?;
    let [callback] = callbacks;
    Ok(callback)
}

async fn invalid(validator: &Validator, callback: Callback) -> String {
    let error = check(validator, callback).await.unwrap_err();
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    error.message().to_owned()
}

fn header(callback: &Callback) -> Vec<(&str, &str)> {
    let Some(Variant::Nexus(nexus)) = &callback.variant else {
        panic!("not a Nexus callback");
    };
    let header = nexus.header.iter();
    header.map(|(k, v)| (k.as_str(), v.as_str())).collect()
}

#[test]
fn matches_addresses() {
    let no_match = "invalid url: url does not match any configured callback address: ";
    let scheme = "invalid url: unknown scheme: ";
    let insecure = "invalid url: callback address does not allow insecure connections: ";
    for (url, allowed, error) in [
        ("temporal://system", rules(&[]), None),
        ("temporal://internal", rules(&[]), None),
        ("temporal://system/", rules(&[("*", true)]), Some(scheme)),
        ("https://system", rules(&[]), Some(no_match)),
        ("temporal://somehost.com", rules(&[]), Some(scheme)),
        ("http://localhost", rules(&[]), Some(no_match)),
        ("blblbblblb", rules(&[]), Some(scheme)),
        (
            "https://api.example.com",
            rules(&[("api.example.com", false)]),
            None,
        ),
        (
            "http://api.example.com",
            rules(&[("api.example.com", false)]),
            Some(insecure),
        ),
        // The first rule for the host decides.
        (
            "http://api.example.com",
            rules(&[("api.example.com", false), ("*", true)]),
            Some(insecure),
        ),
        (
            "http://a.example.com",
            rules(&[("*.example.com", true)]),
            None,
        ),
        (
            "https://a.example.com",
            rules(&[("*.example.com", true)]),
            None,
        ),
        (
            "https://api.example.com:8080",
            rules(&[("api.example.com:8080", true)]),
            None,
        ),
        (
            "https://api.example.com:9090",
            rules(&[("api.example.com:8080", true)]),
            Some(no_match),
        ),
        ("https://foozbar.com", rules(&[("foo*bar.com", true)]), None),
        (
            "https://prefix.a.domain",
            rules(&[("prefix.*.domain", true)]),
            None,
        ),
        (
            "https://prefix.a.b.domain",
            rules(&[("prefix.*.domain", true)]),
            None,
        ),
        (
            "http://a.ok.com",
            rules(&[("no-match.com", true), ("*.ok.com", true)]),
            None,
        ),
        // Neither the user nor the path counts as the host, and case matters.
        (
            "https://api.example.com@evil.com",
            rules(&[("api.example.com*", true)]),
            Some(no_match),
        ),
        (
            "https://evil.com/api.example.com",
            rules(&[("*api.example.com", true)]),
            Some(no_match),
        ),
        (
            "https://API.example.com",
            rules(&[("api.example.com", true)]),
            Some(no_match),
        ),
        (
            "ftp://example.com",
            rules(&[("example.com", true)]),
            Some(scheme),
        ),
        ("../..///../", rules(&[("example.com", true)]), Some(scheme)),
    ] {
        let expected = match error {
            Some(error) => Err(format!("{error}{url}")),
            None => Ok(()),
        };
        assert_eq!(validate_address(&allowed, url), expected);
    }
    assert_eq!(
        validate_address(&rules(&[("*", true)]), "http://"),
        Err("invalid url: missing host".into())
    );
    assert_eq!(
        validate_address(&rules(&[("*", true)]), "http://a:b"),
        Err(r#"invalid callback url: parse "http://a:b": invalid port ":b" after host"#.into())
    );
}

#[tokio::test]
async fn accepts_valid_callbacks() {
    let validator = validator(|_| {});
    validator.validate("ns", &mut [], ALL).await.unwrap();
    check(&validator, nexus_handler_callback()).await.unwrap();
    let callback = check(&validator, nexus_callback()).await.unwrap();
    assert_eq!(
        header(&callback),
        [
            ("content-type", "application/json"),
            ("nexus-operation-state", "succeeded")
        ]
    );
}

#[tokio::test]
async fn rejects_unknown_variants() {
    let internal = Callback {
        variant: Some(Variant::Internal(Default::default())),
        ..Default::default()
    };
    for (callback, name) in [
        (internal, "*common.Callback_Internal_"),
        (Callback::default(), "<nil>"),
    ] {
        let error = check(&validator(|_| {}), callback).await.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::Unimplemented);
        let expected = format!("unknown callback variant: {name}");
        assert_eq!(error.message(), expected);
    }
}

#[tokio::test]
async fn limits_requests() {
    let one = validator(|l| l.max_per_execution = Property::fixed(1));
    let mut two = [nexus_callback(), nexus_callback()];
    let error = one.validate("ns", &mut two, ALL).await.unwrap_err();
    let expected = "cannot attach more than 1 callbacks to an execution";
    assert_eq!(error.message(), expected);

    let short = validator(|l| l.url_max_length = Property::fixed(50));
    let long = nexus(&format!("http://localhost/{}", "\0".repeat(51)), &[]);
    let expected = "invalid url: url length longer than max length allowed of 50";
    assert_eq!(invalid(&short, long).await, expected);

    let large = nexus("http://localhost", &[("X-Large", &"\0".repeat(5000))]);
    let expected = "invalid header: header size longer than max allowed size of 4096";
    assert_eq!(invalid(&validator(|_| {}), large).await, expected);

    let none = validator(|l| l.allowed_addresses = Property::fixed(rules(&[])));
    let message = invalid(&none, nexus_callback()).await;
    let expected = "invalid url: url does not match any configured callback address: https://";
    assert!(message.starts_with(expected), "{message}");
}

#[tokio::test]
async fn counts_and_rejects_headers_of_clients() {
    let token = ("Temporal-Callback-Token", "token");
    let operation = ("nexus-operation-token", "operation-token");
    let id = ("nexus-operation-id", "operation-id");
    let user = ("X-Auth", "secret");
    let system = SYSTEM_CALLBACK_URL;
    let external = "https://example.com/callback";
    let counted = |url_type, rejected| Some((url_type, rejected));
    for (url, headers, reject, metric) in [
        (external, vec![user], false, counted("http", "false")),
        (system, vec![user], false, counted("system", "false")),
        (external, vec![], true, None),
        (system, vec![token], true, None),
        (system, vec![token, operation, id], true, None),
        (external, vec![token, operation], true, None),
        (system, vec![token, user], true, counted("system", "true")),
        (external, vec![token, user], true, counted("http", "false")),
    ] {
        let capture = Arc::new(Capture::default());
        let mut limits = limits();
        limits.reject_system_headers = Property::fixed(reject);
        let validator = validator_with(limits, capture.handler());
        let result = check(&validator, nexus(url, &headers)).await;
        if metric == counted("system", "true") {
            let error = result.unwrap_err();
            let expected = "nexus callback headers are not allowed: x-auth";
            assert_eq!(error.message(), expected);
        } else {
            result.unwrap();
        }
        let recordings = capture.named("nexus_callback_header_usage");
        assert_eq!(recordings.len(), usize::from(metric.is_some()));
        if let (Some((url_type, rejected)), [recording]) = (metric, recordings.as_slice()) {
            assert_eq!(recording.value, RecordedValue::Counter(1));
            assert_eq!(recording.tags["callback_url_type"], url_type);
            assert_eq!(recording.tags["rejected"], rejected);
            assert!(!recording.tags.contains_key("namespace"));
        }
    }
}

#[tokio::test]
async fn checks_handlers() {
    type Change = fn(&mut callback::NexusHandler);
    let cases: [(Change, &str); 8] = [
        (|h| h.task_queue_name.clear(), "taskQueue is not set"),
        (
            |h| h.task_queue_name = "x".repeat(11),
            "taskQueue length exceeds limit",
        ),
        (
            |h| h.task_queue_name = "/_sys/tq".into(),
            "task queue name cannot start with reserved prefix /_sys/",
        ),
        (|h| h.service.clear(), "service is required"),
        (
            |h| h.service = "x".repeat(41),
            "service exceeds length limit. Length=41 Limit=40",
        ),
        (|h| h.operation.clear(), "operation is required"),
        (
            |h| h.operation = "x".repeat(41),
            "operation exceeds length limit. Length=41 Limit=40",
        ),
        (
            |h| h.source_context.as_mut().unwrap().data = vec![0; 1001].into(),
            "source_context exceeds size limit. Length=1004 Limit=1000",
        ),
    ];
    let validator = validator(|_| {});
    for (change, expected) in cases {
        let mut handler = nexus_handler();
        change(&mut handler);
        let callback = Callback {
            variant: Some(Variant::NexusHandler(handler)),
            ..Default::default()
        };
        let message = invalid(&validator, callback).await;
        assert!(message.contains(expected), "{message}");
    }
}

#[tokio::test]
async fn only_accepts_enabled_kinds() {
    let validator = validator(|_| {});
    let nexus_only: &[_] = &[CallbackKind::Nexus];
    // The kind is checked before the content.
    let mut handler = nexus_handler_callback();
    handler.variant = Some(Variant::NexusHandler(Default::default()));
    for (callback, enabled, expected) in [
        (nexus_callback(), &[][..], "nexus"),
        (nexus_handler_callback(), nexus_only, "nexusHandler"),
        (handler, nexus_only, "nexusHandler"),
    ] {
        let error = validator.validate("ns", &mut [callback], enabled).await;
        let expected = format!("{expected} callbacks are not enabled for this execution type");
        assert_eq!(error.unwrap_err().message(), expected);
    }
}

fn internal(token: &str) -> Callback {
    let header = [("TEMPORAL-CALLBACK-TOKEN", token)];
    nexus(NEXUS_COMPLETION_HANDLER_URL, &header)
}

fn component(namespace_id: &str, business_id: &str, run_id: &str) -> Vec<u8> {
    ChasmComponentRef {
        namespace_id: namespace_id.into(),
        business_id: business_id.into(),
        run_id: run_id.into(),
        archetype_id: 1234,
        ..Default::default()
    }
    .encode_to_vec()
}

#[tokio::test]
async fn keeps_internal_callbacks_in_the_namespace() {
    let validator = validator(|l| l.reject_system_headers = Property::fixed(true));
    let other = "internal callback must target the same namespace";
    let incomplete = "internal callback component reference requires namespace and business IDs";
    let malformed = "invalid internal callback component reference: \
                     proto: cannot parse invalid wire-format data";
    for (component, expected) in [
        (component("source-ns-id", "business-id", ""), None),
        (component("other-ns-id", "business-id", ""), Some(other)),
        (component(NAMESPACE, "business-id", ""), Some(other)),
        (component("", "business-id", ""), Some(incomplete)),
        (component("source-ns-id", "", ""), Some(incomplete)),
        (component("", "", "run-id"), Some(incomplete)),
        (vec![0xff, 0xff, 0xff], Some(malformed)),
    ] {
        // An envelope around a bad reference does not decode as a reference either.
        for envelope in [false, true] {
            let token = chasm::generate_token(component.clone(), envelope);
            match (check(&validator, internal(&token)).await, expected) {
                (Ok(callback), None) => {
                    let expected = [("temporal-callback-token", token.as_str())];
                    assert_eq!(header(&callback), expected);
                }
                (Err(error), Some(expected)) => {
                    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
                    assert_eq!(error.message(), expected);
                }
                (result, _) => panic!("{result:?}, expected {expected:?}"),
            }
        }
    }
}

#[tokio::test]
async fn internal_callbacks_need_a_token() {
    let validator = validator(|_| {});
    for (callback, expected) in [
        (
            nexus(NEXUS_COMPLETION_HANDLER_URL, &[]),
            "missing internal callback token",
        ),
        (internal(""), "missing internal callback token"),
        (
            internal("%%%"),
            "invalid internal callback token: illegal base64 data at input byte 0",
        ),
    ] {
        assert_eq!(invalid(&validator, callback).await, expected);
    }
}

#[tokio::test]
async fn reports_unknown_namespaces() {
    let token = chasm::generate_token(component("source-ns-id", "business-id", ""), true);
    let mut callbacks = [internal(&token)];
    let validator = validator(|_| {});
    let error = validator.validate("unknown", &mut callbacks, ALL).await;
    assert_eq!(
        error.unwrap_err(),
        ServiceError::namespace_not_found("unknown")
    );
}

#[test]
fn limits_the_callbacks_of_an_execution() {
    let size = Usage::of(&[nexus_callback()]).total_size;
    let usage = |count, total_size| Usage { count, total_size };
    let count_error = |max, existing| {
        Some(format!(
            "cannot attach more than {max} callbacks to an execution \
             ({existing} callbacks already attached)"
        ))
    };
    let size_error = format!(
        "cannot attach more than {} bytes of callbacks to an execution \
         ({} bytes already attached, {} more requested)",
        3 * size,
        2 * size,
        2 * size
    );
    for (max, max_size, existing, adding, expected) in [
        (10, 1024, usage(3, 0), 2, None),
        (5, 1024, usage(3, 0), 2, None),
        (4, 1024, usage(3, 0), 2, count_error(4, 3)),
        // Unlike with links, this fails even if nothing is added.
        (2, 1024, usage(5, 0), 0, count_error(2, 5)),
        (10, 10 * size, usage(1, size), 2, None),
        (10, 3 * size, usage(1, size), 2, None),
        (10, 3 * size, usage(2, 2 * size), 2, Some(size_error)),
        (1, 1, usage(1, 100), 1, count_error(1, 1)),
    ] {
        let validator = validator(|l| {
            l.max_per_execution = Property::fixed(max);
            l.total_max_size = Property::fixed(max_size);
        });
        let new = vec![nexus_callback(); adding];
        let result = validator.validate_additions("ns", &new, existing);
        let kinds = result.as_ref().err().map(ServiceError::kind);
        assert!(matches!(kinds, None | Some(ErrorKind::FailedPrecondition)));
        assert_eq!(result.err().map(|e| e.message().to_owned()), expected);
    }
}
