//! Errors, headers, payloads and other things that services tell each other besides requests.

use std::collections::BTreeMap;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use chrono::DateTime;
use prost::Message;
use serde_json::{Value as Json, json};
use temporal_common::error::{ErrorKind, RpcStatus, ServiceError};
use temporal_common::headers::{self, CallerInfo};
use temporal_common::quotas::Bucket;
use temporal_common::{failure, payload, task_token};
use temporal_proto::temporal::api::common::v1::{
    Memo, Payload, Principal, SearchAttributes, WorkflowExecution,
};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_proto::temporal::api::errordetails::v1::QueryFailedFailure;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::api::errordetails::v1::CurrentBranchChangedFailure;
use temporal_proto::temporal::server::api::persistence::v1::{
    VersionedTransition, WorkflowExecutionInfo,
};
use tonic::metadata::{
    AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataKey, BinaryMetadataValue, KeyAndValueRef,
    MetadataMap,
};

use super::parse;

pub fn run(kind: &str, input: &Json) -> Json {
    match kind {
        "status" => status(input),
        "error_text" => {
            let error = error_text(input);
            json!([error.message(), encode(&error.status())])
        }
        "client_version" => {
            let values: [String; 4] = parse(input);
            let mut metadata = MetadataMap::new();
            let names = [
                headers::CLIENT_NAME,
                headers::CLIENT_VERSION,
                headers::SUPPORTED_SERVER_VERSIONS,
                headers::SUPPORTED_FEATURES,
            ];
            for (name, value) in names.into_iter().zip(values) {
                add(&mut metadata, name, value.as_bytes());
            }
            let error = headers::check_client_version(&metadata).err();
            json!([
                error.map(|e| encode(&e.status())),
                headers::client_supports_feature(&metadata, headers::FEATURE_FOLLOWS_NEXT_RUN_ID),
            ])
        }
        "experiment" => {
            let values: Option<Vec<String>> = parse(input);
            let mut metadata = MetadataMap::new();
            for value in values.unwrap_or_default() {
                add(&mut metadata, headers::EXPERIMENT, value.as_bytes());
            }
            json!(headers::is_experiment_requested(&metadata, "x"))
        }
        "propagate" => {
            let incoming = metadata(&input[0]);
            let mut outgoing = metadata(&input[1]);
            headers::propagate(&incoming, &mut outgoing);
            let info = CallerInfo::from_metadata(&incoming);
            json!([describe(&outgoing), [info.name, info.kind, info.origin]])
        }
        "principal" => principal(input),
        "payload" => {
            let cases: Option<Vec<Json>> = parse(input);
            let all = cases.unwrap_or_default();
            let all = payload::payloads(all.iter().map(to_payload));
            json!(payload::payloads_to_string(Some(&all)))
        }
        "payload_merge" => payload_merge(input),
        "json_value" => {
            let (bits, text, integer): (u64, String, i64) = parse(input);
            let number = f64::from_bits(bits);
            let value = (
                number,
                &text,
                integer,
                BTreeMap::from([(text.as_str(), number)]),
            );
            let data = payload::encode(&value).unwrap().data;
            json!(String::from_utf8(data.to_vec()).unwrap())
        }
        "truncate" => {
            let failure = Failure::decode(&*bytes(&input[0])).unwrap();
            let (size, depth) = (parse(&input[1]), parse(&input[2]));
            encode(&failure::truncate_with_depth(&failure, size, depth))
        }
        "task_token" => task_token(input),
        "token_bucket" => token_bucket(input),
        _ => panic!("unknown kind {kind}"),
    }
}

fn bytes(input: &Json) -> Vec<u8> {
    BASE64_STANDARD.decode(input.as_str().unwrap()).unwrap()
}

fn base64(bytes: &[u8]) -> Json {
    BASE64_STANDARD.encode(bytes).into()
}

fn encode(message: &impl Message) -> Json {
    base64(&message.encode_to_vec())
}

/// Go writes the fields of a `Failure` in another order, and those of maps in a random one.
pub fn normalize(kind: &str, out: &mut Json) {
    let Some(sent) = out.get_mut("sent").filter(|_| kind == "status") else {
        return;
    };
    let mut status = RpcStatus::decode(&*bytes(sent)).unwrap();
    for detail in &mut status.details {
        if detail.type_url.ends_with(".QueryFailedFailure") {
            let sorted = QueryFailedFailure::decode(&*detail.value)
                .unwrap()
                .encode_to_vec();
            // Nothing got lost.
            assert_eq!(sorted.len(), detail.value.len());
            detail.value = sorted;
        }
    }
    *sent = encode(&status);
}

fn status(input: &Json) -> Json {
    let status = RpcStatus::decode(&*bytes(input)).unwrap();
    let Some(error) = ServiceError::from_status(status) else {
        return json!({});
    };
    let debug = format!("{:?}", error.kind());
    let name = match debug.split(['(', ' ']).next().unwrap() {
        "Cancelled" => "Canceled",
        "Unknown" => "errorString",
        "Grpc" => "Error",
        name => name,
    };
    let mut out = json!({
        "type": name,
        "text": error.message(),
        "status": encode(&error.status()),
        "hash": error.hash(),
        "is": [
            error.is_persistence_transient(),
            error.is_service_transient(),
            error.is_handler_retryable(),
            error.is_client_transient(),
            error.is_resource_exhausted(),
            error.is_namespace_handover(),
        ],
    });
    // The same error, made here.
    let sent = match error.kind() {
        ErrorKind::MultiOperationExecution(_) | ErrorKind::Unknown | ErrorKind::Grpc(_) => {
            return out;
        }
        // Go forgets the received message of this one.
        ErrorKind::NamespaceUnavailable(detail) => {
            ServiceError::namespace_unavailable(&detail.namespace)
        }
        kind => ServiceError::new(kind.clone(), error.message()),
    };
    out["sent"] = encode(&sent.status());
    out
}

fn error_text(input: &Json) -> ServiceError {
    let (kind, a, b, c, states): (i32, String, String, String, [i32; 3]) = parse(input);
    match kind {
        0 => ServiceError::namespace_not_found(a),
        1 => ServiceError::namespace_unavailable(a),
        2 => ServiceError::namespace_not_active(&a, &b, &c),
        3 => {
            let [state, allowed @ ..] = states.map(|s| NamespaceState::try_from(s).unwrap());
            ServiceError::namespace_invalid_state(&a, state, &allowed)
        }
        4 => ServiceError::client_version_not_supported(&a, &b, &c),
        5 => ServiceError::server_version_not_supported(&a, &b),
        6 => ServiceError::newer_build_exists(a),
        7 => {
            let execution = WorkflowExecution {
                workflow_id: a,
                run_id: b,
            };
            ServiceError::system_workflow(execution, c)
        }
        8 => ServiceError::shard_ownership_lost(&a, &b),
        9 => ServiceError::task_already_started(&a),
        10 => ServiceError::sticky_worker_unavailable(),
        11 => ServiceError::current_branch_changed(CurrentBranchChangedFailure {
            current_branch_token: a.into_bytes().into(),
            request_branch_token: b.into_bytes().into(),
            request_versioned_transition: Some(VersionedTransition {
                transition_count: 3,
                ..Default::default()
            }),
            ..Default::default()
        }),
        _ => panic!("unknown error {kind}"),
    }
}

fn add(metadata: &mut MetadataMap, name: &str, value: &[u8]) {
    if name.ends_with("-bin") {
        let name = BinaryMetadataKey::from_bytes(name.as_bytes()).unwrap();
        metadata.append_bin(name, BinaryMetadataValue::from_bytes(value));
    } else {
        let name = AsciiMetadataKey::from_bytes(name.as_bytes()).unwrap();
        metadata.append(name, AsciiMetadataValue::try_from(value).unwrap());
    }
}

fn metadata(input: &Json) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    for (name, values) in input.as_object().unwrap() {
        for value in values.as_array().unwrap() {
            add(&mut metadata, name, &bytes(value));
        }
    }
    metadata
}

fn describe(metadata: &MetadataMap) -> Json {
    let mut out: BTreeMap<String, Vec<Json>> = BTreeMap::new();
    for entry in metadata.iter() {
        let (name, value) = match entry {
            KeyAndValueRef::Ascii(name, value) => {
                (name.to_string(), base64(value.as_encoded_bytes()))
            }
            KeyAndValueRef::Binary(name, value) => {
                (name.to_string(), base64(&value.to_bytes().unwrap()))
            }
        };
        out.entry(name).or_default().push(value);
    }
    json!(out)
}

fn principal(input: &Json) -> Json {
    let get = |metadata: &MetadataMap| match headers::get_principal(metadata) {
        Some(p) => json!([p.r#type, p.name, base64(&p.auth_context)]),
        None => Json::Null,
    };
    let mut metadata = metadata(&input[0]);
    let before = get(&metadata);
    let mut stripped = metadata.clone();
    headers::strip_principal(&mut stripped);
    let principal = Principal {
        r#type: parse(&input[1]),
        name: parse(&input[2]),
        auth_context: bytes(&input[3]).into(),
    };
    headers::set_principal(&mut metadata, Some(&principal));
    json!([before, get(&stripped), get(&metadata), describe(&metadata)])
}

fn to_payload(input: &Json) -> Payload {
    let metadata: Option<BTreeMap<String, String>> = parse(&input[0]);
    let metadata = metadata.unwrap_or_default().into_iter();
    Payload {
        metadata: metadata
            .map(|(name, value)| (name, BASE64_STANDARD.decode(value).unwrap().into()))
            .collect(),
        data: bytes(&input[1]).into(),
        ..Default::default()
    }
}

fn payload_merge(input: &Json) -> Json {
    let fields = |input: &Json| -> BTreeMap<String, Payload> {
        let fields = input.as_object().unwrap().iter();
        fields.map(|(k, v)| (k.clone(), to_payload(v))).collect()
    };
    let describe = |fields: BTreeMap<String, Payload>| -> Json {
        let describe = |p: Payload| {
            let metadata: BTreeMap<_, _> = p.metadata.iter().map(|(k, v)| (k, base64(v))).collect();
            let metadata = (!metadata.is_empty()).then_some(metadata);
            json!([metadata, base64(&p.data)])
        };
        fields.into_iter().map(|(k, v)| (k, describe(v))).collect()
    };
    let (target, changes) = (fields(&input[0]), fields(&input[1]));
    let mut merged = target.clone();
    payload::merge(&mut merged, changes);
    let memo = payload::filter_nil_memo(Some(Memo {
        fields: target.clone(),
    }));
    let attributes = payload::filter_nil_search_attributes(Some(SearchAttributes {
        indexed_fields: target,
    }));
    json!([
        describe(merged),
        memo.is_some(),
        describe(memo.unwrap_or_default().fields),
        attributes.is_some(),
        describe(attributes.unwrap_or_default().indexed_fields),
    ])
}

fn task_token(input: &Json) -> Json {
    let [namespace, workflow, run] = [0, 1, 2].map(|i| input[i].as_str().unwrap());
    let info = WorkflowExecutionInfo::decode(&*bytes(&input[3])).unwrap();
    let token = task_token::rebuild_workflow_task_token(namespace, workflow, run, &info);
    let scheduled = info.workflow_task_scheduled_event_id;
    json!([
        token.as_ref().err(),
        token.as_ref().ok().map(encode),
        task_token::workflow_worker_task_id(namespace, run, scheduled),
        task_token::activity_worker_task_id(namespace, run, scheduled),
        task_token::query_worker_task_id(namespace, run),
        task_token::nexus_worker_task_id(namespace, run),
    ])
}

type Operation = (i32, i64, i64, String);

fn token_bucket(input: &Json) -> Json {
    let number = |bits: &str| f64::from_bits(bits.parse().unwrap());
    let (limit, burst, ops): (String, i64, Vec<Operation>) = parse(input);
    let bucket = Bucket::new(number(&limit), burst);
    let mut reservations = Vec::new();
    let mut out = Vec::new();
    for (op, time, n, argument) in ops {
        let time = DateTime::from_timestamp_nanos(time);
        let mut result = Json::Null;
        match op {
            0 | 1 => result = bucket.allow_n(time, n).into(),
            2 | 3 => {
                let reservation = bucket.reserve_n(time, n);
                result = match &reservation {
                    Some(reservation) => reservation.delay_from(time).0.into(),
                    None => false.into(),
                };
                reservations.push(reservation);
            }
            4 if argument.is_empty() => bucket.set_burst_at(time, n),
            4 => bucket.set_limit_at(time, number(&argument)),
            _ => {
                let reservation = reservations.get(usize::try_from(n).unwrap());
                if let Some(Some(reservation)) = reservation {
                    reservation.cancel_at(time);
                }
            }
        }
        out.push(json!([
            result,
            bucket.tokens_at(time).to_bits().to_string()
        ]));
    }
    json!(out)
}
