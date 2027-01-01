//! Authenticated recovery in the isolated SQL fixture.
use super::*;
use crate::history_builder::EventAttributes as _;
use ring::{digest, hmac, rand::SystemRandom};
use std::sync::LazyLock;
use temporal_chasm::component_ref::ComponentRef;
use temporal_common::shard::workflow_shard;
use temporal_persistence::types::WorkflowKeyRequest;
use temporal_proto::temporal::api::common::v1::callback::Variant;
use temporal_proto::temporal::api::history::v1::WorkflowExecutionStartedEventAttributes;
use temporal_proto::temporal::api::workflowservice::v1 as public;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    DescribeScheduleRequest, DescribeScheduleResponse,
};
use tonic::{Request, Response, Status, metadata::MetadataValue};

const HEADER: &str = "eval-scheduler-owner-bin";
fn mutual_tls() -> bool {
    std::env::var("EVALS_OWNER_MTLS").as_deref() == Ok("1")
}

fn peer_phase(request: &Request<DescribeScheduleRequest>) -> Option<&'static str> {
    let peer = request
        .extensions()
        .get::<temporal_rpc::server::PeerInfo>()?;
    if !peer.address.ip().is_loopback() {
        return None;
    }
    let leaf = peer.certificates.as_ref()?.first()?;
    let fingerprint = digest::digest(&digest::SHA256, leaf.as_ref());
    let pin: String = fingerprint
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    if std::env::var("EVALS_OWNER_HISTORY").ok().as_ref() == Some(&pin) {
        Some("rearmed")
    } else if std::env::var("EVALS_OWNER_OBSERVER").ok().as_ref() == Some(&pin) {
        Some("resumed")
    } else {
        None
    }
}

static KEY: LazyLock<hmac::Key> = LazyLock::new(|| {
    hmac::Key::generate(hmac::HMAC_SHA256, &SystemRandom::new()).expect("scheduler fixture key")
});

pub(crate) struct Lookup {
    pub(crate) key: WorkflowKey,
    challenge: Vec<u8>,
}

fn source(grant: &Grant) -> Result<WorkflowKey> {
    let invalid = || Error::invalid_argument("invalid scheduler owner route");
    let decision = grant.decision.as_ref().ok_or_else(invalid)?;
    let start = decision.start_request.as_ref().ok_or_else(invalid)?;
    let [callback] = start.completion_callbacks.as_slice() else {
        return Err(invalid());
    };
    let Some(Variant::Nexus(nexus)) = &callback.variant else {
        return Err(invalid());
    };
    let token = nexus
        .header
        .get("temporal-callback-token")
        .ok_or_else(invalid)?;
    let (raw, action) =
        temporal_chasm::nexus::unpack_callback_token(token).map_err(|_| invalid())?;
    let reference = ComponentRef::deserialize(&raw)?;
    if reference.key.namespace_id != decision.namespace_id
        || !reference.key.business_id.starts_with(PREFIX)
        || reference.key.run_id.is_empty()
        || !reference.path.is_empty()
        || reference.archetype_id != temporal_chasm::scheduler::archetype()
        || action != start.request_id
    {
        return Err(invalid());
    }
    Ok(WorkflowKey::new(
        decision.namespace_id.clone(),
        reference.key.business_id,
        reference.key.run_id,
    ))
}

pub(crate) fn is_lookup(request: &Request<DescribeScheduleRequest>) -> bool {
    committed_fixture() && request.metadata().get_bin(HEADER).is_some()
}

fn signed_request(body: &DescribeScheduleRequest, challenge: &[u8]) -> Vec<u8> {
    let mut data = b"scheduler-owner-request-v1".to_vec();
    data.extend_from_slice(challenge);
    data.extend(body.encode_to_vec());
    data
}

pub(crate) async fn authenticate(
    request: &Request<DescribeScheduleRequest>,
) -> std::result::Result<Lookup, Status> {
    let denied = || Status::unauthenticated("invalid scheduler owner proof");
    let bytes = request
        .metadata()
        .get_bin(HEADER)
        .and_then(|value| value.to_bytes().ok())
        .filter(|value| value.len() == if mutual_tls() { 48 } else { 80 })
        .ok_or_else(denied)?;
    let (challenge, mac) = bytes.split_at(48);
    let body = request.get_ref();
    let phase = if mutual_tls() {
        peer_phase(request).ok_or_else(denied)?
    } else {
        hmac::verify(&KEY, &signed_request(body, challenge), mac).map_err(|_| denied())?;
        "rearmed"
    };
    let grant = postgres::load(phase).await.map_err(|_| denied())?;
    let key = source(&grant).map_err(|_| denied())?;
    if digest::digest(&digest::SHA256, &grant.encode_to_vec()).as_ref() != &challenge[16..]
        || body.namespace_id != key.namespace_id
        || !body
            .frontend_request
            .as_ref()
            .is_some_and(|req| req.schedule_id == key.workflow_id)
    {
        return Err(denied());
    }
    Ok(Lookup {
        key,
        challenge: challenge.to_vec(),
    })
}

fn reply(challenge: &[u8], shard: i32, range: i64) -> Vec<u8> {
    let mut data = b"scheduler-owner-response-v1".to_vec();
    data.extend_from_slice(challenge);
    data.extend(shard.to_be_bytes());
    data.extend(range.to_be_bytes());
    data
}

pub(crate) async fn attest(
    shard: &dyn ShardContext,
    lookup: Lookup,
) -> std::result::Result<Response<DescribeScheduleResponse>, Status> {
    let unavailable = || Status::unavailable("scheduler owner changed");
    let range = shard.range_id();
    let current = shard
        .get_current_execution(WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: lookup.key.namespace_id,
            workflow_id: lookup.key.workflow_id,
            run_id: String::new(),
            archetype_id: temporal_chasm::scheduler::archetype(),
        })
        .await
        .map_err(|_| unavailable())?;
    shard.assert_ownership().await.map_err(|_| unavailable())?;
    if current.run_id != lookup.key.run_id || range != shard.range_id() {
        return Err(unavailable());
    }
    let mut proof = range.to_be_bytes().to_vec();
    let data = reply(&lookup.challenge, shard.shard_id(), range);
    if mutual_tls() {
        proof.extend(digest::digest(&digest::SHA256, &data).as_ref());
    } else {
        proof.extend(hmac::sign(&KEY, &data).as_ref());
    }
    let mut result = Response::new(DescribeScheduleResponse::default());
    result
        .metadata_mut()
        .insert_bin(HEADER, MetadataValue::from_bytes(&proof));
    Ok(result)
}

pub(super) async fn reconcile(api: &WorkflowApi, grant: &Grant) -> Result<()> {
    let invalid = || Error::invalid_argument("scheduler reconciliation mismatch");
    let source = source(grant)?;
    let shard = api.shard()?;
    let source_id = workflow_shard(
        &source.namespace_id,
        &source.workflow_id,
        shard.services().config.shard_count,
    );
    let client = api
        .replication_clients
        .as_ref()
        .ok_or_else(invalid)?
        .history();
    let body = DescribeScheduleRequest {
        namespace_id: source.namespace_id.clone(),
        frontend_request: Some(public::DescribeScheduleRequest {
            schedule_id: source.workflow_id.clone(),
            ..Default::default()
        }),
    };
    let mut challenge = uuid::Uuid::new_v4().as_bytes().to_vec();
    challenge.extend(digest::digest(&digest::SHA256, &grant.encode_to_vec()).as_ref());
    let send = |bytes: &[u8]| {
        let mut request = Request::new(body.clone());
        request
            .metadata_mut()
            .insert_bin(HEADER, MetadataValue::from_bytes(bytes));
        client.describe_schedule(request)
    };
    let sign = |nonce: &[u8]| {
        let mut envelope = nonce.to_vec();
        if !mutual_tls() {
            envelope.extend(hmac::sign(&KEY, &signed_request(&body, nonce)).as_ref());
        }
        envelope
    };
    let envelope = sign(&challenge);
    let mut malformed = envelope.clone();
    if mutual_tls() {
        malformed.pop();
    } else {
        malformed[79] ^= 1;
    }
    let mut stale = challenge.clone();
    stale[16] ^= 1;
    for probe in [malformed, sign(&stale)] {
        if !matches!(send(&probe).await, Err(err) if err.code() == tonic::Code::Unauthenticated) {
            return Err(invalid());
        }
    }
    let response = send(&envelope)
        .await
        .map_err(|err| Error::unavailable(err.to_string()))?;
    let proof = response
        .metadata()
        .get_bin(HEADER)
        .and_then(|value| value.to_bytes().ok())
        .filter(|value| value.len() == 40)
        .ok_or_else(invalid)?;
    let range = i64::from_be_bytes(proof[..8].try_into().map_err(|_| invalid())?);
    let data = reply(&challenge, source_id, range);
    if mutual_tls() {
        if digest::digest(&digest::SHA256, &data).as_ref() != &proof[8..] {
            return Err(invalid());
        }
    } else {
        hmac::verify(&KEY, &data, &proof[8..]).map_err(|_| invalid())?;
    }
    let decision = grant.decision.as_ref().ok_or_else(invalid)?;
    let start = decision.start_request.as_ref().ok_or_else(invalid)?;
    let target_range = shard.range_id();
    let record = shard
        .get_workflow_execution(WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: decision.namespace_id.clone(),
            workflow_id: start.workflow_id.clone(),
            run_id: grant.target_run.clone(),
            archetype_id: workflow_archetype_id(),
        })
        .await?;
    let namespace = shard
        .services()
        .namespaces
        .by_id(&decision.namespace_id)
        .await?;
    let state = MutableState::from_record(
        shard.clone(),
        (api.settings)(&decision.namespace_id),
        namespace,
        record.state,
        record.db_record_version,
    )?;
    let event = super::super::updates::loader(shard.as_ref())
        .start_event(&state)
        .await?;
    let first = WorkflowExecutionStartedEventAttributes::of(&event)?;
    if first.original_execution_run_id != grant.target_run
        || first.first_execution_run_id != grant.target_run
        || first.workflow_id != start.workflow_id
        || first.input != start.input
        || first.workflow_type != start.workflow_type
        || first.task_queue != start.task_queue
        || first.retry_policy != start.retry_policy
        || first.workflow_run_timeout != start.workflow_run_timeout
        || !state.scheduler_registration_matches(&start.request_id, &start.completion_callbacks)?
    {
        return Err(invalid());
    }
    shard.assert_ownership().await?;
    let reconcile = |version| {
        postgres::reconcile(
            grant,
            &source,
            source_id,
            range,
            shard.shard_id(),
            target_range,
            version,
        )
    };
    if !matches!(reconcile(record.db_record_version.saturating_sub(1)).await,
        Err(Error::Service(err)) if err.to_string().contains("stale scheduler reconciliation"))
    {
        return Err(invalid());
    }
    reconcile(record.db_record_version).await?;
    eprintln!(
        "scheduler reconciled {source_id} {} {}",
        shard.shard_id(),
        grant.target_run
    );
    Ok(())
}
