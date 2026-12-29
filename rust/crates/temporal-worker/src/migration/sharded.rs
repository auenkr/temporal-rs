//! Isolated sharded force-replication child. Activities are supplied by the caller.
pub mod parent;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};
use temporal_common::{
    go::Duration,
    payload::{ENCODING, encoding},
    shard::workflow_shard,
    timestamp::to_proto_duration,
};
use temporal_proto::temporal::api::{
    common::v1::{Payloads, RetryPolicy},
    workflowservice::v1::ListWorkflowExecutionsRequest,
};
use temporal_workflow::{ActivityOptions, Context, Error, Registry, value};

pub const WORKER: &str = "force-replication-sharded-worker";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Params {
    namespace: String,
    query: String,
    #[serde(rename = "NamespaceID")]
    namespace_id: String,
    target_cluster_name: String,
    target_shard_count: i32,
    batch_size: usize,
    max_execs_per_shard: usize,
    list_workflows_page_size: i32,
    concurrent_batch_count: usize,
    disable_verification: bool,
    shard_no_progress: i64,
    idle_shard_cost: i64,
    #[serde(
        rename = "PerBatchGenerateRPS",
        serialize_with = "super::user_data::rate"
    )]
    per_batch_generate_rps: f64,
    start_page_token: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Execution {
    business_id: String,
    workflow_id: String,
    run_id: String,
    archetype_id: u32,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Page {
    executions: Option<Vec<Execution>>,
    next_page_token: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Release {
    #[serde(rename = "BatchID")]
    batch_id: i64,
    shards: Option<Vec<i32>>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct ResultCount {
    verified_count: i64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Drained {
    verified_count: i64,
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Batch<'a> {
    #[serde(rename = "BatchID")]
    batch_id: i64,
    namespace: &'a str,
    #[serde(rename = "NamespaceID")]
    namespace_id: &'a str,
    executions: BTreeMap<String, BTreeMap<String, Vec<serde_json::Value>>>,
    target_cluster_name: &'a str,
    disable_verification: bool,
    #[serde(
        rename = "PerBatchGenerateRPS",
        serialize_with = "super::user_data::rate"
    )]
    per_batch_generate_rps: f64,
    shard_no_progress: i64,
    idle_shard_cost: i64,
}

#[derive(Default)]
struct Bucket {
    runs: BTreeMap<String, VecDeque<serde_json::Value>>,
    count: usize,
}

#[derive(Default)]
struct State {
    owners: BTreeMap<i32, i64>,
    active: usize,
    next_id: i64,
    verified: i64,
    error: Option<Error>,
}

type Shared = Arc<Mutex<State>>;
type Buckets = BTreeMap<i32, Bucket>;

impl State {
    fn available(&self, p: &Params) -> bool {
        self.active < p.concurrent_batch_count
    }

    fn pack(
        &mut self,
        p: &Params,
        buckets: &mut Buckets,
        drain: bool,
    ) -> Option<temporal_proto::temporal::api::common::v1::Payload> {
        if !self.available(p) || self.error.is_some() {
            return None;
        }
        let mut free: Vec<_> = buckets
            .keys()
            .copied()
            .filter(|s| !self.owners.contains_key(s))
            .collect();
        // Stream fullest first. Drain hot shards first, then clear the smallest cold shards.
        free.sort_by_key(|s| {
            let n = buckets[s].count;
            if drain && n <= p.max_execs_per_shard {
                (1, n, *s)
            } else {
                (0, usize::MAX - n, *s)
            }
        });
        if free.is_empty() {
            return None;
        }
        self.next_id += 1;
        self.active += 1;
        let mut executions = BTreeMap::new();
        let mut room = p.batch_size;
        for shard in free {
            if room == 0 {
                break;
            }
            let bucket = buckets.get_mut(&shard).unwrap();
            let mut take = p.max_execs_per_shard.min(room).min(bucket.count);
            room -= take;
            bucket.count -= take;
            let mut by_id = BTreeMap::new();
            while take > 0 {
                let mut entry = bucket.runs.first_entry().unwrap();
                let n = take.min(entry.get().len());
                let runs = entry.get_mut().drain(..n).collect();
                by_id.insert(entry.key().clone(), runs);
                if entry.get().is_empty() {
                    entry.remove();
                }
                take -= n;
            }
            if bucket.count == 0 {
                buckets.remove(&shard);
            }
            self.owners.insert(shard, self.next_id);
            executions.insert(shard.to_string(), by_id);
        }
        Some(value::json(&Batch {
            batch_id: self.next_id,
            namespace: &p.namespace,
            namespace_id: &p.namespace_id,
            executions,
            target_cluster_name: &p.target_cluster_name,
            disable_verification: p.disable_verification,
            per_batch_generate_rps: p.per_batch_generate_rps,
            shard_no_progress: p.shard_no_progress,
            idle_shard_cost: p.idle_shard_cost,
        }))
    }
}

fn invalid(err: impl ToString) -> Error {
    Error::application(err.to_string(), "InvalidArgument", true)
}

fn decode<T: Default + DeserializeOwned>(input: Option<&Payloads>) -> Result<T, Error> {
    value::from_json(value::first(input)).map_err(invalid)
}

fn background(ctx: &Context, shared: &Shared) {
    let releases = ctx.signal_channel("ReleaseShards", |p| {
        value::from_json::<Release>(value::first(p))
    });
    let state = shared.clone();
    ctx.spawn(async move {
        while let Some(signal) = releases.receive().await {
            let mut state = state.lock().unwrap();
            for shard in signal.shards.unwrap_or_default() {
                if state.owners.get(&shard) == Some(&signal.batch_id) {
                    state.owners.remove(&shard);
                }
            }
        }
    });
    if let Some(parent) = ctx.info().parent {
        let timer = ctx.clone();
        let state = shared.clone();
        ctx.spawn(async move {
            while timer.sleep(Duration::from_secs(60)).await.is_ok() {
                let count = state.lock().unwrap().verified;
                let payload = serde_json::json!({"ChildRunID":timer.info().execution.run_id,"VerifiedCount":count});
                if let Err(err) = timer.signal_workflow(&parent.workflow_id,&parent.run_id,
                    "force-replication-sharded-progress",[value::json(&payload)]).get().await {
                    state.lock().unwrap().error.get_or_insert_with(|| Error::application(format!("progress signal to parent: {err}"), "", false));
                    break;
                }
            }
        });
    }
}

fn dispatch(ctx: &Context, p: &Params, shared: &Shared, buckets: &mut Buckets, drain: bool) {
    loop {
        let (id, input) = {
            let mut state = shared.lock().unwrap();
            let Some(input) = state.pack(p, buckets, drain) else {
                return;
            };
            (state.next_id, input)
        };
        let state = shared.clone();
        let child = ctx.clone();
        ctx.spawn(async move {
            let options = ActivityOptions {
                start_to_close: Duration::from_secs(86400),
                heartbeat: Duration::from_secs(30),
                retry_policy: Some(RetryPolicy {
                    // The Go SDK sends explicit zero intervals for server defaults.
                    initial_interval: Some(Default::default()),
                    maximum_interval: Some(Default::default()),
                    maximum_attempts: 10,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let outcome = child
                .execute_activity(options, "ShardedReplicateBatch", [input])
                .get()
                .await
                .and_then(|result| decode::<ResultCount>(result.as_ref()));
            let mut state = state.lock().unwrap();
            // A release signal may already have handed this shard to a newer batch.
            state.owners.retain(|_, owner| *owner != id);
            state.active -= 1;
            match outcome {
                Ok(result) => state.verified += result.verified_count.max(0),
                Err(err) => {
                    state.error.get_or_insert(err);
                }
            }
        });
    }
}

async fn list(ctx: &Context, p: &Params, token: Option<&str>) -> Result<Page, Error> {
    let req = ListWorkflowExecutionsRequest {
        namespace: p.namespace.clone(),
        query: p.query.clone(),
        page_size: p.list_workflows_page_size,
        next_page_token: STANDARD
            .decode(token.unwrap_or_default())
            .map_err(invalid)?
            .into(),
    };
    // Global system workers use the default Go SDK converter (JSON protobuf).
    let mut input = value::message(&req);
    input
        .metadata
        .insert(ENCODING.into(), encoding::PROTO_JSON.into());
    input.data = temporal_persistence::serialization::json::encode(&req)
        .map_err(invalid)?
        .into();
    let options = ActivityOptions {
        start_to_close: Duration::from_secs(3600),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::from_secs(1))),
            maximum_interval: Some(Default::default()),
            backoff_coefficient: 2.0,
            maximum_attempts: 3,
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = ctx
        .execute_activity(options, "ShardedListWorkflows", [input])
        .get()
        .await?;
    decode(result.as_ref())
}

async fn run(ctx: &Context, p: Params) -> Result<Drained, Error> {
    if p.target_shard_count <= 0
        || p.concurrent_batch_count == 0
        || p.batch_size == 0
        || p.max_execs_per_shard == 0
    {
        return Err(invalid("invalid sharded worker limits"));
    }
    let state = Shared::default();
    background(ctx, &state);
    let mut buckets = Buckets::new();
    let mut token = p.start_page_token.clone();
    loop {
        let page = list(ctx, &p, token.as_deref()).await?;
        for ex in page.executions.unwrap_or_default() {
            let id = if ex.business_id.is_empty() {
                ex.workflow_id
            } else {
                ex.business_id
            };
            let shard = workflow_shard(&p.namespace_id, &id, p.target_shard_count);
            let bucket = buckets.entry(shard).or_default();
            let run = if ex.archetype_id == 0 {
                serde_json::json!([ex.run_id])
            } else {
                serde_json::json!([ex.run_id, ex.archetype_id])
            };
            bucket.runs.entry(id).or_default().push_back(run);
            bucket.count += 1;
        }
        dispatch(ctx, &p, &state, &mut buckets, false);
        token = page.next_page_token.filter(|t| !t.is_empty());
        if token.is_none() || ctx.info().continue_as_new_suggested {
            break;
        }
        ctx.wait_until(|| {
            let s = state.lock().unwrap();
            s.error.is_some() || s.available(&p)
        })
        .await?;
        if let Some(err) = state.lock().unwrap().error.take() {
            return Err(err);
        }
    }
    loop {
        dispatch(ctx, &p, &state, &mut buckets, true);
        let pending = {
            let mut s = state.lock().unwrap();
            if let Some(err) = s.error.take() {
                return Err(err);
            }
            if s.active == 0 {
                if !buckets.is_empty() {
                    return Err(Error::application(
                        "drainBuckets: buffered executions without active batches",
                        "DrainBucketsStuck",
                        true,
                    ));
                }
                return Ok(Drained {
                    verified_count: s.verified,
                    next_page_token: token,
                });
            }
            s.active
        };
        ctx.wait_until(|| {
            let s = state.lock().unwrap();
            s.error.is_some()
                || s.active < pending
                || (s.available(&p) && buckets.keys().any(|shard| !s.owners.contains_key(shard)))
        })
        .await?;
    }
}

/// Explicit opt-in for a private workflow registry only.
pub fn register(registry: &mut Registry) {
    registry.workflow(WORKER, |ctx, input| async move {
        let result = run(&ctx, decode(input.as_ref())?).await?;
        Ok(Some(value::single(value::json(&result))))
    });
}
