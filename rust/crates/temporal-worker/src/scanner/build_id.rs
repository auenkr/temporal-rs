//! Read-only build-ID scan. Only proposals leave this module, never Matching writes.
use super::family::BuildIdInput;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use temporal_common::{
    clock::{hybrid, sub},
    error::ErrorKind,
    quotas::{DynamicRateLimiter, RateLimiter},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::{Namespace, Registry};
use temporal_persistence::{
    manager::{MetadataManager, TaskManager, task::VersionedUserData},
    types::{ListTaskQueueUserDataEntriesRequest, PageRequest},
};
use temporal_proto::temporal::server::api::persistence::v1::build_id::State;
pub use temporal_worker_versioning::search_attributes::WorkflowCounter;
use temporal_worker_versioning::search_attributes::workflows_exist_for_build_id;
use temporal_workflow::{ActivityContext, Error, value};

pub struct Scan {
    pub metadata: MetadataManager,
    pub tasks: TaskManager,
    pub namespaces: Arc<Registry>,
    pub cluster: String,
    pub namespace: String,
    pub config: Arc<Collection>,
    pub visibility: Arc<dyn WorkflowCounter>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Progress {
    namespace_idx: usize,
    task_queue_idx: usize,
    namespace_next_page_token: Option<String>,
    task_queue_next_page_token: Option<String>,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::application(message, "TypeError", true)
}
fn retry(e: impl ToString) -> Error {
    Error::application(e.to_string(), "ScannerRead", false)
}
fn token(raw: &Option<String>) -> Result<Vec<u8>, Error> {
    STANDARD
        .decode(raw.as_deref().unwrap_or_default())
        .map_err(|_| invalid("failed to load previous heartbeat details"))
}
fn size(n: i64) -> Result<i32, Error> {
    if n == 0 {
        return Ok(100);
    }
    i32::try_from(n)
        .ok()
        .filter(|v| *v > 0)
        .ok_or_else(|| invalid("invalid scanner page size"))
}
impl Progress {
    fn beat(&self, ctx: &ActivityContext) {
        ctx.heartbeat(Some(value::single(value::json(self))))
    }
}

#[derive(Debug, PartialEq)]
pub struct Proposal {
    pub namespace_id: String,
    pub task_queue: String,
    pub known_user_data_version: i64,
    pub build_ids: Vec<String>,
}

impl Scan {
    pub async fn run(
        &self,
        ctx: ActivityContext,
        input: BuildIdInput,
        report: impl Fn(Proposal) + Send + Sync,
    ) -> Result<(), Error> {
        let cancel = ctx.cancel.clone();
        tokio::select! {
            biased;
            ()=cancel.cancelled()=>Err(Error::canceled(None)),
            done=self.scan(&ctx,input,report)=>done,
        }
    }

    async fn scan(
        &self,
        ctx: &ActivityContext,
        input: BuildIdInput,
        report: impl Fn(Proposal),
    ) -> Result<(), Error> {
        let mut p: Progress = value::from_json(value::first(ctx.info.heartbeat_details.as_ref()))
            .map_err(|_| invalid("failed to load previous heartbeat details"))?;
        let ns_size = size(input.namespace_list_page_size)?;
        let tq_size = size(input.task_queue_list_page_size)?;
        let rps = keys::BUILD_ID_SCAVENGER_VISIBILITY_RPS.get(&self.config);
        if !rps.get().is_finite() || rps.get() <= 0.0 {
            return Err(retry("invalid scanner visibility RPS"));
        }
        let limiter = DynamicRateLimiter::outgoing(move || rps.get());
        loop {
            let page = self
                .metadata
                .list_namespaces(
                    &PageRequest {
                        page_size: ns_size,
                        next_page_token: token(&p.namespace_next_page_token)?,
                    },
                    false,
                )
                .await
                .map_err(retry)?;
            for row in page.namespaces.iter().skip(p.namespace_idx) {
                let info = row
                    .detail
                    .info
                    .as_ref()
                    .ok_or_else(|| invalid("missing namespace info"))?;
                if info.name == self.namespace {
                    let ns = self.namespaces.by_id(&info.id).await.map_err(retry)?;
                    if ns.name() == self.namespace && ns.is_active_in(&self.cluster) {
                        loop {
                            let queues = self
                                .tasks
                                .list_task_queue_user_data_entries(
                                    &ListTaskQueueUserDataEntriesRequest {
                                        namespace_id: info.id.clone(),
                                        page_size: tq_size,
                                        next_page_token: token(&p.task_queue_next_page_token)?,
                                    },
                                )
                                .await
                                .map_err(retry)?;
                            for (queue, data) in queues.entries.iter().skip(p.task_queue_idx) {
                                let ids = self
                                    .candidates(
                                        ctx,
                                        &p,
                                        &ns,
                                        queue,
                                        data,
                                        &limiter,
                                        input.ignore_retention_time,
                                    )
                                    .await?;
                                if !ids.is_empty() {
                                    report(Proposal {
                                        namespace_id: info.id.clone(),
                                        task_queue: queue.clone(),
                                        known_user_data_version: data.version,
                                        build_ids: ids,
                                    });
                                }
                                p.task_queue_idx += 1;
                                p.beat(ctx);
                            }
                            p.task_queue_idx = 0;
                            p.task_queue_next_page_token =
                                Some(STANDARD.encode(&queues.next_page_token));
                            if queues.next_page_token.is_empty() {
                                break;
                            }
                            p.beat(ctx);
                        }
                    }
                }
                p.namespace_idx += 1;
                p.beat(ctx);
            }
            if page.next_page_token.is_empty() {
                break;
            }
            p.namespace_idx = 0;
            p.namespace_next_page_token = Some(STANDARD.encode(page.next_page_token));
            p.beat(ctx);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn candidates(
        &self,
        ctx: &ActivityContext,
        p: &Progress,
        ns: &Namespace,
        queue: &str,
        data: &VersionedUserData,
        limiter: &DynamicRateLimiter,
        ignore_retention: bool,
    ) -> Result<Vec<String>, Error> {
        let mut ids = Vec::new();
        let Some(versions) = &data.data.versioning_data else {
            return Ok(ids);
        };
        let recent = keys::REMOVABLE_BUILD_ID_DURATION_SINCE_DEFAULT
            .get(&self.config)
            .get();
        for (i, set) in versions.version_sets.iter().enumerate() {
            let mut active = set.build_ids.len();
            for (j, build) in set.build_ids.iter().enumerate() {
                if build.state == State::Deleted as i32 {
                    active -= 1;
                    continue;
                }
                if j + 1 == set.build_ids.len()
                    && (i + 1 == versions.version_sets.len() || active > 1)
                {
                    continue;
                }
                let now = chrono::Utc::now();
                if sub(now, hybrid::utc(build.became_default_timestamp.as_ref())) < recent
                    || (!ignore_retention
                        && sub(now, hybrid::utc(build.state_update_timestamp.as_ref()))
                            < ns.retention())
                {
                    continue;
                }
                limiter.wait_n(1, None).await.map_err(retry)?;
                let exists = match workflows_exist_for_build_id(
                    self.visibility.as_ref(),
                    ns.id(),
                    ns.name(),
                    queue,
                    &build.id,
                )
                .await
                {
                    Ok(found) => found,
                    Err(e) if matches!(e.kind(), ErrorKind::DeadlineExceeded) => {
                        return Err(retry(e));
                    }
                    Err(e) => {
                        tracing::warn!(queue,%e,"skipping build ID scan entry");
                        return Ok(Vec::new());
                    }
                };
                p.beat(ctx);
                if !exists {
                    ids.push(build.id.clone());
                    active -= 1;
                }
            }
        }
        Ok(ids)
    }
}
