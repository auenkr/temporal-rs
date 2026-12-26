//! Restore activities for fixed cluster routing. The caller supplies trusted clients.
use std::{collections::HashMap, sync::Arc, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use temporal_proto::temporal::{
    api::{
        enums::v1::NamespaceRestoreState as State,
        workflowservice::v1::{
            CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest,
            workflow_service_client::WorkflowServiceClient,
        },
    },
    server::api::adminservice::v1::{
        CloseNamespaceRestoreRequest, GetNamespaceRequest, GetNamespaceResponse,
        RefreshWorkflowTasksRequest, admin_service_client::AdminServiceClient,
        get_namespace_request::Attributes,
    },
};
use temporal_workflow::{ActivityContext, Error, Registry, value};
use tonic::{Code, transport::Channel};

use super::{COMPLETE, Job, REFRESH, Stats};

const QUERY: &str = "TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL";

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Checkpoint {
    #[serde(flatten)]
    stats: Stats,
    page_token: Option<String>,
    listing_done: bool,
}

pub struct Activities {
    pub current: String,
    pub target_namespace: String,
    pub admins: HashMap<String, AdminServiceClient<Channel>>,
    pub visibility: WorkflowServiceClient<Channel>,
    pub requests_per_second: std::num::NonZeroU32,
}

fn stopped(message: impl Into<String>) -> Error {
    Error::application(message, "NamespaceRestoreStopped", true)
}

fn retry(err: impl std::fmt::Display) -> Error {
    Error::application(err.to_string(), "", false)
}

impl Activities {
    fn admin(&self, cluster: &str) -> Result<AdminServiceClient<Channel>, Error> {
        self.admins
            .get(cluster)
            .cloned()
            .ok_or_else(|| retry(format!("missing restore cluster {cluster}")))
    }

    async fn close(&self, job: &Job, cluster: &str, state: State) -> Result<(), Error> {
        let request = CloseNamespaceRestoreRequest {
            namespace_id: job.namespace_id.clone(),
            restore_id: job.restore_id.clone(),
            state: state as i32,
        };
        match self.admin(cluster)?.close_namespace_restore(request).await {
            Ok(_) => Ok(()),
            Err(err) if err.code() == Code::FailedPrecondition => Err(stopped(err.message())),
            Err(err) => Err(retry(err)),
        }
    }

    async fn check(&self, job: &Job, complete: bool) -> Result<GetNamespaceResponse, Error> {
        let request = GetNamespaceRequest {
            attributes: Some(Attributes::Id(job.namespace_id.clone())),
        };
        let ns = self
            .admin(&self.current)?
            .get_namespace(request)
            .await
            .map_err(|err| match err.code() {
                Code::NotFound => stopped("namespace not found"),
                _ => retry(err),
            })?
            .into_inner();
        // Check scope before any close, including a failed close after failover.
        let info = ns.info.as_ref().ok_or_else(|| retry("missing namespace"))?;
        if info.id != job.namespace_id || info.name != self.target_namespace {
            return Err(stopped("restore outside the configured namespace"));
        }
        let restore = ns.restore_info.clone().unwrap_or_default();
        if complete && restore.restore_id == job.restore_id && restore.state() == State::Completed {
            return Ok(ns);
        }
        if ns.config_version < job.restore_version {
            return Err(retry("namespace registry is behind the restore"));
        }
        if restore.restore_id != job.restore_id {
            return Err(stopped(format!(
                "restore {} was superseded by restore {}",
                job.restore_id, restore.restore_id
            )));
        }
        if restore.state() != State::Running {
            return Err(stopped(format!(
                "restore {} is {:?}",
                job.restore_id,
                restore.state()
            )));
        }
        let routing = ns
            .replication_config
            .as_ref()
            .ok_or_else(|| retry("missing routing"))?;
        if routing.active_cluster_name != self.current {
            self.close(job, &routing.active_cluster_name, State::Failed)
                .await?;
            return Err(stopped(format!(
                "cluster {} is no longer active for namespace {}",
                self.current, info.name
            )));
        }
        if complete {
            self.close(job, &self.current, State::Completed).await?;
        }
        Ok(ns)
    }

    async fn refresh(&self, ctx: &ActivityContext, job: &Job) -> Result<Stats, Error> {
        let mut hb: Checkpoint =
            value::from_json(value::first(ctx.info.heartbeat_details.as_ref())).unwrap_or_default();
        let ns = self.check(job, false).await?;
        let namespace = ns.info.unwrap_or_default().name;
        let mut visibility = self.visibility.clone();
        if hb.stats.refresh_start_time.is_empty() {
            let request = CountWorkflowExecutionsRequest {
                namespace: namespace.clone(),
                query: QUERY.into(),
            };
            hb.stats.total_estimate = visibility
                .count_workflow_executions(request)
                .await
                .map_err(retry)?
                .into_inner()
                .count;
            hb.stats.refresh_start_time =
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
        }
        let mut limiter = tokio::time::interval(
            Duration::from_secs_f64(1.0 / f64::from(self.requests_per_second.get()))
                .max(Duration::from_nanos(1)),
        );
        limiter.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while !hb.listing_done {
            let request = ListWorkflowExecutionsRequest {
                namespace: namespace.clone(),
                page_size: 1000,
                query: QUERY.into(),
                next_page_token: STANDARD
                    .decode(hb.page_token.as_deref().unwrap_or_default())
                    .map_err(retry)?
                    .into(),
            };
            let page = visibility
                .list_workflow_executions(request)
                .await
                .map_err(retry)?
                .into_inner();
            let mut requests = Vec::new();
            for info in page.executions {
                let division = info
                    .search_attributes
                    .as_ref()
                    .and_then(|a| a.indexed_fields.get("TemporalNamespaceDivision"));
                requests.push(RefreshWorkflowTasksRequest {
                    namespace_id: job.namespace_id.clone(),
                    execution: Some(info.execution.ok_or_else(|| retry("missing execution"))?),
                    min_namespace_config_version: job.restore_version,
                    archetype_id: crate::batcher::archetype_id(division).map_err(retry)?,
                    ..Default::default()
                });
            }
            let mut skipped = 0;
            for request in &requests {
                let routing = self
                    .check(job, false)
                    .await?
                    .replication_config
                    .unwrap_or_default();
                let mut clusters = vec![self.current.clone()];
                for cluster in routing.clusters {
                    if !clusters.contains(&cluster.cluster_name) {
                        clusters.push(cluster.cluster_name);
                    }
                }
                let mut skip = false;
                for cluster in clusters {
                    let mut delay = 1;
                    loop {
                        limiter.tick().await;
                        let result = self
                            .admin(&cluster)?
                            .refresh_workflow_tasks(request.clone())
                            .await;
                        match result {
                            Ok(_) => break,
                            Err(err) if err.code() == Code::NotFound => break,
                            Err(err)
                                if matches!(err.code(), Code::DataLoss | Code::InvalidArgument) =>
                            {
                                skip = true;
                                break;
                            }
                            Err(_) => {
                                tokio::time::sleep(Duration::from_secs(delay)).await;
                                self.check(job, false).await?;
                                delay = (delay * 2).min(60);
                            }
                        }
                    }
                }
                skipped += i64::from(skip);
            }
            hb.stats.processed_count += requests.len() as i64;
            hb.stats.skipped_count += skipped;
            hb.listing_done = page.next_page_token.is_empty();
            hb.page_token = (!hb.listing_done).then(|| STANDARD.encode(page.next_page_token));
            ctx.heartbeat(Some(value::single(value::json(&hb))));
        }
        Ok(hb.stats)
    }
}

pub fn register(registry: &mut Registry, activities: Arc<Activities>) {
    let complete = activities.clone();
    registry.activity(COMPLETE, move |ctx, input| {
        let activities = complete.clone();
        async move {
            let job: Job = value::from_json(value::first(input.as_ref())).map_err(retry)?;
            tokio::select! {
                _ = ctx.cancel.cancelled() => Err(Error::canceled(None)),
                result = activities.check(&job, true) => result.map(|_| None),
            }
        }
    });
    registry.activity(REFRESH, move |ctx, input| {
        let activities = activities.clone();
        async move {
            let job: Job = value::from_json(value::first(input.as_ref())).map_err(retry)?;
            let mut watch = tokio::time::interval(Duration::from_secs(15));
            watch.tick().await;
            let refresh = activities.refresh(&ctx, &job);
            tokio::pin!(refresh);
            loop {
                tokio::select! {
                    _ = ctx.cancel.cancelled() => return Err(Error::canceled(None)),
                    result = &mut refresh => return result.map(|stats| Some(value::single(value::json(&stats)))),
                    _ = watch.tick() => {
                        let checkpoint = ctx.heartbeat.as_ref().and_then(|h| h.borrow().clone());
                        ctx.heartbeat(checkpoint.or_else(|| ctx.info.heartbeat_details.clone()));
                        activities.check(&job, false).await?;
                    }
                }
            }
        }
    });
}
