//! How a partition takes part in the change of the number of partitions: the root runs the
//! [`ScaleManager`], and all of them check that their clients know the numbers.

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::metrics::{Handler, defs};
use temporal_common::tqid::{Partition, PartitionKind};
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DescribeTaskQueuePartitionRequest, DescribeTaskQueuePartitionResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{DeploymentData, PartitionScaleState};
use temporal_proto::temporal::server::api::taskqueue::v1::PartitionScaleInfo;
use tokio::time::Instant;

use crate::clock::TimeSource;
use crate::config::QueueConfig;
use crate::engine::Manager;
use crate::error::Result;
use crate::partition_counts::{self, ClientView};
use crate::partition_scaler::{Settings, SimplePartitionScaler, Threshold};
use crate::scale_manager::{ScaleHost, ScaleManager, ScaleManagerParts};
use crate::user_data::task_queue_closed;

fn settings(config: keys::SimplePartitionScalerSettings) -> Settings {
    let thresholds = |all: Vec<keys::SimplePartitionScalerThreshold>| {
        let convert = |threshold: keys::SimplePartitionScalerThreshold| Threshold {
            window: threshold.window.to_std(),
            target_rate: i32::try_from(threshold.target_rate).unwrap_or(i32::MAX),
        };
        all.into_iter().map(convert).collect()
    };
    Settings {
        enabled: config.enabled,
        fixed: config.fixed,
        fixed_as_multiple_of_legacy: config.fixed_as_multiple_of_legacy,
        downs: thresholds(config.downs),
        ups: thresholds(config.ups),
        backlog_reset: config.backlog_reset,
        backlog_base: config.backlog_base,
        backlog_cap: config.backlog_cap,
        min: config.min,
        min_as_multiple_of_legacy: config.min_as_multiple_of_legacy,
        max: config.max,
        max_as_multiple_of_legacy: config.max_as_multiple_of_legacy,
    }
}

/// The scale manager of a root partition. It does nothing until it is started.
pub(crate) fn scale_manager(
    partition: &Partition,
    config: &Arc<QueueConfig>,
    metrics: &Handler,
    time: Arc<dyn TimeSource>,
) -> Option<ScaleManager> {
    if !partition.is_root() {
        return None;
    }
    let write_partitions = {
        let config = config.clone();
        move || i32::try_from(config.num_write_partitions()).unwrap_or(i32::MAX)
    };
    let scaler_settings = {
        let config = config.clone();
        move || settings(config.simple_partition_scaler())
    };
    let clamped = {
        let metrics = metrics.clone();
        let task_queue = partition.task_queue().name().to_owned();
        move |before: i32, target: i32| {
            defs::PARTITION_SCALE_MAX_CLAMPED.with(&metrics).record(1);
            tracing::info!(
                task_queue,
                target_before_max = before,
                target,
                "partition scale target clamped by maximum"
            );
        }
    };
    let scaler = SimplePartitionScaler::new(
        Arc::new(scaler_settings),
        Some(Arc::new(write_partitions.clone())),
        Box::new(clamped),
    );
    let manager_config = config.clone();
    let metrics_config = config.clone();
    Some(ScaleManager::new(ScaleManagerParts {
        partition: partition.clone(),
        scaler: Box::new(scaler),
        settings: Box::new(move || manager_config.partition_scale_manager_settings()),
        write_partitions: Box::new(write_partitions),
        emit_gauges: Box::new(move || metrics_config.breakdown_metrics_by_task_queue()),
        metrics: metrics.clone(),
        time,
        caller: CallerInfo::background(config.namespace(), caller_type::BACKGROUND_LOW),
    }))
}

/// Tells the client the numbers of partitions when it is dropped, also if the request failed.
#[must_use]
pub(crate) struct ReportCounts(Arc<Manager>);

impl Drop for ReportCounts {
    fn drop(&mut self) {
        partition_counts::send(self.0.user_data.partition_scale().as_ref());
    }
}

impl Manager {
    pub(crate) fn report_counts(self: &Arc<Self>) -> ReportCounts {
        ReportCounts(self.clone())
    }

    /// Fails if this partition is not in use, or if the client knows too little about how many
    /// there are.
    pub(crate) fn check_counts(&self, for_write: bool) -> Result<()> {
        // Others are not scaled.
        let PartitionKind::Normal(id) = self.partition.partition_kind() else {
            return Ok(());
        };
        partition_counts::check(
            *id,
            self.user_data.partition_scale().as_ref(),
            for_write,
            &ClientView::from_headers(&scope::current()),
            || self.config.partition_scale_allowed_drift(),
        )
    }

    /// Tells the scale manager about a task that was not forwarded. Clients send tasks to all
    /// partitions alike, so it stands for one on each.
    pub(crate) fn count_added_task(&self) {
        let Some(scale) = &self.scale else {
            return;
        };
        let estimate = match ClientView::from_headers(&scope::current()).estimated_tasks {
            0 => match self.user_data.partition_scale().map_or(0, |s| s.write) {
                0 => self.config.num_write_partitions(),
                write => write.into(),
            },
            estimate => estimate,
        };
        scale.added_tasks(estimate);
    }
}

#[async_trait]
impl ScaleHost for Manager {
    async fn update_scale_state(&self, state: PartitionScaleState, sync: bool) -> Result<()> {
        self.queue().update_scale_state(state, sync).await
    }

    fn set_partition_scale(&self, info: PartitionScaleInfo) {
        self.user_data.set_partition_scale(Some(info));
    }

    fn deployment_data(&self) -> Result<DeploymentData> {
        self.per_type_data(|data| {
            data.and_then(|data| data.deployment_data.clone())
                .unwrap_or_default()
        })
    }

    async fn describe_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        deadline: Option<Instant>,
    ) -> Result<DescribeTaskQueuePartitionResponse> {
        let engine = self.engine.upgrade().ok_or_else(task_queue_closed)?;
        let matching = &engine.services.queues.matching;
        matching
            .describe_task_queue_partition(request, deadline)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_common::go::Duration;

    #[test]
    fn converts_all_settings() {
        let threshold = |seconds, target_rate| keys::SimplePartitionScalerThreshold {
            window: Duration::from_secs(seconds),
            target_rate,
        };
        let config = keys::SimplePartitionScalerSettings {
            enabled: true,
            fixed: 1,
            downs: vec![threshold(1, 2)],
            ups: vec![threshold(3, i64::MAX)],
            backlog_reset: 2,
            backlog_base: 3,
            backlog_cap: 4,
            min: 5,
            max: 6,
            fixed_as_multiple_of_legacy: 7.0,
            min_as_multiple_of_legacy: 8.0,
            max_as_multiple_of_legacy: 9.0,
        };
        let window = std::time::Duration::from_secs;
        let want = Settings {
            enabled: true,
            fixed: 1,
            fixed_as_multiple_of_legacy: 7.0,
            downs: vec![Threshold {
                window: window(1),
                target_rate: 2,
            }],
            ups: vec![Threshold {
                window: window(3),
                target_rate: i32::MAX,
            }],
            backlog_reset: 2,
            backlog_base: 3,
            backlog_cap: 4,
            min: 5,
            min_as_multiple_of_legacy: 8.0,
            max: 6,
            max_as_multiple_of_legacy: 9.0,
        };
        assert_eq!(settings(config), want);
    }
}
