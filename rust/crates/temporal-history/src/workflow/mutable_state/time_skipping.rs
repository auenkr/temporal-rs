//! Active, local workflow chains with a bounded fast-forward.
use super::*;
use crate::tasks::TaskKind;
use crate::time::{add, from_proto_duration, sub};
use temporal_proto::temporal::api::common::v1::{TimeSkippingConfig, TimeSkippingStatePropagation};
use temporal_proto::temporal::server::api::enums::v1::WorkflowBackoffType;
use temporal_proto::temporal::server::api::persistence::v1::{FastForwardInfo, TimeSkippingInfo};

impl MutableState {
    pub(super) fn skipped(&self) -> Duration {
        from_proto_duration(
            self.execution_info
                .time_skipping_info
                .as_ref()
                .and_then(|ts| ts.accumulated_skipped_duration.as_ref()),
        )
    }

    pub(super) fn restore_clock(&mut self) {
        let offset = self.skipped();
        if offset != Duration::ZERO {
            let clock = Arc::clone(&self.shard);
            self.history
                .set_clock(Arc::new(move || add(clock.now(), offset)));
        }
    }

    fn skip_stamp(&self) -> VersionedTransition {
        VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        }
    }

    pub(super) fn start_skipping(
        &mut self,
        config: &TimeSkippingConfig,
        propagated: Option<&TimeSkippingStatePropagation>,
    ) -> Result<()> {
        let ff = config
            .fast_forward_config
            .as_ref()
            .ok_or(Error::NotPorted("unbounded time skipping"))?;
        let duration = from_proto_duration(ff.duration.as_ref());
        if !self.settings.time_skipping_enabled
            || self.namespace.is_global()
            || (!config.enabled && propagated.is_none())
            || config.max_session_skip_count <= 0
            || ff.id.trim().is_empty()
            || duration <= Duration::ZERO
            || duration > self.settings.max_skip
        {
            return Err(Error::NotPorted("unsupported time skipping configuration"));
        }
        // The successor's start time is already virtual. Only the shard clock needs the offset.
        let initial = propagated.and_then(|p| p.initial_skipped_duration);
        let count = propagated.map_or(0, |p| p.initial_skip_count);
        let offset = from_proto_duration(initial.as_ref());
        if !(Duration::ZERO..=self.settings.max_skip).contains(&offset)
            || !(0..=config.max_session_skip_count).contains(&count)
            || (config.enabled && count == config.max_session_skip_count)
            || (propagated.is_some() && initial.is_none())
        {
            return Err(Error::NotPorted("invalid inherited time skipping state"));
        }
        let now = add(self.now(), offset);
        let target = match propagated {
            None => add(now, duration),
            Some(p) => time_value(Some(
                p.fast_forward_target_time
                    .as_ref()
                    .ok_or(Error::NotPorted("missing inherited target"))?,
            )),
        };
        let reached = target <= now;
        let mut config = config.clone();
        config.enabled &= !reached;
        let stamp = self.skip_stamp();
        self.execution_info.time_skipping_info = Some(TimeSkippingInfo {
            config: Some(config.clone()),
            initial_skipped_duration: initial,
            accumulated_skipped_duration: initial,
            session_skip_count: count,
            fast_forward_info: Some(FastForwardInfo {
                target_time: Some(to_proto_timestamp(target)),
                has_reached: reached,
            }),
            fast_forward_info_last_update_versioned_transition: Some(stamp),
            last_update_versioned_transition: self.transition_history_enabled.then_some(stamp),
            ..Default::default()
        });
        self.restore_clock();
        if config.enabled {
            self.schedule_forward(target);
        }
        Ok(())
    }

    fn schedule_forward(&mut self, target: Time) {
        let versioned_transition = self
            .execution_info
            .time_skipping_info
            .as_ref()
            .unwrap()
            .fast_forward_info_last_update_versioned_transition;
        self.add_task(self.new_task(
            target,
            TaskKind::TimeSkippingFastForward {
                versioned_transition,
                archetype_id: temporal_persistence::types::workflow_archetype_id(),
            },
        ));
    }

    pub(crate) fn expire_forward(&mut self, stamp: Option<VersionedTransition>) -> bool {
        let Some(ts) = &self.execution_info.time_skipping_info else {
            return false;
        };
        if stamp.is_none()
            || stamp != ts.fast_forward_info_last_update_versioned_transition
            || !ts.config.as_ref().is_some_and(|c| c.enabled)
            || ts.fast_forward_info.as_ref().is_none_or(|f| f.has_reached)
        {
            return false;
        }
        self.transition_time(None, true);
        true
    }

    fn transition_time(&mut self, target: Option<Time>, reached: bool) {
        self.base_size -= super::size_of(&self.execution_info, &self.execution_state);
        let event = self.history.add_time_skipping_transitioned(target, reached);
        let stamp = self.skip_stamp();
        let offset = self.skipped();
        let ts = self.execution_info.time_skipping_info.as_mut().unwrap();
        let config = ts.config.as_mut().unwrap();
        if let Some(target) = target {
            let delta = sub(target, time_value(event.event_time.as_ref())).max(Duration::ZERO);
            ts.accumulated_skipped_duration = Some(to_proto_duration(Duration(offset.0 + delta.0)));
        }
        if reached {
            ts.fast_forward_info.as_mut().unwrap().has_reached = true;
            ts.fast_forward_info_last_update_versioned_transition = Some(stamp);
        }
        ts.session_skip_count += 1;
        config.enabled = !reached && ts.session_skip_count < config.max_session_skip_count;
        ts.last_update_versioned_transition = self.transition_history_enabled.then_some(stamp);
        self.base_size += super::size_of(&self.execution_info, &self.execution_state);
        self.restore_clock();
    }

    pub(super) fn advance_time(&mut self) -> Result<()> {
        let Some(ts) = &self.execution_info.time_skipping_info else {
            return Ok(());
        };
        if !self.pending.activities().items().is_empty()
            || !self.pending.children().items().is_empty()
            || !self.pending.signals().items().is_empty()
            || !self.pending.request_cancels().items().is_empty()
            || self.is_paused()
        {
            return Err(Error::NotPorted(
                "external work or pause during time skipping",
            ));
        }
        if !ts.config.as_ref().is_some_and(|c| c.enabled) || self.has_pending_workflow_task() {
            return Ok(());
        }
        let backoff = if self.had_or_has_workflow_task() {
            None
        } else {
            let execution = time_value(self.execution_info.execution_time.as_ref());
            if execution <= time_value(self.execution_info.start_time.as_ref()) {
                return Ok(());
            }
            Some(execution)
        };
        let budget = time_value(
            ts.fast_forward_info
                .as_ref()
                .and_then(|ff| ff.target_time.as_ref()),
        );
        let now = self.now();
        if budget <= now {
            self.transition_time(None, true);
            return Ok(());
        }
        let info = &self.execution_info;
        let run = time_value(info.workflow_run_expiration_time.as_ref());
        let execution = time_value(info.workflow_execution_expiration_time.as_ref());
        let run = (!crate::time::is_zero(run)).then_some(run);
        let execution = (!crate::time::is_zero(execution)).then_some(execution);
        // Before the first workflow task, advance only through the start delay.
        let expiration = run.into_iter().chain(execution).min();
        let next = self
            .pending
            .timers()
            .items()
            .values()
            .map(|t| time_value(t.expiry_time.as_ref()))
            .chain(backoff.or(expiration))
            .min()
            .unwrap_or(budget);
        if next <= now {
            return Ok(());
        }
        let target = next.min(budget);
        if sub(target, now) > self.settings.max_skip - self.skipped() {
            return Ok(());
        }
        self.transition_time(Some(target), budget <= next);
        for id in self
            .pending
            .timers()
            .items()
            .keys()
            .cloned()
            .collect::<Vec<_>>()
        {
            self.pending.set_timer_status(&id, 0)?;
        }
        if let Some(at) = backoff {
            let backoff_type = if self.execution_info.attempt > 1 {
                WorkflowBackoffType::Retry
            } else {
                WorkflowBackoffType::DelayStart
            };
            self.add_task(self.new_task(
                at,
                TaskKind::WorkflowBackoff {
                    version: self.current_version(),
                    backoff_type,
                },
            ));
        }
        // Re-stamp both timers against the new physical clock. The execution
        // timer exists only once the chain has created it on a successor.
        if let Some(end) = execution
            && self.execution_info.workflow_execution_timer_task_status
                == super::tasks::WORKFLOW_EXECUTION_TIMER_CREATED
        {
            self.schedule_execution_timeout(end);
        }
        if let Some(end) = run {
            self.add_task(self.new_task(
                end,
                TaskKind::WorkflowRunTimeout {
                    version: if backoff.is_some() {
                        self.current_version()
                    } else {
                        self.start_version()?
                    },
                },
            ));
        }
        if target < budget
            && self
                .execution_info
                .time_skipping_info
                .as_ref()
                .unwrap()
                .config
                .as_ref()
                .unwrap()
                .enabled
        {
            self.schedule_forward(budget);
        }
        Ok(())
    }
}
