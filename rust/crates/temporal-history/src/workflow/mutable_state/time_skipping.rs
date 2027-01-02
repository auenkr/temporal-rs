//! Local bounded fast-forward and administrative replay of inherited clocks.
use super::*;
use crate::tasks::TaskKind;
use crate::time::{add, from_proto_duration, sub};
use temporal_proto::temporal::api::common::v1::{TimeSkippingConfig, TimeSkippingStatePropagation};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::api::enums::v1::WorkflowBackoffType;
use temporal_proto::temporal::server::api::persistence::v1::{FastForwardInfo, TimeSkippingInfo};

// A disabled config can be replicated without enabling a virtual clock.
// Clearing it retains TimeSkippingInfo but does not create it on a fresh run.
pub(super) fn inert(ts: &TimeSkippingInfo) -> bool {
    ts.config.as_ref().is_none_or(inert_config)
        && ts.initial_skipped_duration.is_none()
        && ts.accumulated_skipped_duration.is_none()
        && ts.session_skip_count == 0
        && ts.fast_forward_info.is_none()
        && ts
            .fast_forward_info_last_update_versioned_transition
            .is_none()
}

pub(super) fn inert_config(config: &TimeSkippingConfig) -> bool {
    !config.enabled && config.fast_forward_config.is_none()
}

impl MutableState {
    // Unlike a successor run, a child never inherits the session count.
    // Freeze the offset at initiation so transfer retries see the same clock.
    pub(super) fn child_clock(
        &self,
        namespace_id: &str,
    ) -> Result<(
        Option<TimeSkippingConfig>,
        Option<TimeSkippingStatePropagation>,
    )> {
        let Some(ts) = &self.execution_info.time_skipping_info else {
            return Ok((None, None));
        };
        if self.namespace.is_global() || namespace_id != self.execution_info.namespace_id {
            return Err(Error::NotPorted("remote child clock"));
        }
        let mut propagation = None;
        if self.skipped() > Duration::ZERO {
            propagation = Some(TimeSkippingStatePropagation {
                initial_skipped_duration: ts.accumulated_skipped_duration,
                ..Default::default()
            });
        }
        let Some(config) = ts.config.as_ref().filter(|c| !c.disable_propagation) else {
            return Ok((None, propagation));
        };
        let mut config = config.clone();
        if config.enabled {
            if !config
                .fast_forward_config
                .as_ref()
                .is_some_and(|ff| ff.enable_fast_forward_propagation)
            {
                return Err(Error::NotPorted("unbounded child clock"));
            }
            let target = ts
                .fast_forward_info
                .as_ref()
                .and_then(|ff| ff.target_time)
                .ok_or(Error::NotPorted("missing child deadline"))?;
            let state = propagation.get_or_insert_default();
            state.fast_forward_target_time = Some(target);
        } else {
            config.fast_forward_config = None;
            if propagation.is_none() {
                return Err(Error::NotPorted("disabled child clock without offset"));
            }
        }
        Ok((Some(config), propagation))
    }

    pub(crate) fn validate_remote_clock(&self, config: Option<&TimeSkippingConfig>) -> Result<()> {
        if !self.namespace.is_global()
            || !config.is_none_or(inert_config)
            || !self
                .execution_info
                .time_skipping_info
                .as_ref()
                .is_none_or(inert)
        {
            return Err(Error::NotPorted("time skipping"));
        }
        Ok(())
    }

    pub(super) fn apply_remote_clock(&mut self, config: Option<&TimeSkippingConfig>) -> Result<()> {
        self.validate_remote_clock(config)?;
        if config.is_none() && self.execution_info.time_skipping_info.is_none() {
            return Ok(());
        }
        let stamp = self.transition_history_enabled.then(|| self.skip_stamp());
        let ts = self
            .execution_info
            .time_skipping_info
            .get_or_insert_default();
        ts.config = config.cloned();
        ts.last_update_versioned_transition = stamp;
        Ok(())
    }

    // A new options session keeps the run's offset, unlike a new start.
    pub(super) fn replay_clock_options(
        &mut self,
        config: Option<&TimeSkippingConfig>,
    ) -> Result<()> {
        if !self.settings.time_skipping_enabled || !self.administrative_rebuild {
            return Err(Error::NotPorted("time skipping options"));
        }
        self.replay_overdue_clock = false;
        if config.is_none() && self.execution_info.time_skipping_info.is_none() {
            return Ok(());
        }
        let stamp = self.skip_stamp();
        let target = match config {
            Some(c) if !inert_config(c) => {
                let ff = c
                    .fast_forward_config
                    .as_ref()
                    .ok_or(Error::NotPorted("unbounded time skipping"))?;
                let duration = from_proto_duration(ff.duration.as_ref());
                if c.max_session_skip_count <= 0
                    || ff.id.trim().is_empty()
                    || duration <= Duration::ZERO
                    || duration > self.settings.max_skip
                {
                    return Err(Error::NotPorted("unsupported time skipping configuration"));
                }
                Some(add(self.now(), duration))
            }
            _ => None,
        };
        let ts = self
            .execution_info
            .time_skipping_info
            .get_or_insert_default();
        ts.config = config.cloned();
        ts.session_skip_count = 0;
        if target.is_some() || ts.fast_forward_info.is_some() {
            ts.fast_forward_info = target.map(|time| FastForwardInfo {
                target_time: Some(to_proto_timestamp(time)),
                has_reached: false,
            });
            ts.fast_forward_info_last_update_versioned_transition = Some(stamp);
        }
        ts.last_update_versioned_transition = self.transition_history_enabled.then_some(stamp);
        Ok(())
    }

    pub(crate) fn skipped(&self) -> Duration {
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

    pub(super) fn restore_child_offset(
        &mut self,
        config: Option<&TimeSkippingConfig>,
        propagation: &TimeSkippingStatePropagation,
    ) -> Result<()> {
        let initial = propagation.initial_skipped_duration;
        let offset = from_proto_duration(initial.as_ref());
        if offset <= Duration::ZERO
            || offset > self.settings.max_skip
            || propagation.initial_skip_count != 0
            || propagation.fast_forward_target_time.is_some()
        {
            return Err(Error::NotPorted("invalid inherited child offset"));
        }
        self.execution_info.time_skipping_info = Some(TimeSkippingInfo {
            config: config.cloned(),
            initial_skipped_duration: initial,
            accumulated_skipped_duration: initial,
            last_update_versioned_transition: self
                .transition_history_enabled
                .then(|| self.skip_stamp()),
            ..Default::default()
        });
        self.restore_clock();
        Ok(())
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
            || (propagated.is_some()
                && initial.is_none()
                && self.execution_info.parent_workflow_id.is_empty())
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
        // The shard clock can have passed the inherited deadline since the
        // original start. Recorded transitions still contribute their deltas.
        self.replay_overdue_clock = self.administrative_rebuild && reached && propagated.is_some();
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
        });
        self.restore_clock();
        if config.enabled {
            self.schedule_forward(target);
        }
        Ok(())
    }

    // Full rebuild discards the tasks generated while replaying the start.
    pub(super) fn refresh_forward_timer(&mut self) {
        if self.is_running()
            && let Some(ts) = self.execution_info.time_skipping_info.as_ref()
            && ts.config.as_ref().is_some_and(|config| config.enabled)
            && let Some(ff) = ts.fast_forward_info.as_ref()
            && !ff.has_reached
            && let Some(target) = ff.target_time.as_ref()
        {
            self.schedule_forward(time_value(Some(target)));
        }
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
        let event = self.history.add_time_skipping_transitioned(target, reached);
        let now = time_value(event.event_time.as_ref());
        let delta = target.map(|t| sub(t, now).max(Duration::ZERO));
        self.apply_time_transition(delta, reached);
    }

    pub(super) fn replay_time_transition(&mut self, event: &HistoryEvent) -> Result<()> {
        if !self.administrative_rebuild {
            return Err(Error::NotPorted("time skipping"));
        }
        let invalid = || Error::internal("TimeSkippingTransitionedEvent failed to apply");
        let Some(Attributes::WorkflowExecutionTimeSkippingTransitionedEventAttributes(a)) =
            &event.attributes
        else {
            return Err(invalid());
        };
        let ts = self
            .execution_info
            .time_skipping_info
            .as_ref()
            .ok_or_else(invalid)?;
        let config = ts.config.as_ref().ok_or_else(invalid)?;
        let ff = ts.fast_forward_info.as_ref().ok_or_else(invalid)?;
        // Go shares the options event's config with mutable state until commit.
        // A same-batch skip can therefore already have disabled the config.
        // A child successor can also reach its inherited target in the start
        // batch, with a nonzero count from the previous attempt.
        let child_start = event.event_id == 2
            && !self.execution_info.parent_workflow_id.is_empty()
            && (self.execution_info.attempt > 1 || !self.execution_info.cron_schedule.is_empty())
            && a.target_time == ff.target_time;
        let completed_session = a.disabled_after_fast_forward
            && !ff.has_reached
            && (ts.session_skip_count == 0 || child_start);
        if (!config.enabled && !completed_session && !self.replay_overdue_clock)
            || ts.session_skip_count >= config.max_session_skip_count
            || event.event_time.is_none()
            || (event.event_id > 0 && event.event_id <= self.last_clock_event_id)
        {
            return Err(invalid());
        }
        let delta = match a.target_time.as_ref() {
            Some(target) => {
                let now = time_value(event.event_time.as_ref());
                let elapsed = sub(time_value(Some(target)), now);
                if elapsed < Duration::ZERO || elapsed > self.settings.max_skip - self.skipped() {
                    return Err(invalid());
                }
                Some(elapsed)
            }
            None if a.disabled_after_fast_forward => None,
            None => return Err(invalid()),
        };
        self.apply_time_transition(delta, a.disabled_after_fast_forward);
        self.last_clock_event_id = event.event_id;
        self.replay_overdue_clock &= !a.disabled_after_fast_forward;
        Ok(())
    }

    fn apply_time_transition(&mut self, delta: Option<Duration>, reached: bool) {
        self.base_size -= super::size_of(&self.execution_info, &self.execution_state);
        let stamp = self.skip_stamp();
        let offset = self.skipped();
        let ts = self.execution_info.time_skipping_info.as_mut().unwrap();
        let config = ts.config.as_mut().unwrap();
        if let Some(delta) = delta {
            ts.accumulated_skipped_duration = Some(to_proto_duration(Duration(offset.0 + delta.0)));
        }
        if reached {
            ts.fast_forward_info.as_mut().unwrap().has_reached = true;
            ts.fast_forward_info_last_update_versioned_transition = Some(stamp);
        }
        ts.session_skip_count += 1;
        config.enabled &= !reached && ts.session_skip_count < config.max_session_skip_count;
        ts.last_update_versioned_transition = self.transition_history_enabled.then_some(stamp);
        self.base_size += super::size_of(&self.execution_info, &self.execution_state);
        self.restore_clock();
    }

    pub(super) fn advance_time(&mut self) -> Result<()> {
        let Some(ts) = &self.execution_info.time_skipping_info else {
            return Ok(());
        };
        if self.namespace.is_global() && inert(ts) {
            return Ok(());
        }
        if !self.pending.activities().items().is_empty()
            || !self.pending.signals().items().is_empty()
            || !self.pending.request_cancels().items().is_empty()
            || self.is_paused()
        {
            return Err(Error::NotPorted(
                "external work or pause during time skipping",
            ));
        }
        if !ts.config.as_ref().is_some_and(|c| c.enabled)
            || self.has_pending_workflow_task()
            || !self.pending.children().items().is_empty()
        {
            return Ok(());
        }
        let backoff = if self.had_or_has_workflow_task() {
            None
        } else {
            let execution = time_value(self.execution_info.execution_time.as_ref());
            if execution > time_value(self.execution_info.start_time.as_ref()) {
                Some(execution)
            } else if self.execution_info.parent_workflow_id.is_empty() {
                return Ok(());
            } else {
                None
            }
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
        let expiration = self
            .execution_info
            .workflow_run_expiration_time
            .as_ref()
            .map(|t| time_value(Some(t)));
        let timeout = expiration.filter(|_| self.had_or_has_workflow_task());
        let next = self
            .pending
            .timers()
            .items()
            .values()
            .map(|t| time_value(t.expiry_time.as_ref()))
            .chain(backoff.or(timeout))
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
        self.refresh_skipped_execution_timeout();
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
            // Go's skip regeneration uses the schedule before the attempt,
            // while ordinary task refresh uses the recorded initiator.
            let backoff_type = if !self.execution_info.cron_schedule.is_empty() {
                WorkflowBackoffType::Cron
            } else if self.execution_info.attempt > 1 {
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
        if let Some(end) = expiration {
            self.add_task(self.new_task(
                end,
                TaskKind::WorkflowRunTimeout {
                    version: if !self.had_or_has_workflow_task() {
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
