//! A single stream has either one unlabelled cursor or two independent scans.
//! A lane never acknowledges the other lane's unsent range.
use super::*;
use temporal_proto::temporal::server::api::{
    enums::v1::{ReplicationFlowControlCommand, TaskPriority},
    replication::v1::SyncReplicationState,
};

pub(super) struct Lane {
    pub priority: TaskPriority,
    pub cursor: i64,
    pub last: Option<tokio::time::Instant>,
    pub paused: bool,
    pub blocked: bool,
    pub acked: i64,
}

impl Lane {
    pub fn new(priority: TaskPriority, cursor: i64) -> Self {
        Self {
            priority,
            cursor,
            acked: cursor,
            last: None,
            paused: false,
            blocked: false,
        }
    }

    pub fn accepts(&self, kind: &TaskKind) -> bool {
        if self.priority == TaskPriority::Unspecified {
            return true;
        }
        let priority = match kind {
            TaskKind::HistoryReplication(task) => task.priority,
            TaskKind::SyncVersionedTransition(task) => task.priority,
            TaskKind::SyncActivity { priority, .. } | TaskKind::SyncHsm { priority, .. } => {
                *priority
            }
            TaskKind::SyncWorkflowState { priority, .. } => {
                if *priority == TaskPriority::Unspecified {
                    return self.priority == TaskPriority::Low;
                }
                *priority
            }
            _ => TaskPriority::High,
        };
        match priority {
            TaskPriority::Unspecified => self.priority == TaskPriority::High,
            _ => priority == self.priority,
        }
    }
}

pub(crate) fn positions(state: &pb::QueueReaderState) -> Result<[i64; 3]> {
    if !state.predicate_groups.is_empty() || !matches!(state.scopes.len(), 1 | 3) {
        return Err(Error::NotPorted("isolated replication reader scopes"));
    }
    let mut ids = [0; 3];
    for (index, scope) in state.scopes.iter().enumerate() {
        let id = scope
            .range
            .as_ref()
            .and_then(|r| r.inclusive_min.as_ref())
            .ok_or_else(|| Error::invalid_argument("missing replication reader range"))?
            .task_id;
        if id < 0 || (state.scopes.len() == 3 && *scope != checkpoint_scope(id)) {
            return Err(Error::NotPorted("nonstandard tiered replication scope"));
        }
        ids[index] = id;
    }
    if state.scopes.len() == 1 {
        return Ok([ids[0]; 3]);
    }
    if ids[0] != ids[1].min(ids[2]) {
        return Err(Error::invalid_argument("inconsistent replication scopes"));
    }
    Ok(ids)
}

pub(super) struct Update {
    pub state: pb::QueueReaderState,
    pub remote: i64,
    pub time: crate::time::Time,
    pub paused: [bool; 2],
}

pub(super) fn validate(
    lanes: &[Lane],
    prior: Option<[i64; 3]>,
    ack: &SyncReplicationState,
) -> Result<Update> {
    if !ack.isolated_lane_states.is_empty() {
        return Err(Error::NotPorted("isolated replication acknowledgement"));
    }
    let id = ack.inclusive_low_watermark;
    let mut update = Update {
        state: checkpoint(id),
        remote: id,
        time: time_value(ack.inclusive_low_watermark_time.as_ref()),
        paused: [false; 2],
    };
    match (lanes, &ack.high_priority_state, &ack.low_priority_state) {
        ([lane], None, None) => {
            let floor = prior.map_or(lane.acked, |p| p[0].max(lane.acked));
            validate_ack(floor, lane.cursor, id)?;
        }
        ([_, _], Some(high), Some(low)) => {
            if id
                != high
                    .inclusive_low_watermark
                    .min(low.inclusive_low_watermark)
            {
                return Err(Error::invalid_argument("inconsistent tiered watermark"));
            }
            for (i, state) in [high, low].into_iter().enumerate() {
                let lane = &lanes[i];
                let floor = prior.map_or(lane.acked, |p| p[i + 1].max(lane.acked));
                let next = state.inclusive_low_watermark;
                validate_ack(floor, lane.cursor, next)?;
                update.paused[i] =
                    match ReplicationFlowControlCommand::try_from(state.flow_control_command) {
                        Ok(ReplicationFlowControlCommand::Pause) => true,
                        Ok(_) => false,
                        Err(_) => {
                            return Err(Error::invalid_argument("unknown flow control command"));
                        }
                    };
                update.state.scopes.push(checkpoint_scope(next));
            }
            update.remote = high.inclusive_low_watermark;
            update.time = time_value(high.inclusive_low_watermark_time.as_ref());
        }
        _ => return Err(Error::invalid_argument("replication ACK mode mismatch")),
    }
    Ok(update)
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::replication::v1::ReplicationState;

    fn ack(high: i64, low: i64) -> SyncReplicationState {
        SyncReplicationState {
            inclusive_low_watermark: high.min(low),
            high_priority_state: Some(ReplicationState {
                inclusive_low_watermark: high,
                inclusive_low_watermark_time: Some(prost_types::Timestamp {
                    seconds: 99,
                    nanos: 0,
                }),
                ..Default::default()
            }),
            low_priority_state: Some(ReplicationState {
                inclusive_low_watermark: low,
                flow_control_command: ReplicationFlowControlCommand::Pause as i32,
                ..Default::default()
            }),
            supports_namespace_isolation: true,
            ..Default::default()
        }
    }

    #[test]
    fn slower_lane_limits_cleanup_but_high_controls_failover() {
        let mut lanes = [
            Lane::new(TaskPriority::High, 5),
            Lane::new(TaskPriority::Low, 5),
        ];
        lanes[0].cursor = 14;
        lanes[1].cursor = 12;
        let prior = positions(&checkpoint(5)).unwrap();
        let request = ack(13, 8);
        let result = validate(&lanes, Some(prior), &request).unwrap();
        assert_eq!(positions(&result.state).unwrap(), [8, 13, 8]);
        assert_eq!(result.remote - 1, 12);
        assert_eq!(result.time.timestamp(), 99);
        assert_eq!(result.paused, [false, true]);
        assert!(validate(&lanes, Some([8, 13, 8]), &ack(12, 9)).is_err());
        assert!(validate(&lanes, Some(prior), &ack(13, 13)).is_err());
        assert!(validate(&lanes, Some(prior), &ack(15, 9)).is_err());
        assert!(validate(&lanes, Some(prior), &ack(10, 4)).is_err());
        let reverse = validate(&lanes, None, &ack(7, 11)).unwrap();
        assert_eq!(positions(&reverse.state).unwrap(), [7, 7, 11]);
    }

    #[test]
    fn reject_mode_mismatch_isolation_and_inconsistent_scopes() {
        let lanes = [
            Lane::new(TaskPriority::High, 5),
            Lane::new(TaskPriority::Low, 5),
        ];
        let mut request = ack(5, 5);
        assert!(validate(&lanes[..1], None, &request).is_err());
        request.inclusive_low_watermark = 4;
        assert!(validate(&lanes, None, &request).is_err());
        request.inclusive_low_watermark = 5;
        request
            .isolated_lane_states
            .insert("ns".into(), ReplicationState::default());
        assert!(validate(&lanes, None, &request).is_err());
        request.isolated_lane_states.clear();
        request.low_priority_state = None;
        assert!(validate(&lanes, None, &request).is_err());
        let mut state = checkpoint(4);
        state
            .scopes
            .extend([checkpoint_scope(5), checkpoint_scope(5)]);
        assert!(positions(&state).is_err());
        state.scopes.push(checkpoint_scope(4));
        assert!(positions(&state).is_err());
    }
}
