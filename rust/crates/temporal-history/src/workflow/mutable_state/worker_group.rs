//! Go worker.group is an eventless root with one replaceable worker.expiry task.
use super::*;
use temporal_chasm::type_id::generate_type_id;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, ChasmNodeMetadata, chasm_component_attributes::Task as PureTask,
    chasm_node_metadata::Attributes,
};
use temporal_proto::temporal::server::chasm::lib::worker::proto::v1::{
    WorkerGroupState, WorkerGroupStatus,
};

pub(crate) fn archetype() -> u32 {
    generate_type_id("worker.group")
}

fn expiry() -> u32 {
    generate_type_id("worker.expiry")
}

impl MutableState {
    pub(crate) fn renew_worker_group(&mut self, timeout: Duration) -> Result<()> {
        let due = crate::time::add(self.now(), timeout);
        self.write_worker_group(Some(due))
    }

    pub(crate) fn close_worker_group(&mut self, fire: Time, retention: Duration) -> Result<bool> {
        let root = self
            .chasm_nodes
            .get("")
            .ok_or_else(|| Error::internal("missing worker group"))?;
        let Some(Attributes::ComponentAttributes(attrs)) = &root.metadata.attributes else {
            return Err(Error::internal("invalid worker group"));
        };
        let [timer] = attrs.pure_tasks.as_slice() else {
            return Err(Error::internal("expected one worker lease"));
        };
        let due = from_proto_timestamp(timer.scheduled_time.as_ref());
        // An earlier physical timer may outlive the logical timer it represented.
        if due > fire {
            return Ok(false);
        }
        let now = self.now();
        if now < due {
            return Err(Error::unavailable("worker lease not due"));
        }
        self.write_worker_group(None)?;
        self.execution_info.close_time = Some(to_proto_timestamp(now));
        self.add_task(self.delete_history_event_task(now, retention)?);
        Ok(true)
    }

    fn write_worker_group(&mut self, deadline: Option<Time>) -> Result<()> {
        let version = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        let root = self
            .chasm_nodes
            .entry(String::new())
            .or_insert_with(|| ChasmNode {
                metadata: Stored::new(ChasmNodeMetadata {
                    initial_versioned_transition: Some(version),
                    attributes: Some(Attributes::ComponentAttributes(ChasmComponentAttributes {
                        type_id: archetype(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                data: None,
            });
        let mut group = match &root.data {
            Some(blob) => {
                let state = Stored::<WorkerGroupState>::from_blob(blob)?;
                if state.status != WorkerGroupStatus::Active as i32 {
                    return Err(Error::internal("inactive worker group"));
                }
                state
            }
            None => Stored::new(WorkerGroupState::default()),
        };
        root.metadata.last_update_versioned_transition = Some(version);
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("worker group must be a component"));
        };
        if attrs.type_id != archetype() || attrs.pure_tasks.iter().any(|t| t.type_id != expiry()) {
            return Err(Error::internal("unexpected worker group type or timer"));
        }
        attrs.pure_tasks.clear();
        if let Some(due) = deadline {
            group.status = WorkerGroupStatus::Active as i32;
            attrs.pure_tasks.push(PureTask {
                type_id: expiry(),
                versioned_transition: Some(version),
                versioned_transition_offset: 1,
                scheduled_time: Some(to_proto_timestamp(due)),
                physical_task_status: 1,
                data: Some(DataBlob::proto3(Vec::new()).into()),
                ..Default::default()
            });
        } else {
            group.status = WorkerGroupStatus::Inactive as i32;
        }
        root.data = Some(group.to_blob()?);
        self.chasm_updates.insert(String::new());
        if let Some(due) = deadline {
            self.add_task(self.new_task(
                due,
                crate::tasks::TaskKind::ChasmPure {
                    archetype_id: archetype(),
                },
            ));
            self.update_state_status(State::Running, Status::Running)?;
        } else {
            self.update_state_status(State::Completed, Status::Completed)?;
        }
        Ok(())
    }
}
