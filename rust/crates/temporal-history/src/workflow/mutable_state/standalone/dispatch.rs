use super::*;
use crate::tasks::{Chasm, TaskKind};
use temporal_persistence::serialization::encode;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmTaskInfo, chasm_component_attributes::Task as Logical,
};

impl MutableState {
    pub(crate) fn enqueue_standalone_dispatch(&mut self, stamp: i32, retry: bool) -> Result<()> {
        let transition = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        let node = self.chasm_nodes.get_mut("").ok_or_else(|| Error::internal("missing activity root"))?;
        let initial = node.metadata.initial_versioned_transition;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
            return Err(Error::internal("missing activity component"));
        };
        let type_id = temporal_chasm::type_id::generate_type_id("activity.dispatch");
        let data = Some(encode(&a::ActivityDispatchTask {
            stamp,
            dispatch_reason: if retry { a::DispatchReason::Retry } else { a::DispatchReason::Immediate } as i32,
            ..Default::default()
        }).into());
        attrs.side_effect_tasks.retain(|task| task.type_id != type_id);
        attrs.side_effect_tasks.push(Logical {
            type_id,
            data: data.clone(),
            scheduled_time: Some(to_proto_timestamp(crate::time::ZERO)),
            versioned_transition: transition,
            versioned_transition_offset: 1,
            physical_task_status: 1,
            ..Default::default()
        });
        node.metadata.last_update_versioned_transition = transition;
        self.chasm_updates.insert(String::new());
        let task = Chasm {
            category: Category::TRANSFER,
            destination: String::new(),
            outbound_task_group: String::new(),
            info: ChasmTaskInfo {
                archetype_id: archetype(),
                type_id,
                data,
                component_initial_versioned_transition: initial,
                component_last_update_versioned_transition: transition,
                task_versioned_transition: transition,
                task_versioned_transition_offset: 1,
                path: Vec::new(),
            },
        };
        self.add_task(self.new_task(crate::time::ZERO, TaskKind::Chasm(Box::new(task))));
        Ok(())
    }
}
