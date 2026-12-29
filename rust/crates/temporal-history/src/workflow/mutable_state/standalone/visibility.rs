//! Standalone activities persist their nodes directly, outside the live CHASM tree.
use super::*;
use crate::tasks::{Chasm, TaskKind};
use temporal_chasm::visibility::{component_id, task_id};
use temporal_persistence::serialization::encode;
use temporal_persistence_visibility_manager::VisibilityRequestBase;
use temporal_proto::temporal::api::common::v1::SearchAttributes;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmTaskInfo, ChasmVisibilityTaskData,
};
use temporal_searchattribute::encode_keyword;

const PATH: &str = "Visibility";

impl MutableState {
    // Mirror core.visTask. Keep the logical task and its queue entry in the same
    // write as the activity update, invalidating older projections.
    pub(super) fn enqueue_activity_visibility(&mut self) -> Result<()> {
        let mut data = if self.chasm_nodes.contains_key(PATH) {
            self.activity_data::<ChasmVisibilityData>(PATH)?
        } else {
            ChasmVisibilityData::default()
        };
        data.transition_count = data
            .transition_count
            .checked_add(1)
            .ok_or_else(|| Error::internal("activity visibility counter overflow"))?;
        self.activity_node(PATH, Some(component_id()), &data);
        let node = self
            .chasm_nodes
            .get_mut(PATH)
            .expect("visibility node just written");
        let initial = node.metadata.initial_versioned_transition;
        let transition = node.metadata.last_update_versioned_transition;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
            return Err(Error::internal("invalid activity visibility component"));
        };
        let logical = PureTask {
            type_id: task_id(),
            scheduled_time: Some(to_proto_timestamp(crate::time::ZERO)),
            data: Some(
                encode(&ChasmVisibilityTaskData {
                    transition_count: data.transition_count,
                })
                .into(),
            ),
            versioned_transition: transition,
            versioned_transition_offset: 0,
            physical_task_status: 1,
            ..Default::default()
        };
        let info = ChasmTaskInfo {
            archetype_id: archetype(),
            type_id: logical.type_id,
            data: logical.data.clone(),
            path: vec![PATH.into()],
            component_initial_versioned_transition: initial,
            component_last_update_versioned_transition: transition,
            task_versioned_transition: transition,
            task_versioned_transition_offset: logical.versioned_transition_offset,
        };
        attrs.side_effect_tasks.retain(|t| t.type_id != task_id());
        attrs.side_effect_tasks.push(logical);
        let task = Chasm {
            category: Category::VISIBILITY,
            destination: String::new(),
            outbound_task_group: String::new(),
            info,
        };
        self.add_task(self.new_task(crate::time::ZERO, TaskKind::Chasm(Box::new(task))));
        Ok(())
    }

    pub(crate) fn activity_visibility(
        &self,
        task: &ChasmTaskInfo,
        base: &mut VisibilityRequestBase,
    ) -> Result<bool> {
        if task.type_id != task_id() || task.path != [PATH] || self.root_archetype() != archetype()
        {
            return Ok(false);
        }
        let Some(node) = self.chasm_nodes.get(PATH) else {
            return Ok(false);
        };
        if node.metadata.initial_versioned_transition != task.component_initial_versioned_transition
        {
            return Ok(false);
        }
        let Some(Attributes::ComponentAttributes(attrs)) = node.metadata.attributes.as_ref() else {
            return Ok(false);
        };
        if attrs.type_id != component_id() {
            return Ok(false);
        }
        // Go tasks predating logical task references carry the payload inline.
        let payload = if task.task_versioned_transition.is_some() {
            let Some(logical) = attrs.side_effect_tasks.iter().find(|t| {
                t.type_id == task.type_id
                    && t.versioned_transition == task.task_versioned_transition
                    && t.versioned_transition_offset == task.task_versioned_transition_offset
            }) else {
                return Ok(false);
            };
            // Without transition history consecutive writes can share the same
            // transition and offset. Fence the older physical payload as well.
            if task.data.is_some() && task.data != logical.data {
                return Ok(false);
            }
            logical.data.as_ref()
        } else {
            task.data.as_ref()
        }
        .ok_or_else(|| Error::internal("missing activity visibility task data"))?;
        let pending = ChasmVisibilityTaskData::decode(&payload.data[..])
            .map_err(|e| Error::internal(e.to_string()))?;
        if pending.transition_count
            != self
                .activity_data::<ChasmVisibilityData>(PATH)?
                .transition_count
        {
            return Ok(false);
        }
        let info = self.standalone_info(false)?;
        let ns = self.namespace();
        let mapper = ns.custom_search_attributes_mapper();
        let mut attrs = SearchAttributes::default();
        let fields = &mut attrs.indexed_fields;
        for (alias, value) in info.search_attributes.unwrap_or_default().indexed_fields {
            if let Ok(name) = mapper.field(&alias, ns.name()) {
                fields.insert(name.to_owned(), value);
            }
        }
        fields.insert(
            "TemporalNamespaceDivision".into(),
            encode_keyword(&archetype().to_string()),
        );
        fields.insert(
            "TemporalKeyword01".into(),
            encode_keyword(&info.activity_type.unwrap_or_default().name),
        );
        fields.insert(
            "TemporalLowCardinalityKeyword01".into(),
            encode_keyword(&ActivityExecutionStatus::go_name_of(info.status)),
        );
        base.search_attributes = Some(attrs);
        base.task_queue = info.task_queue;
        base.execution_time = time_value(info.execution_time.as_ref());
        Ok(true)
    }
}
