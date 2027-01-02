//! Admin view of the state of a run (`api/describemutablestate`).

use std::collections::BTreeMap;

use temporal_persistence::manager::execution::WorkflowMutableState;
use temporal_persistence::serialization::Stored;
use temporal_persistence::types::workflow_archetype_id;
use temporal_proto::temporal::server::api::historyservice::v1::{
    DescribeMutableStateRequest, DescribeMutableStateResponse,
};
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use super::{WorkflowApi, key, validate_namespace};
use crate::error::{Error, Result};

impl WorkflowApi {
    pub async fn describe_mutable_state(
        &self,
        req: DescribeMutableStateRequest,
    ) -> Result<DescribeMutableStateResponse> {
        validate_namespace(&req.namespace_id)?;
        let scheduler = req.archetype_id == temporal_chasm::scheduler::archetype();
        if !scheduler && ![0, workflow_archetype_id()].contains(&req.archetype_id) {
            return Err(Error::NotPorted("mutable state of standalone components"));
        }
        let shard = self.shard()?;
        let key = key(req.namespace_id, req.execution)?;
        let settings = (self.settings)(&key.namespace_id);
        // Go's lease loads the state too, so the cached state is never missing.
        let mut lease = if scheduler {
            if key.run_id.is_empty() || key.workflow_id.is_empty() {
                return Err(Error::invalid_argument("missing scheduler execution"));
            }
            self.any_run(&shard, &key, req.archetype_id).await?
        } else {
            self.located(&shard, key, None).await?
        };
        let cached = record_to_proto(lease.state().expect("loaded").to_record());
        if !req.skip_force_reload {
            lease.clear();
            lease = lease.load_ready(shard, settings).await?;
        }
        let state = lease.state().expect("loaded");
        let response = DescribeMutableStateResponse {
            cache_mutable_state: Some(cached),
            database_mutable_state: Some(record_to_proto(state.to_record())),
            current_storage_usage: state.current_storage_usage(),
        };
        lease.release()?;
        Ok(response)
    }
}

fn messages<K: Ord, T>(stored: BTreeMap<K, Stored<T>>) -> BTreeMap<K, T> {
    let messages = stored.into_iter();
    messages
        .map(|(id, info)| (id, info.into_message()))
        .collect()
}

pub(crate) fn record_to_proto(record: WorkflowMutableState) -> pb::WorkflowMutableState {
    let nodes = record.chasm_nodes.into_iter().map(|(path, node)| {
        let node = pb::ChasmNode {
            metadata: Some(node.metadata.into_message()),
            data: node.data.map(Into::into),
        };
        (path, node)
    });
    let buffered = record.buffered_events.into_iter();
    pb::WorkflowMutableState {
        activity_infos: messages(record.activity_infos),
        timer_infos: messages(record.timer_infos),
        child_execution_infos: messages(record.child_execution_infos),
        request_cancel_infos: messages(record.request_cancel_infos),
        signal_infos: messages(record.signal_infos),
        chasm_nodes: nodes.collect(),
        signal_requested_ids: record.signal_requested_ids.into_iter().collect(),
        execution_info: Some(record.execution_info.into_message()),
        execution_state: Some(record.execution_state.into_message()),
        next_event_id: record.next_event_id,
        buffered_events: buffered.map(Stored::into_message).collect(),
        checksum: record.checksum,
    }
}
