//! `go/common/persistence/shard_manager.go`.

use std::sync::Arc;

use temporal_proto::temporal::server::api::persistence::v1::ShardInfo;

use super::{Call, Calls};
use crate::error::Result;
use crate::serialization::{Stored, encode};
use crate::store::ShardStore;
use crate::time;
use crate::types::{AssertShardOwnershipRequest, GetOrCreateShardRequest, UpdateShardRequest};

#[derive(Clone)]
pub struct ShardManager {
    store: Arc<dyn ShardStore>,
    calls: Calls,
}

impl ShardManager {
    pub fn new(store: Arc<dyn ShardStore>, calls: Calls) -> Self {
        Self { store, calls }
    }

    pub fn name(&self) -> &str {
        self.store.name()
    }

    /// `initial` is the info of the shard if it does not exist yet.
    pub async fn get_or_create_shard(
        &self,
        shard_id: i32,
        initial: Option<ShardInfo>,
    ) -> Result<Stored<ShardInfo>> {
        let initial = initial.unwrap_or_default();
        let blob = self
            .calls
            .run(Call::new("GetOrCreateShard").shard(shard_id), || {
                let mut info = initial.clone();
                self.store.get_or_create_shard(GetOrCreateShardRequest {
                    shard_id,
                    create_shard_info: Some(Box::new(move || {
                        info.shard_id = shard_id;
                        info.update_time = Some(time::to_proto(time::now()));
                        Ok((info.range_id, encode(&info)))
                    })),
                })
            })
            .await?;
        Stored::from_blob(&blob)
    }

    /// Sets the update time of `info` and writes it if the shard still has the previous range ID.
    pub async fn update_shard(
        &self,
        info: &mut Stored<ShardInfo>,
        previous_range_id: i64,
    ) -> Result<()> {
        info.update_time = Some(time::to_proto(time::now()));
        let request = UpdateShardRequest {
            shard_id: info.shard_id,
            range_id: info.range_id,
            owner: info.owner.clone(),
            shard_info: info.to_blob()?,
            previous_range_id,
        };
        let call = Call::new("UpdateShard").shard(request.shard_id);
        self.calls
            .run(call, || self.store.update_shard(&request))
            .await
    }

    pub async fn assert_shard_ownership(&self, shard_id: i32, range_id: i64) -> Result<()> {
        let request = AssertShardOwnershipRequest { shard_id, range_id };
        let call = Call::new("AssertShardOwnership").shard(shard_id);
        self.calls
            .run(call, || self.store.assert_shard_ownership(&request))
            .await
    }
}
