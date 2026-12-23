//! `go/common/persistence/task_manager.go`.

use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::server::api::persistence::v1::{
    AllocatedTaskInfo, TaskQueueInfo, TaskQueueUserData,
};

use super::{Call, Calls};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::serialization::{Stored, decode, encode};
use crate::store::TaskStore;
use crate::time::{self, Time};
use crate::types::{
    self, CompleteTasksLessThanRequest, CreateTask, CreateTasksResponse, DeleteTaskQueueRequest,
    GetTaskQueueRequest, GetTasksRequest, ListTaskQueueRequest,
    ListTaskQueueUserDataEntriesRequest, TaskQueueUserDataUpdate,
};

#[derive(Clone, Debug, PartialEq)]
pub struct PersistedTaskQueueInfo {
    pub range_id: i64,
    pub info: Stored<TaskQueueInfo>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListTaskQueueResponse {
    pub items: Vec<PersistedTaskQueueInfo>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct NewTask {
    pub task: AllocatedTaskInfo,
    pub subqueue: u32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetTasksResponse {
    pub tasks: Vec<AllocatedTaskInfo>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VersionedUserData {
    pub version: i64,
    pub data: Stored<TaskQueueUserData>,
}

#[derive(Clone, Debug)]
pub struct UserDataUpdate {
    /// The version is that of the row to replace; 0 creates it.
    pub user_data: VersionedUserData,
    pub build_ids_added: Vec<String>,
    pub build_ids_removed: Vec<String>,
}

/// What became of one update. A failed request returns this too, because one conflicting task queue
/// fails the updates of all.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UserDataUpdateOutcome {
    pub applied: bool,
    pub conflicting: bool,
    pub conflict_version: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListUserDataResponse {
    pub entries: Vec<(String, VersionedUserData)>,
    pub next_page_token: Vec<u8>,
}

/// Manages the classic tables or the fairness (v2) ones, depending on its store.
#[derive(Clone)]
pub struct TaskManager {
    store: Arc<dyn TaskStore>,
    calls: Calls,
}

impl TaskManager {
    pub fn new(store: Arc<dyn TaskStore>, calls: Calls) -> Self {
        Self { store, calls }
    }

    pub fn name(&self) -> &str {
        self.store.name()
    }

    pub async fn create_task_queue(
        &self,
        range_id: i64,
        info: &Stored<TaskQueueInfo>,
    ) -> Result<()> {
        check_times(info, info.expiry_time.is_some())?;
        let request = types::CreateTaskQueueRequest {
            namespace_id: info.namespace_id.clone(),
            task_queue: info.name.clone(),
            task_type: info.task_type,
            range_id,
            task_queue_info: info.to_blob()?,
            task_queue_kind: info.kind,
            expiry_time: expiry(info.expiry_time.as_ref())?,
        };
        self.calls
            .run(Call::new("CreateTaskQueue"), || {
                self.store.create_task_queue(&request)
            })
            .await
    }

    pub async fn get_task_queue(
        &self,
        request: &GetTaskQueueRequest,
    ) -> Result<PersistedTaskQueueInfo> {
        let response = self
            .calls
            .run(Call::new("GetTaskQueue"), || {
                self.store.get_task_queue(request)
            })
            .await?;
        Ok(PersistedTaskQueueInfo {
            range_id: response.range_id,
            info: Stored::from_blob(&response.task_queue_info)?,
        })
    }

    /// Writes the metadata if the task queue still has the previous range ID.
    pub async fn update_task_queue(
        &self,
        range_id: i64,
        info: &Stored<TaskQueueInfo>,
        prev_range_id: i64,
    ) -> Result<()> {
        let exclusive = info.exclusive_worker_assignment.is_some();
        check_times(info, exclusive || info.expiry_time.is_some())?;
        let request = types::UpdateTaskQueueRequest {
            namespace_id: info.namespace_id.clone(),
            task_queue: info.name.clone(),
            task_type: info.task_type,
            range_id,
            task_queue_info: info.to_blob()?,
            task_queue_kind: info.kind,
            expiry_time: if exclusive {
                None
            } else {
                expiry(info.expiry_time.as_ref())?
            },
            prev_range_id,
        };
        self.calls
            .run(Call::new("UpdateTaskQueue"), || {
                self.store.update_task_queue(&request)
            })
            .await
    }

    pub async fn list_task_queue(
        &self,
        request: &ListTaskQueueRequest,
    ) -> Result<ListTaskQueueResponse> {
        let response = self
            .calls
            .run(Call::new("ListTaskQueue"), || {
                self.store.list_task_queue(request)
            })
            .await?;
        Ok(ListTaskQueueResponse {
            items: response
                .items
                .iter()
                .map(|item| {
                    Ok(PersistedTaskQueueInfo {
                        range_id: item.range_id,
                        info: Stored::from_blob(&item.task_queue_info)?,
                    })
                })
                .collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    pub async fn delete_task_queue(&self, request: &DeleteTaskQueueRequest) -> Result<()> {
        self.calls
            .run(Call::new("DeleteTaskQueue"), || {
                self.store.delete_task_queue(request)
            })
            .await
    }

    /// Writes tasks if the task queue still has the range ID of `queue`. With `update_metadata`,
    /// also sets its update time and writes the metadata; the response tells if that happened.
    pub async fn create_tasks(
        &self,
        queue: &mut PersistedTaskQueueInfo,
        tasks: &[NewTask],
        update_metadata: bool,
    ) -> Result<CreateTasksResponse> {
        let task_queue_info = if update_metadata {
            queue.info.last_update_time = Some(time::to_proto(time::now()));
            queue.info.to_blob()?
        } else {
            DataBlob::default()
        };
        let request = types::CreateTasksRequest {
            namespace_id: queue.info.namespace_id.clone(),
            task_queue: queue.info.name.clone(),
            task_type: queue.info.task_type,
            range_id: queue.range_id,
            task_queue_info,
            tasks: tasks
                .iter()
                .map(|new| {
                    let data = new.task.data.as_ref();
                    Ok(CreateTask {
                        task_pass: new.task.task_pass,
                        task_id: new.task.task_id,
                        expiry_time: expiry(data.and_then(|d| d.expiry_time.as_ref()))?,
                        task: encode(&new.task),
                        subqueue: new.subqueue,
                    })
                })
                .collect::<Result<_>>()?,
            update_metadata,
        };
        self.calls
            .run(Call::new("CreateTasks"), || {
                self.store.create_tasks(&request)
            })
            .await
    }

    pub async fn get_tasks(&self, request: &GetTasksRequest) -> Result<GetTasksResponse> {
        // Go compares only the IDs, so a range over several passes must also have ascending IDs.
        if request.inclusive_min_task_id >= request.exclusive_max_task_id {
            return Ok(GetTasksResponse::default());
        }
        self.calls
            .run(Call::new("GetTasks"), || async {
                let response = self.store.get_tasks(request).await?;
                let tasks = response.tasks.iter().map(|blob| {
                    decode(blob).map_err(|e| {
                        PersistenceError::Unavailable(format!(
                            "GetTasks failed to deserialize task: {e}"
                        ))
                    })
                });
                Ok(GetTasksResponse {
                    tasks: tasks.collect::<Result<_>>()?,
                    next_page_token: response.next_page_token,
                })
            })
            .await
    }

    /// The number of deleted tasks, or `UNKNOWN_NUM_ROWS_AFFECTED`.
    pub async fn complete_tasks_less_than(
        &self,
        request: &CompleteTasksLessThanRequest,
    ) -> Result<i64> {
        self.calls
            .run(Call::new("CompleteTasksLessThan"), || {
                self.store.complete_tasks_less_than(request)
            })
            .await
    }

    pub async fn get_task_queue_user_data(
        &self,
        namespace_id: &str,
        task_queue: &str,
    ) -> Result<VersionedUserData> {
        let row = self
            .calls
            .run(Call::new("GetTaskQueueUserData"), || {
                self.store
                    .get_task_queue_user_data(namespace_id, task_queue)
            })
            .await?;
        Ok(VersionedUserData {
            version: row.version,
            data: Stored::from_blob(&row.user_data)?,
        })
    }

    /// Applies all updates or none. The outcomes tell which one conflicted.
    pub async fn update_task_queue_user_data(
        &self,
        namespace_id: &str,
        updates: &BTreeMap<String, UserDataUpdate>,
    ) -> (Result<()>, BTreeMap<String, UserDataUpdateOutcome>) {
        let store_updates = updates
            .iter()
            .map(|(task_queue, update)| {
                Ok((
                    task_queue.clone(),
                    TaskQueueUserDataUpdate {
                        version: update.user_data.version,
                        user_data: update.user_data.data.to_blob()?,
                        build_ids_added: update.build_ids_added.clone(),
                        build_ids_removed: update.build_ids_removed.clone(),
                        ..Default::default()
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>();
        let store_updates = match store_updates {
            Ok(updates) => updates,
            Err(e) => return (Err(e), BTreeMap::new()),
        };
        // The store reports outcomes in the request, so each attempt has its own.
        let last = std::sync::Mutex::new(BTreeMap::new());
        let result = self
            .calls
            .run(Call::new("UpdateTaskQueueUserData"), || async {
                let mut request = types::UpdateTaskQueueUserDataRequest {
                    namespace_id: namespace_id.to_owned(),
                    updates: store_updates.clone(),
                };
                let result = self.store.update_task_queue_user_data(&mut request).await;
                let outcomes = request.updates.into_iter().map(|(task_queue, update)| {
                    let outcome = UserDataUpdateOutcome {
                        applied: update.applied,
                        conflicting: update.conflicting,
                        conflict_version: update.conflict_version,
                    };
                    (task_queue, outcome)
                });
                *last.lock().expect("no panic while locked") = outcomes.collect();
                result
            })
            .await;
        (result, last.into_inner().expect("no panic while locked"))
    }

    pub async fn list_task_queue_user_data_entries(
        &self,
        request: &ListTaskQueueUserDataEntriesRequest,
    ) -> Result<ListUserDataResponse> {
        let response = self
            .calls
            .run(Call::new("ListTaskQueueUserDataEntries"), || {
                self.store.list_task_queue_user_data_entries(request)
            })
            .await?;
        Ok(ListUserDataResponse {
            entries: response
                .entries
                .into_iter()
                .map(|entry| {
                    let data = Stored::from_blob(&entry.data)?;
                    let version = entry.version;
                    Ok((entry.task_queue, VersionedUserData { version, data }))
                })
                .collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    pub async fn get_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<Vec<String>> {
        self.calls
            .run(Call::new("GetTaskQueuesByBuildId"), || {
                self.store
                    .get_task_queues_by_build_id(namespace_id, build_id)
            })
            .await
    }

    pub async fn count_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<i64> {
        self.calls
            .run(Call::new("CountTaskQueuesByBuildId"), || {
                self.store
                    .count_task_queues_by_build_id(namespace_id, build_id)
            })
            .await
    }
}

/// Go panics in these cases.
fn check_times(info: &TaskQueueInfo, may_expire: bool) -> Result<()> {
    if info.last_update_time.is_none() {
        return Err(PersistenceError::Internal(
            "LastUpdateTime of the task queue is not set".into(),
        ));
    }
    if !may_expire && info.kind == TaskQueueKind::Sticky as i32 {
        return Err(PersistenceError::Internal(
            "ExpiryTime of the sticky task queue is not set".into(),
        ));
    }
    Ok(())
}

fn expiry(t: Option<&prost_types::Timestamp>) -> Result<Option<Time>> {
    t.map(|t| {
        time::from_proto(t).ok_or_else(|| {
            PersistenceError::InvalidArgument(format!("invalid expiry time {}s", t.seconds))
        })
    })
    .transpose()
}
