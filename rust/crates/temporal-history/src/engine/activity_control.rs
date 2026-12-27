//! Requests of users that pause, reset or change pending activities (`pauseactivity`,
//! `unpauseactivity`, `resetactivity` and `updateactivityoptions`).
use super::activity_options::{Fields, changed, original};
use super::commands::Limits;
use super::updates::loader;
use super::*;
use crate::history_builder::EventAttributes;
use crate::time::{from_proto_duration, to_proto_timestamp};
use crate::workflow::mutable_state::activity_not_found;
use temporal_proto::temporal::api::history::v1::ActivityTaskScheduledEventAttributes as Scheduled;
use temporal_proto::temporal::api::workflowservice::v1::{
    UpdateActivityOptionsRequest, pause_activity_request::Activity as Pause,
    reset_activity_request::Activity as Reset, unpause_activity_request::Activity as Unpause,
    update_activity_options_request::Activity as Change,
};
use temporal_proto::temporal::server::api::persistence::v1::activity_info::{
    PauseInfo,
    pause_info::{Manual, PausedBy},
};

enum Selection {
    Id(String),
    Type(String),
    All,
}

impl From<Pause> for Selection {
    fn from(activity: Pause) -> Self {
        match activity {
            Pause::Id(id) => Self::Id(id),
            Pause::Type(name) => Self::Type(name),
        }
    }
}

impl From<Unpause> for Selection {
    fn from(activity: Unpause) -> Self {
        match activity {
            Unpause::Id(id) => Self::Id(id),
            Unpause::Type(name) => Self::Type(name),
            Unpause::UnpauseAll(_) => Self::All,
        }
    }
}

impl From<Reset> for Selection {
    fn from(activity: Reset) -> Self {
        match activity {
            Reset::Id(id) => Self::Id(id),
            Reset::Type(name) => Self::Type(name),
            Reset::MatchAll(_) => Self::All,
        }
    }
}

impl From<Change> for Selection {
    fn from(activity: Change) -> Self {
        match activity {
            Change::Id(id) => Self::Id(id),
            Change::Type(name) => Self::Type(name),
            Change::MatchAll(_) => Self::All,
        }
    }
}

/// The IDs of the scheduled events and of the activities. It is an error if there are none.
fn select(
    state: &MutableState,
    selection: Option<impl Into<Selection>>,
) -> Result<Vec<(i64, String)>> {
    let selection = selection.ok_or_else(activity_not_found)?.into();
    let activities = state.pending().activities().items().values();
    let selected: Vec<_> = activities
        .filter(|ai| match &selection {
            Selection::Id(id) => ai.activity_id == *id,
            Selection::Type(name) => ai.activity_type.as_ref().is_some_and(|t| t.name == *name),
            Selection::All => true,
        })
        .map(|ai| (ai.scheduled_event_id, ai.activity_id.clone()))
        .collect();
    if selected.is_empty() {
        return Err(activity_not_found());
    }
    Ok(selected)
}

/// Only a reset blames the request for a missing event.
fn without_event(error: Error) -> Error {
    match &error {
        Error::Service(e) if e.message() == "unable to get activity scheduled event" => {
            let message = format!("ActivityTaskScheduledEvent not found, {}", e.message());
            Error::invalid_argument(message)
        }
        _ => error,
    }
}

impl WorkflowApi {
    pub async fn pause_activity(
        &self,
        req: api::PauseActivityRequest,
    ) -> Result<api::PauseActivityResponse> {
        let request = req.frontend_request.unwrap_or_default();
        let shard = self.shard()?;
        let key = key(req.namespace_id, request.execution)?;
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        let info = PauseInfo {
            pause_time: Some(to_proto_timestamp(state.now())),
            paused_by: Some(PausedBy::Manual(Manual {
                identity: request.identity,
                reason: request.reason,
            })),
            request_id: request.request_id,
        };
        for (_, id) in select(state, request.activity)? {
            state.pause_activity(&id, info.clone())?;
        }
        Self::persist_request(shard.as_ref(), lease, false).await?;
        Ok(api::PauseActivityResponse {})
    }

    pub async fn unpause_activity(
        &self,
        req: api::UnpauseActivityRequest,
    ) -> Result<api::UnpauseActivityResponse> {
        let request = req.frontend_request.unwrap_or_default();
        let shard = self.shard()?;
        let key = key(req.namespace_id, request.execution)?;
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        let jitter = from_proto_duration(request.jitter.as_ref());
        for (id, _) in select(state, request.activity)? {
            if state.pending().activity(id).is_some_and(|ai| ai.paused) {
                state.unpause_activity(
                    id,
                    request.reset_attempts,
                    request.reset_heartbeat,
                    jitter,
                )?;
            }
        }
        Self::persist_request(shard.as_ref(), lease, false).await?;
        Ok(api::UnpauseActivityResponse {})
    }

    pub async fn reset_activity(
        &self,
        req: api::ResetActivityRequest,
    ) -> Result<api::ResetActivityResponse> {
        let request = req.frontend_request.unwrap_or_default();
        let shard = self.shard()?;
        let key = key(req.namespace_id, request.execution)?;
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        let events = loader(shard.as_ref());
        let jitter = from_proto_duration(request.jitter.as_ref());
        for (id, activity_id) in select(state, request.activity)? {
            let event = if request.restore_original_options {
                let event = events.activity_scheduled_event(state, id).await;
                Some(event.map_err(without_event)?)
            } else {
                None
            };
            let scheduled = event.as_deref().map(Scheduled::of).transpose()?;
            state.reset_activity(
                &activity_id,
                request.reset_heartbeat,
                request.keep_paused,
                scheduled,
                jitter,
            )?;
        }
        Self::persist_request(shard.as_ref(), lease, false).await?;
        Ok(api::ResetActivityResponse {})
    }

    pub async fn update_activity_options(
        &self,
        req: api::UpdateActivityOptionsRequest,
    ) -> Result<api::UpdateActivityOptionsResponse> {
        let UpdateActivityOptionsRequest {
            execution,
            activity,
            activity_options: from,
            update_mask,
            restore_original,
            ..
        } = req.update_request.unwrap_or_default();
        let fields = update_mask.as_ref().map(Fields::new);
        if restore_original && fields.as_ref().is_some_and(|fields| !fields.is_empty()) {
            return Err(Error::invalid_argument(
                "Both UpdateMask and RestoreOriginal are provided",
            ));
        }
        let shard = self.shard()?;
        let key = key(req.namespace_id, execution)?;
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        let mut activity_options = None;
        if restore_original {
            let events = loader(shard.as_ref());
            for (id, _) in select(state, activity)? {
                let event = events.activity_scheduled_event(state, id).await?;
                let options = original(Scheduled::of(&event)?);
                state.change_activity_options(id, &options)?;
                activity_options = Some(options);
            }
        } else {
            let from =
                from.ok_or_else(|| Error::invalid_argument("ActivityOptions are not provided"))?;
            let Some(fields) = fields else {
                if !matches!(activity, Some(Change::Id(_))) {
                    select(state, activity)?;
                }
                return Err(Error::invalid_argument("UpdateMask is not provided"));
            };
            let limits = Limits::new(&self.dynamic, state.namespace().name());
            for (id, _) in select(state, activity)? {
                let ai = state
                    .pending()
                    .activity(id)
                    .ok_or_else(activity_not_found)?;
                let options = changed(state, ai, &from, &fields, &limits)?;
                state.change_activity_options(id, &options)?;
                activity_options = Some(options);
            }
        }
        Self::persist_request(shard.as_ref(), lease, false).await?;
        Ok(api::UpdateActivityOptionsResponse { activity_options })
    }
}
