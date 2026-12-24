//! Options that the scheduler workflow records, so that new defaults and changed configuration do
//! not break running schedules.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use temporal_common::go::Duration;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::value;

use super::version;

/// The names and the order of the fields are those of `TweakablePolicies` in Go. Zero values are
/// what a history has that was written before the field existed.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub(super) struct Tweakables {
    #[serde(with = "nanos")]
    pub default_catchup_window: Duration,
    #[serde(with = "nanos")]
    pub min_catchup_window: Duration,
    /// How long a schedule is kept after it has nothing left to do.
    #[serde(with = "nanos")]
    pub retention_time: Duration,
    /// For pausing on failure.
    pub canceled_terminated_count_as_failures: bool,
    pub always_append_timestamp: bool,
    /// How many times and actions `describe` shows.
    pub future_action_count: i64,
    pub recent_action_count: i64,
    /// The same for the memo, which lists of schedules show.
    pub future_action_count_for_list: i64,
    pub recent_action_count_for_list: i64,
    /// Zero for what the server suggests.
    pub iterations_before_continue_as_new: i64,
    /// Sets no timer while the schedule is paused or out of actions.
    pub sleep_while_paused: bool,
    pub max_buffer_size: i64,
    pub backfills_per_iteration: i64,
    pub allow_zero_sleep: bool,
    pub reuse_timer: bool,
    #[serde(rename = "NextTimeCacheV2Size")]
    pub next_time_cache_v2_size: i64,
    pub spec_field_length_limit: i64,
    pub version: i64,
    pub version_ceiling: i64,
    pub version_ceiling_set: bool,
    #[serde(rename = "EnableCHASMMigration")]
    pub enable_chasm_migration: bool,
    pub migrate_with_running_workflows: bool,
}

mod nanos {
    use super::*;

    pub fn serialize<S: serde::Serializer>(d: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(d.0)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        i64::deserialize(d).map(Duration)
    }
}

impl Tweakables {
    /// `CurrentTweakablePolicies`
    pub fn current() -> Self {
        Self {
            default_catchup_window: Duration::from_hours(365 * 24),
            min_catchup_window: Duration::from_secs(10),
            retention_time: Duration::from_hours(7 * 24),
            always_append_timestamp: true,
            future_action_count: 10,
            recent_action_count: 10,
            future_action_count_for_list: 5,
            recent_action_count_for_list: 5,
            sleep_while_paused: true,
            max_buffer_size: 1000,
            backfills_per_iteration: 10,
            allow_zero_sleep: true,
            reuse_timer: true,
            // Each iteration asks for the times of the list, so 10 iterations share one marker.
            next_time_cache_v2_size: 14,
            spec_field_length_limit: 10,
            version: version::TRIGGER_IMMEDIATELY_TIMESTAMP,
            ..Default::default()
        }
    }

    /// Takes the recorded fields. Go decodes them into the options from before, so the fields that
    /// an old history does not have keep their values.
    pub fn update(&mut self, recorded: &Payloads) -> Result<(), value::DecodeError> {
        let error = |error: serde_json::Error| value::DecodeError(error.to_string());
        let recorded: Map<String, Value> = value::from_json(value::first(Some(recorded)))?;
        let mut fields = serde_json::to_value(&*self).map_err(error)?;
        if let Value::Object(fields) = &mut fields {
            fields.extend(recorded.into_iter().filter(|(_, value)| !value.is_null()));
        }
        *self = serde_json::from_value(fields).map_err(error)?;
        Ok(())
    }

    /// Whether the recorded options are these.
    pub fn is_recorded(&self, recorded: &Payloads) -> bool {
        value::from_json(value::first(Some(recorded))).as_ref() == Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::go::json;

    use super::*;

    #[test]
    fn written_like_go() {
        let json = String::from_utf8(json::to_vec(&Tweakables::current()).unwrap()).unwrap();
        assert_eq!(
            json,
            r#"{"DefaultCatchupWindow":31536000000000000,"MinCatchupWindow":10000000000,"#
                .to_owned()
                + r#""RetentionTime":604800000000000,"CanceledTerminatedCountAsFailures":false,"#
                + r#""AlwaysAppendTimestamp":true,"FutureActionCount":10,"RecentActionCount":10,"#
                + r#""FutureActionCountForList":5,"RecentActionCountForList":5,"#
                + r#""IterationsBeforeContinueAsNew":0,"SleepWhilePaused":true,"#
                + r#""MaxBufferSize":1000,"BackfillsPerIteration":10,"AllowZeroSleep":true,"#
                + r#""ReuseTimer":true,"NextTimeCacheV2Size":14,"SpecFieldLengthLimit":10,"#
                + r#""Version":12,"VersionCeiling":0,"VersionCeilingSet":false,"#
                + r#""EnableCHASMMigration":false,"MigrateWithRunningWorkflows":false}"#
        );
    }

    #[test]
    fn fields_that_are_not_recorded_stay() {
        let mut tweakables = Tweakables::current();
        let old = serde_json::json!({"Version": 3, "ReuseTimer": false, "MaxBufferSize": null});
        let old = value::single(value::json(&old));
        assert!(!tweakables.is_recorded(&old));
        tweakables.update(&old).unwrap();
        let expected = Tweakables {
            version: 3,
            reuse_timer: false,
            ..Tweakables::current()
        };
        assert_eq!(tweakables, expected);
        assert!(expected.is_recorded(&value::single(value::json(&expected))));
    }
}
