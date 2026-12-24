//! Markers of the Go SDK: values that a workflow records, and how a replay finds them again.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use temporal_proto::temporal::api::{
    command::v1::RecordMarkerCommandAttributes,
    common::v1::{Payload, Payloads, SearchAttributes},
    failure::v1::Failure,
    history::v1::MarkerRecordedEventAttributes,
};

use crate::{command::IllegalState, env::Env, flags, value};

pub(crate) const SIDE_EFFECT: &str = "SideEffect";
pub(crate) const VERSION: &str = "Version";
pub(crate) const LOCAL_ACTIVITY: &str = "LocalActivity";
pub(crate) const MUTABLE_SIDE_EFFECT: &str = "MutableSideEffect";

const SIDE_EFFECT_ID: &str = "side-effect-id";
const DATA: &str = "data";
const CHANGE_ID: &str = "change-id";
const VERSION_DATA: &str = "version";
const VERSION_UPSERTED: &str = "version-search-attribute-updated";
const RESULT: &str = "result";
const CALL_COUNTER: &str = "mutable-side-effect-call-counter";

/// The search attribute with the versions of a workflow.
pub(crate) const CHANGE_VERSION: &str = "TemporalChangeVersion";
const CHANGE_VERSION_LIMIT: usize = 2_048;
const DEFAULT_VERSION: i32 = -1;

type Details = BTreeMap<String, Payloads>;
type Result<T, E = IllegalState> = std::result::Result<T, E>;

/// Go sends no message at all for a call without arguments.
pub(crate) fn arguments(input: impl IntoIterator<Item = Payload>) -> Option<Payloads> {
    let payloads: Vec<_> = input.into_iter().collect();
    (!payloads.is_empty()).then_some(Payloads { payloads })
}

fn json<T: Serialize + ?Sized>(data: &T) -> Payloads {
    value::single(value::json(data))
}

fn marker<const N: usize>(
    name: &str,
    details: [(&str, Payloads); N],
) -> RecordMarkerCommandAttributes {
    RecordMarkerCommandAttributes {
        marker_name: name.to_owned(),
        details: details.map(|(key, data)| (key.to_owned(), data)).into(),
        ..Default::default()
    }
}

// Side effects

pub(crate) fn recorded_side_effect(env: &mut Env, id: i64) -> Result<Option<Payloads>> {
    if !env.replaying {
        return Ok(None);
    }
    let recorded = env.side_effects.remove(&id);
    if recorded.is_none() {
        let known: Vec<_> = env.side_effects.keys().map(ToString::to_string).collect();
        return Err(IllegalState(format!(
            "[TMPRL1100] No cached result found for side effectID={id}. KnownSideEffects=[{}]",
            known.join(" ")
        )));
    }
    Ok(recorded)
}

pub(crate) fn record_side_effect(env: &mut Env, id: i64, data: Payloads) -> Result<()> {
    let attributes = marker(SIDE_EFFECT, [(SIDE_EFFECT_ID, json(&id)), (DATA, data)]);
    env.commands
        .record_marker(format!("{SIDE_EFFECT}_{id}"), attributes, None)
}

/// The number of this call, and what the last marker before it recorded.
pub(crate) fn recorded_mutable_side_effect(
    env: &mut Env,
    id: &str,
) -> Result<(i64, Option<Payloads>)> {
    let calls = env
        .mutable_side_effect_calls
        .entry(id.to_owned())
        .or_default();
    *calls += 1;
    let call = *calls;
    let recorded = env.mutable_side_effects.get_mut(id).and_then(|recorded| {
        let last = *recorded.range(..=call).next_back()?.0;
        // The older ones are never needed again.
        *recorded = recorded.split_off(&last);
        recorded.get(&last).cloned()
    });
    if recorded.is_none() && env.replaying {
        return Err(IllegalState(format!(
            "[TMPRL1100] Non deterministic workflow code change detected. MutableSideEffect API call \
             doesn't have a correspondent event in the workflow history. MutableSideEffect ID: {id}"
        )));
    }
    Ok((call, recorded))
}

pub(crate) fn record_mutable_side_effect(
    env: &mut Env,
    id: &str,
    call: i64,
    data: Payloads,
) -> Result<()> {
    let position = format!("{id}_{}", env.commands.next_id()?);
    let nested = Payloads {
        payloads: vec![value::json(id), value::message(&data)],
    };
    let attributes = marker(
        MUTABLE_SIDE_EFFECT,
        [
            (SIDE_EFFECT_ID, json(&position)),
            (DATA, nested),
            (CALL_COUNTER, json(&call)),
        ],
    );
    env.commands.record_marker(
        format!("{MUTABLE_SIDE_EFFECT}_{position}"),
        attributes,
        None,
    )?;
    env.mutable_side_effects
        .entry(id.to_owned())
        .or_default()
        .insert(call, data);
    Ok(())
}

// Versions

pub(crate) fn get_version(env: &mut Env, change_id: &str, min: i32, max: i32) -> Result<i32> {
    let known = env.versions.get(change_id).copied();
    let version = match known {
        Some(version) => version,
        None if env.replaying => DEFAULT_VERSION,
        None => {
            record_version(env, change_id, max)?;
            max
        }
    };
    if version < min {
        return Err(IllegalState(format!(
            "[TMPRL1100] Workflow code removed support of version {version}. for \"{change_id}\" \
             changeID. The oldest supported version is {min}"
        )));
    }
    if version > max {
        return Err(IllegalState(format!(
            "[TMPRL1100] Workflow code is too old to support version {version} for \"{change_id}\" \
             changeID. The maximum supported version is {max}"
        )));
    }
    env.versions.insert(change_id.to_owned(), version);
    Ok(version)
}

fn record_version(env: &mut Env, change_id: &str, version: i32) -> Result<()> {
    let newest = format!("{change_id}-{version}");
    let mut versions = vec![newest.clone()];
    versions.extend(
        env.versions
            .iter()
            .map(|(id, version)| format!("{id}-{version}")),
    );
    let attribute = value::json(&versions);
    let too_long = env.try_use(flags::LIMIT_CHANGE_VERSION_SIZE)
        && attribute.data.len() >= CHANGE_VERSION_LIMIT;

    let mut attributes = marker(
        VERSION,
        [(CHANGE_ID, json(change_id)), (VERSION_DATA, json(&version))],
    );
    if too_long {
        tracing::warn!(
            patch = newest,
            "No search attribute for the change, it would be too long"
        );
        attributes
            .details
            .insert(VERSION_UPSERTED.to_owned(), json(&false));
    }
    env.commands
        .record_marker(format!("{VERSION}_{change_id}"), attributes, None)?;
    if !too_long {
        let upsert = SearchAttributes {
            indexed_fields: [(CHANGE_VERSION.to_owned(), attribute)].into(),
        };
        env.merge_search_attributes(Some(&upsert));
        env.commands.upsert_search_attributes(newest, upsert)?;
    }
    Ok(())
}

// Local activities

/// Field names and their order are Go's.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub(crate) struct LocalActivityData {
    #[serde(rename = "ActivityID")]
    pub activity_id: String,
    pub activity_type: String,
    /// RFC 3339.
    pub replay_time: String,
    pub attempt: i32,
    /// Nanoseconds.
    pub backoff: i64,
}

pub(crate) fn local_activity(
    data: &LocalActivityData,
    result: Option<Payloads>,
    failure: Option<Failure>,
) -> MarkerRecordedEventAttributes {
    let mut details = Details::from([(DATA.to_owned(), json(data))]);
    if failure.is_none()
        && let Some(result) = result
    {
        details.insert(RESULT.to_owned(), result);
    }
    MarkerRecordedEventAttributes {
        marker_name: LOCAL_ACTIVITY.to_owned(),
        details,
        failure,
        ..Default::default()
    }
}

/// What a marker event says.
#[derive(Debug, PartialEq)]
pub(crate) enum Marker {
    SideEffect {
        id: i64,
        data: Payloads,
    },
    Version {
        change_id: String,
        version: i32,
        upserted: bool,
    },
    LocalActivity {
        data: LocalActivityData,
        result: Option<Payloads>,
    },
    MutableSideEffect {
        position: String,
        id: String,
        data: Payloads,
        call: Option<i64>,
    },
}

fn part<'a>(details: &'a Details, key: &str) -> Result<&'a Payloads, String> {
    details
        .get(key)
        .ok_or_else(|| format!("key \"{key}\": marker key is missing in details"))
}

fn decoded<T>(data: &Payloads) -> Result<T, String>
where
    T: Default + serde::de::DeserializeOwned,
{
    value::from_json(value::first(Some(data))).map_err(|e| e.to_string())
}

pub(crate) fn read(
    event_id: i64,
    attributes: &MarkerRecordedEventAttributes,
) -> Result<Marker, String> {
    let name = attributes.marker_name.as_str();
    read_details(name, &attributes.details)
        .map_err(|error| format!("marker name \"{name}\" for eventId {event_id}: {error}"))
}

fn read_details(name: &str, details: &Details) -> Result<Marker, String> {
    if details.is_empty() {
        return Err("marker details are nil".to_owned());
    }
    match name {
        SIDE_EFFECT => {
            let id = part(details, SIDE_EFFECT_ID)?;
            let data = part(details, DATA)?.clone();
            Ok(Marker::SideEffect {
                id: decoded(id).unwrap_or_default(),
                data,
            })
        }
        VERSION => {
            let change_id = part(details, CHANGE_ID)?;
            let version = part(details, VERSION_DATA)?;
            Ok(Marker::Version {
                change_id: decoded(change_id).unwrap_or_default(),
                version: decoded(version).unwrap_or_default(),
                upserted: details
                    .get(VERSION_UPSERTED)
                    .is_none_or(|p| decoded(p).unwrap_or(true)),
            })
        }
        LOCAL_ACTIVITY => Ok(Marker::LocalActivity {
            data: decoded(part(details, DATA)?)?,
            result: details.get(RESULT).cloned(),
        }),
        MUTABLE_SIDE_EFFECT => {
            let position = decoded(part(details, SIDE_EFFECT_ID)?)?;
            let data = part(details, DATA)?;
            Ok(Marker::MutableSideEffect {
                position,
                id: decoded(data)?,
                data: value::to_message(data.payloads.get(1)).map_err(|e| e.to_string())?,
                call: details.get(CALL_COUNTER).map(decoded).transpose()?,
            })
        }
        _ => Err("unknown marker name".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::command::v1::command::Attributes;

    use super::*;
    use crate::env::Info;

    fn event(env: &mut Env) -> MarkerRecordedEventAttributes {
        let command = env.commands.take(true).remove(0);
        let Some(Attributes::RecordMarkerCommandAttributes(marker)) = command.attributes else {
            panic!("no marker");
        };
        MarkerRecordedEventAttributes {
            marker_name: marker.marker_name,
            details: marker.details,
            failure: marker.failure,
            ..Default::default()
        }
    }

    fn env() -> Env {
        let mut env = Env::new(Info::default(), true);
        env.commands.workflow_task_started(3);
        env
    }

    #[test]
    fn markers_are_read_as_they_were_written() {
        let data = json("value");
        record_side_effect(&mut env(), 1, data.clone()).unwrap();
        let mut env = env();
        record_side_effect(&mut env, 1, data.clone()).unwrap();
        let expected = Marker::SideEffect {
            id: 1,
            data: data.clone(),
        };
        assert_eq!(read(5, &event(&mut env)), Ok(expected));

        assert_eq!(recorded_mutable_side_effect(&mut env, "x"), Ok((1, None)));
        record_mutable_side_effect(&mut env, "x", 1, data.clone()).unwrap();
        assert_eq!(
            recorded_mutable_side_effect(&mut env, "x"),
            Ok((2, Some(data.clone())))
        );
        let expected = Marker::MutableSideEffect {
            position: "x_6".to_owned(),
            id: "x".to_owned(),
            data,
            call: Some(1),
        };
        assert_eq!(read(6, &event(&mut env)), Ok(expected));
    }

    #[test]
    fn a_version_comes_with_a_search_attribute() {
        let mut env = env();
        assert_eq!(get_version(&mut env, "a", -1, 2), Ok(2));
        assert_eq!(get_version(&mut env, "a", 1, 3), Ok(2));
        assert_eq!(env.commands.next_id(), Ok(7));
        assert!(get_version(&mut env, "a", 3, 3).is_err());
        let expected = Marker::Version {
            change_id: "a".to_owned(),
            version: 2,
            upserted: true,
        };
        assert_eq!(read(5, &event(&mut env)), Ok(expected));
        env.replaying = true;
        assert_eq!(get_version(&mut env, "older", -1, 1), Ok(-1));
    }

    #[test]
    fn damaged_markers_have_gos_errors() {
        let mut attributes = marker(SIDE_EFFECT, [(DATA, json("x"))]);
        let mut event = MarkerRecordedEventAttributes {
            marker_name: attributes.marker_name,
            details: std::mem::take(&mut attributes.details),
            ..Default::default()
        };
        assert_eq!(
            read(5, &event).unwrap_err(),
            "marker name \"SideEffect\" for eventId 5: key \"side-effect-id\": marker key is missing \
             in details"
        );
        event.details.clear();
        assert!(
            read(5, &event)
                .unwrap_err()
                .ends_with("marker details are nil")
        );
    }
}
