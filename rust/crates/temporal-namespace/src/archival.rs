//! The archival settings of the cluster (`common/archiver/archival_metadata.go`), and changes of those
//! of a namespace (`common/namespace/archival_config_state_machine.go`).

use std::sync::Arc;

use temporal_common::{error::ServiceError, go::Value};
use temporal_config::{
    ARCHIVAL_DISABLED, ARCHIVAL_ENABLED, ARCHIVAL_PAUSED, Archival, ArchivalNamespaceDefaults,
    ArchivalStateDefaults, ArchivalTarget,
};
use temporal_dynamicconfig::{Collection, Global, Property, Setting, convert::FromValue, keys};
use temporal_proto::temporal::api::enums::v1::ArchivalState;

/// Whether the cluster archives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClusterState {
    Disabled,
    /// Works like `Disabled`, as in Go.
    Paused,
    Enabled,
}

impl ClusterState {
    fn parse(state: &str) -> Result<Self, String> {
        match state.to_lowercase().trim() {
            "" | ARCHIVAL_DISABLED => Ok(Self::Disabled),
            ARCHIVAL_PAUSED => Ok(Self::Paused),
            ARCHIVAL_ENABLED => Ok(Self::Enabled),
            state => Err(format!(
                r#"invalid archival state of {state} for cluster, valid states are: {{"", "disabled", "paused", "enabled"}}"#
            )),
        }
    }
}

fn parse_default_state(state: &str) -> Result<ArchivalState, String> {
    match state.to_lowercase().trim() {
        "" | ARCHIVAL_DISABLED => Ok(ArchivalState::Disabled),
        ARCHIVAL_ENABLED => Ok(ArchivalState::Enabled),
        state => Err(format!(
            r#"invalid archival state of {state} for namespace, valid states are: {{"", "disabled", "enabled"}}"#
        )),
    }
}

fn optional<T: FromValue>(value: &Value) -> Result<Option<T>, String> {
    T::from_value(value).map(Some)
}

/// The settings with the static configuration as their default. `None` means that nothing valid is
/// configured dynamically.
static HISTORY_STATE: Setting<Option<String>, Global> =
    Setting::with_converter(keys::HISTORY_ARCHIVAL_STATE.key(), optional, || None, "");
static VISIBILITY_STATE: Setting<Option<String>, Global> =
    Setting::with_converter(keys::VISIBILITY_ARCHIVAL_STATE.key(), optional, || None, "");
static READ_HISTORY: Setting<Option<bool>, Global> = Setting::with_converter(
    keys::ENABLE_READ_FROM_HISTORY_ARCHIVAL.key(),
    optional,
    || None,
    "",
);
static READ_VISIBILITY: Setting<Option<bool>, Global> = Setting::with_converter(
    keys::ENABLE_READ_FROM_VISIBILITY_ARCHIVAL.key(),
    optional,
    || None,
    "",
);

/// The settings of the cluster for one kind of archive.
#[derive(Clone, Debug)]
pub struct ClusterArchival {
    static_state: ClusterState,
    dynamic_state: Property<Option<String>, Global>,
    read: (bool, Property<Option<bool>, Global>),
    default_state: ArchivalState,
    default_uri: String,
}

impl ClusterArchival {
    fn new(
        target: &ArchivalTarget,
        dynamic_state: Property<Option<String>, Global>,
        read: Property<Option<bool>, Global>,
        defaults: &ArchivalStateDefaults,
    ) -> Result<Self, String> {
        Ok(Self {
            static_state: ClusterState::parse(&target.state)?,
            dynamic_state,
            read: (target.enable_read, read),
            default_state: parse_default_state(&defaults.state)?,
            default_uri: defaults.uri.clone(),
        })
    }

    /// The dynamic setting can only turn off what the static configuration enables, because there are
    /// no archivers otherwise.
    pub fn state(&self) -> ClusterState {
        if self.static_state != ClusterState::Enabled {
            return self.static_state;
        }
        self.dynamic_state.get().map_or(self.static_state, |state| {
            ClusterState::parse(&state).unwrap_or(ClusterState::Disabled)
        })
    }

    pub fn static_state(&self) -> ClusterState {
        self.static_state
    }

    pub fn is_enabled(&self) -> bool {
        self.state() == ClusterState::Enabled
    }

    pub fn is_read_enabled(&self) -> bool {
        let (default, setting) = &self.read;
        self.is_enabled() && setting.get().unwrap_or(*default)
    }

    pub fn default_state(&self) -> ArchivalState {
        self.default_state
    }

    pub fn default_uri(&self) -> &str {
        &self.default_uri
    }
}

/// `archiver.ArchivalMetadata`.
#[derive(Clone, Debug)]
pub struct ArchivalMetadata {
    pub history: ClusterArchival,
    pub visibility: ClusterArchival,
}

impl ArchivalMetadata {
    /// Fails if the configuration has an unknown state, where Go panics.
    pub fn new(
        config: &Arc<Collection>,
        archival: &Archival,
        defaults: &ArchivalNamespaceDefaults,
    ) -> Result<Self, String> {
        Ok(Self {
            history: ClusterArchival::new(
                &archival.history,
                HISTORY_STATE.get(config),
                READ_HISTORY.get(config),
                &defaults.history,
            )?,
            visibility: ClusterArchival::new(
                &archival.visibility,
                VISIBILITY_STATE.get(config),
                READ_VISIBILITY.get(config),
                &defaults.visibility,
            )?,
        })
    }
}

/// Once set, the URI cannot change. Enabled archival needs a URI.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivalConfigState {
    pub state: ArchivalState,
    pub uri: String,
}

/// A requested change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivalConfigEvent {
    /// Used if archival gets enabled without any URI.
    pub default_uri: String,
    /// Empty if the user did not set it.
    pub uri: String,
    /// `Unspecified` if the user did not set it.
    pub state: ArchivalState,
}

impl ArchivalConfigState {
    pub fn never_enabled() -> Self {
        Self {
            state: ArchivalState::Disabled,
            uri: String::new(),
        }
    }

    fn validate(&self) -> Result<(), ServiceError> {
        if self.state == ArchivalState::Enabled && self.uri.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Encountered illegal state: archival is enabled but URI is not set (should be impossible)",
            ));
        }
        Ok(())
    }

    /// The state after `event`, and whether it differs from this one.
    pub fn next(
        &self,
        event: &ArchivalConfigEvent,
        validate_uri: impl FnOnce(&str) -> Result<(), ServiceError>,
    ) -> Result<(Self, bool), ServiceError> {
        self.validate()?;
        if event.default_uri.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Encountered illegal event: default URI is not set (should be impossible)",
            ));
        }
        if !self.uri.is_empty() && !event.uri.is_empty() && self.uri != event.uri {
            return Err(ServiceError::invalid_argument(
                "Cannot update existing archival URI",
            ));
        }
        if self.state == ArchivalState::Unspecified {
            return Err(ServiceError::invalid_argument(
                "Encountered current state and event that cannot be handled (should be impossible)",
            ));
        }
        let state = match event.state {
            ArchivalState::Unspecified => self.state,
            state => state,
        };
        let uri = if !self.uri.is_empty() {
            &self.uri
        } else if event.uri.is_empty() && state == ArchivalState::Enabled {
            &event.default_uri
        } else {
            &event.uri
        };
        let next = Self {
            state,
            uri: uri.clone(),
        };
        if !next.uri.is_empty() {
            validate_uri(&next.uri)?;
        }
        let changed = next != *self;
        Ok((next, changed))
    }
}

#[cfg(test)]
mod tests {
    use ArchivalState::{Disabled, Enabled, Unspecified};
    use temporal_dynamicconfig::{ConstrainedValue, Constraints, StaticClient, Values};

    use super::*;

    fn metadata(state: &str, dynamic: &[(&str, Value)]) -> ArchivalMetadata {
        let values = dynamic.iter().map(|(key, value)| {
            let value = ConstrainedValue::new(Constraints::default(), value.clone());
            (key.to_lowercase(), Arc::new(Values::from(vec![value])))
        });
        let config = Collection::new(Arc::new(StaticClient::new(values.collect())));
        let target = ArchivalTarget {
            state: state.into(),
            enable_read: true,
            ..Default::default()
        };
        let archival = Archival {
            history: target.clone(),
            visibility: target,
        };
        let defaults = ArchivalStateDefaults {
            state: " Enabled".into(),
            uri: "uri".into(),
        };
        let defaults = ArchivalNamespaceDefaults {
            history: defaults,
            visibility: ArchivalStateDefaults::default(),
        };
        ArchivalMetadata::new(&config, &archival, &defaults).unwrap()
    }

    #[test]
    fn cluster_settings() {
        let state = "system.historyArchivalState";
        let read = "system.enableReadFromHistoryArchival";
        let text = |s: &str| Value::String(s.into());

        let history = metadata("enabled", &[]).history;
        assert!(history.is_enabled() && history.is_read_enabled());
        assert_eq!(
            (history.default_state(), history.default_uri()),
            (Enabled, "uri")
        );

        for (value, expected) in [
            ("disabled", ClusterState::Disabled),
            ("Paused ", ClusterState::Paused),
            ("enabled", ClusterState::Enabled),
            ("other", ClusterState::Disabled),
        ] {
            let metadata = metadata("enabled", &[(state, text(value))]);
            assert_eq!(metadata.history.state(), expected, "{value}");
            let enabled = expected == ClusterState::Enabled;
            assert_eq!(metadata.history.is_read_enabled(), enabled, "{value}");
            assert!(metadata.visibility.is_enabled());
            assert_eq!(metadata.visibility.default_state(), Disabled);
        }

        let no_read = metadata("enabled", &[(read, Value::Bool(false))]);
        assert!(no_read.history.is_enabled() && !no_read.history.is_read_enabled());
        assert!(no_read.visibility.is_read_enabled());

        // Archival cannot be turned on dynamically.
        let disabled = metadata("", &[(state, text("enabled")), (read, Value::Bool(true))]);
        assert_eq!(disabled.history.state(), ClusterState::Disabled);
        assert!(!disabled.history.is_read_enabled());
    }

    #[test]
    fn unknown_states() {
        assert_eq!(
            ClusterState::parse("On").unwrap_err(),
            r#"invalid archival state of on for cluster, valid states are: {"", "disabled", "paused", "enabled"}"#
        );
        assert_eq!(
            parse_default_state("paused").unwrap_err(),
            r#"invalid archival state of paused for namespace, valid states are: {"", "disabled", "enabled"}"#
        );
    }

    fn next(
        state: ArchivalState,
        uri: &str,
        event: ArchivalState,
        event_uri: &str,
        default_uri: &str,
    ) -> Result<(ArchivalState, String, bool), String> {
        let current = ArchivalConfigState {
            state,
            uri: uri.into(),
        };
        let event = ArchivalConfigEvent {
            default_uri: default_uri.into(),
            uri: event_uri.into(),
            state: event,
        };
        current
            .next(&event, |uri| match uri {
                "invalid" => Err(ServiceError::invalid_argument("invalid URI")),
                _ => Ok(()),
            })
            .map(|(next, changed)| (next.state, next.uri, changed))
            .map_err(|error| error.message().to_owned())
    }

    #[test]
    fn transitions() {
        let cases = [
            // Enabled with a URI.
            (Enabled, "foo", Enabled, "foo", Enabled, "foo", false),
            (Enabled, "foo", Enabled, "", Enabled, "foo", false),
            (Enabled, "foo", Disabled, "foo", Disabled, "foo", true),
            (Enabled, "foo", Disabled, "", Disabled, "foo", true),
            (Enabled, "foo", Unspecified, "foo", Enabled, "foo", false),
            (Enabled, "foo", Unspecified, "", Enabled, "foo", false),
            // Disabled with a URI.
            (Disabled, "foo", Enabled, "foo", Enabled, "foo", true),
            (Disabled, "foo", Enabled, "", Enabled, "foo", true),
            (Disabled, "foo", Disabled, "foo", Disabled, "foo", false),
            (Disabled, "foo", Disabled, "", Disabled, "foo", false),
            (Disabled, "foo", Unspecified, "foo", Disabled, "foo", false),
            (Disabled, "foo", Unspecified, "", Disabled, "foo", false),
            // Never enabled.
            (Disabled, "", Enabled, "foo", Enabled, "foo", true),
            (Disabled, "", Enabled, "", Enabled, "bar", true),
            (Disabled, "", Disabled, "foo", Disabled, "foo", true),
            (Disabled, "", Disabled, "", Disabled, "", false),
            (Disabled, "", Unspecified, "foo", Disabled, "foo", true),
            (Disabled, "", Unspecified, "", Disabled, "", false),
        ];
        for (state, uri, event, event_uri, want, want_uri, changed) in cases {
            assert_eq!(
                next(state, uri, event, event_uri, "bar"),
                Ok((want, want_uri.to_owned(), changed)),
                "{state:?} {uri:?} {event:?} {event_uri:?}"
            );
        }
    }

    #[test]
    fn errors() {
        let error = |result: Result<_, String>| result.unwrap_err();
        assert!(error(next(Enabled, "", Enabled, "", "bar")).contains("illegal state"));
        assert!(error(next(Disabled, "", Enabled, "", "")).contains("illegal event"));
        assert!(error(next(Unspecified, "", Enabled, "", "bar")).contains("cannot be handled"));
        assert_eq!(
            error(next(Enabled, "foo", Enabled, "other", "bar")),
            "Cannot update existing archival URI"
        );
        assert_eq!(
            error(next(Disabled, "", Enabled, "invalid", "bar")),
            "invalid URI"
        );
    }
}
