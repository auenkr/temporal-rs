//! Changes of a namespace's archival settings
//! (`common/namespace/archival_config_state_machine.go`).

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::enums::v1::ArchivalState;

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

    use super::*;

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
