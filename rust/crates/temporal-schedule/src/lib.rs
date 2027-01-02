//! Schedule specs (`service/worker/scheduler/spec.go` and `calendar.go`): validation, the canonical
//! form, and the search for matching times. The scheduler workflow, the CHASM scheduler and the
//! frontend share this code. Workflow histories depend on its results, so they must equal Go's.

mod calendar;
mod spec;
mod zone;

pub use calendar::{MAX_CALENDAR_YEAR, MIN_CALENDAR_YEAR};
pub use spec::{
    COMPUTE_LIMIT_EXCEEDED, CompiledSpec, ComputeLimitExceeded, DEFAULT_WARN_ITERATIONS, NextTime,
    SPEC_LIMIT_HIT, SpecBuilder, clean_spec, validate_structured_calendar, with_jitter,
};
pub use zone::Location;

/// Why a spec is invalid, in Go's words.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct SpecError(pub(crate) String);

impl From<&str> for SpecError {
    fn from(message: &str) -> Self {
        Self(message.to_owned())
    }
}

impl From<String> for SpecError {
    fn from(message: String) -> Self {
        Self(message)
    }
}
