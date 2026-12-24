//! Stops calls to a destination that keeps failing (`common/circuitbreaker` and its library
//! `gobreaker`).

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, Utc};
use thiserror::Error;

use crate::clock::{TimeSource, add};
use crate::go::Duration;

const DEFAULT_TIMEOUT: Duration = Duration::MINUTE;
/// The breaker opens when more calls than this failed in a row.
const MAX_CONSECUTIVE_FAILURES: u32 = 5;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    /// Calls that may run at once while the breaker is half-open, and successes that close it. Zero
    /// means one.
    pub max_requests: u32,
    /// How often a closed breaker forgets failures. Never if this is not positive.
    pub interval: Duration,
    /// How long the breaker stays open. A minute if this is not positive.
    pub timeout: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Closed,
    HalfOpen,
    Open,
}

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Closed => "closed",
            Self::HalfOpen => "half-open",
            Self::Open => "open",
        })
    }
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum Rejection {
    #[error("circuit breaker is open")]
    Open,
    #[error("too many requests")]
    TooManyRequests,
}

type OnChange = Box<dyn Fn(State, State) + Send + Sync>;

pub struct CircuitBreaker {
    time: Arc<dyn TimeSource>,
    /// Gets the old and the new state. Must not use the breaker.
    on_change: OnChange,
    inner: Mutex<Inner>,
}

struct Inner {
    settings: Settings,
    state: State,
    /// Results of calls that started in an earlier generation do not count.
    generation: u64,
    requests: u32,
    successes: u32,
    failures: u32,
    expiry: Option<DateTime<Utc>>,
}

impl Inner {
    fn start_generation(&mut self, now: DateTime<Utc>) {
        self.generation += 1;
        self.requests = 0;
        self.successes = 0;
        self.failures = 0;
        let settings = &self.settings;
        self.expiry = match self.state {
            State::Closed => {
                (settings.interval > Duration::ZERO).then(|| add(now, settings.interval))
            }
            State::HalfOpen => None,
            State::Open if settings.timeout > Duration::ZERO => Some(add(now, settings.timeout)),
            State::Open => Some(add(now, DEFAULT_TIMEOUT)),
        };
    }

    fn max_requests(&self) -> u32 {
        self.settings.max_requests.max(1)
    }
}

impl CircuitBreaker {
    pub fn new(
        settings: Settings,
        time: Arc<dyn TimeSource>,
        on_change: impl Fn(State, State) + Send + Sync + 'static,
    ) -> Self {
        let mut inner = Inner {
            settings,
            state: State::Closed,
            generation: 0,
            requests: 0,
            successes: 0,
            failures: 0,
            expiry: None,
        };
        inner.start_generation(time.now());
        Self {
            time,
            on_change: Box::new(on_change),
            inner: Mutex::new(inner),
        }
    }

    /// Starts from the beginning if the settings are new.
    pub fn update_settings(&self, settings: Settings) {
        let now = self.time.now();
        let mut inner = self.lock();
        if inner.settings != settings {
            inner.settings = settings;
            inner.state = State::Closed;
            inner.start_generation(now);
        }
    }

    pub fn state(&self) -> State {
        self.current().state
    }

    /// Asks before a call. Report its result to the permit.
    pub fn allow(&self) -> Result<Permit<'_>, Rejection> {
        let mut inner = self.current();
        match inner.state {
            State::Open => return Err(Rejection::Open),
            State::HalfOpen if inner.requests >= inner.max_requests() => {
                return Err(Rejection::TooManyRequests);
            }
            _ => {}
        }
        inner.requests = inner.requests.saturating_add(1);
        Ok(Permit {
            breaker: self,
            generation: inner.generation,
            reported: false,
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_state(&self, inner: &mut Inner, state: State) {
        let previous = std::mem::replace(&mut inner.state, state);
        inner.start_generation(self.time.now());
        (self.on_change)(previous, state);
    }

    /// After the changes that only depend on time.
    fn current(&self) -> MutexGuard<'_, Inner> {
        let now = self.time.now();
        let mut inner = self.lock();
        if inner.expiry.is_some_and(|expiry| expiry < now) {
            if inner.state == State::Open {
                self.set_state(&mut inner, State::HalfOpen);
            } else {
                inner.start_generation(now);
            }
        }
        inner
    }

    fn report(&self, generation: u64, success: bool) {
        let mut inner = self.current();
        if inner.generation != generation {
            return;
        }
        if success {
            inner.successes = inner.successes.saturating_add(1);
            inner.failures = 0;
            if inner.state == State::HalfOpen && inner.successes >= inner.max_requests() {
                self.set_state(&mut inner, State::Closed);
            }
        } else {
            inner.failures = inner.failures.saturating_add(1);
            inner.successes = 0;
            if inner.state == State::HalfOpen || inner.failures > MAX_CONSECUTIVE_FAILURES {
                self.set_state(&mut inner, State::Open);
            }
        }
    }
}

/// Permission for one call. Counts as a failure if it is dropped without a result.
#[must_use]
pub struct Permit<'a> {
    breaker: &'a CircuitBreaker,
    generation: u64,
    reported: bool,
}

impl Permit<'_> {
    pub fn done(mut self, success: bool) {
        self.reported = true;
        self.breaker.report(self.generation, success);
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if !self.reported {
            self.breaker.report(self.generation, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::EventTimeSource;

    type Changes = Arc<Mutex<Vec<(State, State)>>>;

    fn breaker(settings: Settings) -> (CircuitBreaker, Arc<EventTimeSource>, Changes) {
        let time = Arc::new(EventTimeSource::new());
        let changes = Changes::default();
        let log = changes.clone();
        let breaker = CircuitBreaker::new(settings, time.clone(), move |from, to| {
            log.lock().unwrap().push((from, to));
        });
        (breaker, time, changes)
    }

    fn call(breaker: &CircuitBreaker, success: bool) {
        breaker.allow().unwrap().done(success);
    }

    fn fail(breaker: &CircuitBreaker, times: u32) {
        (0..times).for_each(|_| call(breaker, false));
    }

    #[test]
    fn opens_after_six_failures_in_a_row() {
        let (breaker, time, changes) = breaker(Settings::default());
        fail(&breaker, 5);
        call(&breaker, true);
        fail(&breaker, 5);
        assert_eq!(breaker.state(), State::Closed);
        fail(&breaker, 1);
        assert_eq!(breaker.allow().err(), Some(Rejection::Open));

        // Exactly at the end of the timeout it is still open.
        time.advance(DEFAULT_TIMEOUT);
        assert_eq!(breaker.state(), State::Open);
        time.advance(Duration(1));
        let probe = breaker.allow().unwrap();
        assert_eq!(breaker.allow().err(), Some(Rejection::TooManyRequests));
        probe.done(true);
        assert_eq!(breaker.state(), State::Closed);
        assert_eq!(
            *changes.lock().unwrap(),
            [
                (State::Closed, State::Open),
                (State::Open, State::HalfOpen),
                (State::HalfOpen, State::Closed),
            ]
        );
    }

    #[test]
    fn a_failed_probe_opens_it_again() {
        let settings = Settings {
            max_requests: 2,
            timeout: Duration::SECOND,
            ..Default::default()
        };
        let (breaker, time, _) = breaker(settings);
        fail(&breaker, 6);
        time.advance(Duration::from_secs(2));
        call(&breaker, true);
        assert_eq!(breaker.state(), State::HalfOpen);
        // Lost without a result.
        drop(breaker.allow().unwrap());
        assert_eq!(breaker.state(), State::Open);
    }

    #[test]
    fn forgets_failures_after_the_interval() {
        let settings = Settings {
            interval: Duration::SECOND,
            ..Default::default()
        };
        let (breaker, time, _) = breaker(settings);
        fail(&breaker, 5);
        let late = breaker.allow().unwrap();
        time.advance(Duration::from_secs(2));
        // Belongs to the previous interval.
        late.done(false);
        fail(&breaker, 5);
        assert_eq!(breaker.state(), State::Closed);
        fail(&breaker, 1);
        assert_eq!(breaker.state(), State::Open);
    }

    #[test]
    fn new_settings_reset_the_state() {
        let (breaker, _, changes) = breaker(Settings::default());
        fail(&breaker, 6);
        breaker.update_settings(Settings::default());
        assert_eq!(breaker.state(), State::Open);
        breaker.update_settings(Settings {
            max_requests: 2,
            ..Default::default()
        });
        assert_eq!(breaker.state(), State::Closed);
        assert_eq!(changes.lock().unwrap().len(), 1);
    }

    #[test]
    fn messages() {
        assert_eq!(Rejection::Open.to_string(), "circuit breaker is open");
        assert_eq!(Rejection::TooManyRequests.to_string(), "too many requests");
        let names = [State::Closed, State::HalfOpen, State::Open].map(|s| s.to_string());
        assert_eq!(names, ["closed", "half-open", "open"]);
    }
}
