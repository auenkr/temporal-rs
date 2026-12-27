//! History host checks in Go's diagnostic order. Only completed standard RPCs
//! contribute to latency and errors. Polls and the health RPC itself are excluded.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use temporal_common::metrics::{Handler, defs};
use temporal_dynamicconfig::{
    Collection,
    keys::{self, HealthSettings, HealthThresholds},
};
use temporal_persistence::manager::{
    HealthSignals,
    health::{LatencyWindows, MovingAverage},
};
use temporal_proto::temporal::server::api::{
    enums::v1::HealthState, health::v1::HealthCheck, historyservice::v1::DeepHealthCheckResponse,
};
use tonic::{Code, Status};

const UP: i32 = HealthState::Serving as i32;
const DOWN: i32 = HealthState::NotServing as i32;

struct Bucket {
    latency: LatencyWindows,
    errors: Option<MovingAverage>,
}
impl Bucket {
    fn new(t: &HealthThresholds) -> Self {
        let (size, count) = t
            .window_config
            .as_ref()
            .map_or((Duration::from_secs(5), 10), |w| {
                (
                    w.window_size.to_std(),
                    usize::try_from(w.window_count).unwrap_or_default(),
                )
            });
        Self {
            latency: LatencyWindows::new(size, count),
            errors: t.error_ratio_threshold.as_ref().map(|e| {
                MovingAverage::new(
                    e.window_size.to_std(),
                    usize::try_from(e.buffer_size).unwrap_or_default(),
                )
            }),
        }
    }
    fn checks(
        &mut self,
        out: &mut Vec<HealthCheck>,
        name: Option<&str>,
        t: &HealthThresholds,
        now: Instant,
        overall_error: Option<f64>,
    ) {
        let (suffix, label) = name.map_or_else(
            || ("overall".to_owned(), "overall".to_owned()),
            |n| (format!("group_{n}"), format!("{n} group")),
        );
        let enforced = t.enforced;
        if name.is_none() || t.window_config.is_some() {
            for q in &t.quantile_thresholds {
                let p = q.quantile * 100.;
                let ms = q.threshold.0 / 1_000_000;
                out.push(check(&format!("rpc_latency_{suffix}_P{p:.2}"),self.latency.quantile(q.quantile),ms as f64,&format!("history service {label} percentile latency (P{p:.2} < {ms}ms, enforced: {enforced})"),enforced));
            }
        }
        if let Some(e) = &t.error_ratio_threshold {
            let value = if name.is_none() {
                overall_error
            } else {
                self.errors.as_mut().map(|a| a.average(now))
            };
            if let Some(value) = value {
                out.push(check(
                    &format!("rpc_error_ratio_{suffix}"),
                    value,
                    e.threshold,
                    &format!(
                        "history service {label} error ratio (< {:.2}, enforced: {enforced})",
                        e.threshold
                    ),
                    enforced,
                ));
            }
        }
    }
}
struct Rpc {
    latency: MovingAverage,
    errors: MovingAverage,
    settings: HealthSettings,
    overall: Bucket,
    groups: Vec<Bucket>,
}
impl Rpc {
    fn refresh(&mut self, settings: HealthSettings) {
        if self.settings != settings {
            self.overall = Bucket::new(&settings.overall);
            self.groups = settings
                .groups
                .iter()
                .map(|g| Bucket::new(&g.thresholds))
                .collect();
            self.settings = settings;
        }
    }
}
pub struct DeepHealth {
    started: Instant,
    config: Arc<Collection>,
    db: Option<Arc<HealthSignals>>,
    rpc: Mutex<Rpc>,
    metrics: Handler,
}
impl DeepHealth {
    pub fn new(config: Arc<Collection>, db: Option<Arc<HealthSignals>>, metrics: Handler) -> Self {
        let size = keys::PERSISTENCE_HEALTH_SIGNAL_WINDOW_SIZE
            .get(&config)
            .get()
            .to_std();
        let count = usize::try_from(
            keys::PERSISTENCE_HEALTH_SIGNAL_BUFFER_SIZE
                .get(&config)
                .get(),
        )
        .unwrap_or_default();
        Self {
            started: Instant::now(),
            config,
            db,
            metrics,
            rpc: Mutex::new(Rpc {
                latency: MovingAverage::new(size, count),
                errors: MovingAverage::new(size, count),
                settings: HealthSettings::default(),
                overall: Bucket::new(&HealthThresholds::default()),
                groups: vec![],
            }),
        }
    }
    pub(super) async fn observe<T>(
        &self,
        request: &str,
        poll: bool,
        call: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let start = Instant::now();
        let result = call.await;
        if poll
            || request == "PollWorkflowExecutionUpdateRequest"
            || !keys::HISTORY_HEALTH_SIGNAL_METRICS_ENABLED
                .get(&self.config)
                .get()
        {
            return result;
        }
        let ms = start.elapsed().as_millis() as i64;
        let error = i64::from(result.as_ref().is_err_and(|s| {
            matches!(
                s.code(),
                Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded
            )
        }));
        let mut rpc = self
            .rpc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        rpc.latency.record(now, ms);
        rpc.errors.record(now, error);
        if keys::HISTORY_HEALTH_SIGNAL_USE_PERCENTILES
            .get(&self.config)
            .get()
        {
            rpc.refresh(
                keys::HEALTH_CHECK_HISTORY_GRPC_SETTINGS
                    .get(&self.config)
                    .get(),
            );
            rpc.overall.latency.record(now, ms);
            let method = request.trim_end_matches("Request");
            let path = format!("/temporal.server.api.historyservice.v1.HistoryService/{method}");
            let Rpc {
                settings, groups, ..
            } = &mut *rpc;
            for (g, b) in settings.groups.iter().zip(groups) {
                if g.keys.contains(&path) {
                    if g.thresholds.window_config.is_some() {
                        b.latency.record(now, ms);
                    }
                    if let Some(errors) = &mut b.errors {
                        errors.record(now, error);
                    }
                }
            }
        }
        result
    }
    pub(super) fn check(&self, status: Result<&str, Status>) -> DeepHealthCheckResponse {
        let cfg = &self.config;
        let status = match status {
            Ok(status) => status,
            Err(err) => {
                defs::HISTORY_HOST_HEALTH_GAUGE
                    .with(&self.metrics)
                    .record(f64::from(DOWN));
                return summarize(vec![HealthCheck {
                    check_type: "grpc_health".into(),
                    state: DOWN,
                    message: format!(
                        "gRPC health check failed: rpc error: code = {:?} desc = {}",
                        err.code(),
                        err.message()
                    ),
                    enforced: true,
                    ..Default::default()
                }]);
            }
        };
        let initializing = self.started.elapsed()
            < keys::HEALTH_HISTORY_INITIALIZATION_TIME
                .get(cfg)
                .get()
                .to_std();
        let mut checks = vec![HealthCheck {
            check_type: "grpc_health".into(),
            state: match status {
                _ if initializing => UP,
                "SERVING" => UP,
                "NOT_SERVING" => DOWN,
                _ => HealthState::Unspecified as i32,
            },
            message: format!("historyservice gRPC health check: {status}"),
            enforced: true,
            ..Default::default()
        }];
        let enabled = keys::HISTORY_HEALTH_SIGNAL_METRICS_ENABLED.get(cfg).get();
        let percentiles = keys::HISTORY_HEALTH_SIGNAL_USE_PERCENTILES.get(cfg).get();
        let mut rpc = self
            .rpc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let latency = if enabled {
            rpc.latency.average(now)
        } else {
            0.
        };
        checks.push(check(
            "rpc_latency",
            latency,
            keys::HEALTH_RPC_LATENCY_FAILURE.get(cfg).get(),
            "historyservice latency",
            true,
        ));
        rpc.refresh(keys::HEALTH_CHECK_HISTORY_GRPC_SETTINGS.get(cfg).get());
        if percentiles {
            for q in keys::HISTORY_HEALTH_SIGNAL_PERCENTILE_LATENCY_SETTINGS
                .get(cfg)
                .get()
                .percentile_settings
            {
                checks.push(percentile(
                    "rpc_latency",
                    "historyservice",
                    rpc.overall.latency.quantile(q.percentile),
                    q,
                ));
            }
        }
        let ratio = enabled.then(|| rpc.errors.average(now));
        if let Some(r) = ratio {
            checks.push(check(
                "rpc_error_ratio",
                r,
                keys::HEALTH_RPC_ERROR_RATIO.get(cfg).get(),
                "historyservice error ratio",
                true,
            ));
        }
        let Rpc {
            settings,
            overall,
            groups,
            ..
        } = &mut *rpc;
        if percentiles {
            overall.checks(&mut checks, None, &settings.overall, now, ratio);
            for (g, b) in settings.groups.iter().zip(groups) {
                b.checks(&mut checks, Some(&g.name), &g.thresholds, now, None);
            }
        } else if let (Some(r), Some(e)) = (ratio, &settings.overall.error_ratio_threshold) {
            let enforced = settings.overall.enforced;
            checks.push(check(
                "rpc_error_ratio_overall",
                r,
                e.threshold,
                &format!(
                    "history service overall error ratio (< {:.2}, enforced: {enforced})",
                    e.threshold
                ),
                enforced,
            ));
        }
        drop(rpc);
        let db = self.db.as_deref();
        checks.push(check(
            "persistence_latency",
            db.map_or(0., HealthSignals::average_latency),
            keys::HEALTH_PERSISTENCE_LATENCY_FAILURE.get(cfg).get(),
            "persistenceservice latency",
            true,
        ));
        for q in keys::PERSISTENCE_HEALTH_SIGNAL_PERCENTILE_LATENCY_SETTINGS
            .get(cfg)
            .get()
            .percentile_settings
        {
            checks.push(percentile(
                "persistence_latency",
                "persistenceservice",
                db.map_or(0., |d| d.latency_quantile(q.percentile)),
                q,
            ));
        }
        checks.push(check(
            "persistence_error_ratio",
            db.map_or(0., HealthSignals::error_ratio),
            keys::HEALTH_PERSISTENCE_ERROR_RATIO.get(cfg).get(),
            "persistenceservice error ratio",
            true,
        ));
        let response = summarize(checks);
        defs::HISTORY_HOST_HEALTH_GAUGE
            .with(&self.metrics)
            .record(f64::from(response.state));
        response
    }
}

fn percentile(
    kind: &str,
    service: &str,
    value: f64,
    q: keys::LatencyHealthCheckSettings,
) -> HealthCheck {
    let p = q.percentile * 100.;
    let ms = q.threshold.0 / 1_000_000;
    check(
        &format!("{kind}_P{p:.2}"),
        value,
        ms as f64,
        &format!(
            "{service} percentile latency (P{p:.2} < {ms}, enforced: {})",
            q.enforced
        ),
        q.enforced,
    )
}
fn check(kind: &str, value: f64, threshold: f64, message: &str, enforced: bool) -> HealthCheck {
    HealthCheck {
        check_type: kind.into(),
        value,
        threshold,
        message: message.into(),
        enforced,
        state: if value > threshold { DOWN } else { UP },
    }
}
fn summarize(checks: Vec<HealthCheck>) -> DeepHealthCheckResponse {
    let mut state = UP;
    let mut unenforced_state = UP;
    for c in &checks {
        if c.state != UP {
            unenforced_state = DOWN;
            if c.enforced {
                state = DOWN;
            }
        }
    }
    DeepHealthCheckResponse {
        state,
        unenforced_state,
        checks,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_threshold_and_advisory_state() {
        let same = check("rpc_latency", 500., 500., "latency", true);
        let advisory = check("rpc_latency_P99.00", 501., 500., "percentile", false);
        let r = summarize(vec![same, advisory]);
        assert_eq!((r.state, r.unenforced_state), (UP, DOWN));
    }
    #[test]
    fn initialization_suppresses_status_but_not_probe_failure() {
        let mut h = DeepHealth::new(Collection::noop(), None, Handler::noop());
        assert_eq!(h.check(Ok("NOT_SERVING")).state, UP);
        let failed = h.check(Err(Status::not_found("unknown service")));
        assert_eq!(
            (failed.state, failed.unenforced_state, failed.checks.len()),
            (DOWN, DOWN, 1)
        );
        h.started -= Duration::from_secs(61);
        assert_eq!(h.check(Ok("NOT_SERVING")).state, DOWN);
        assert_eq!(
            h.check(Ok("UNKNOWN")).checks[0].state,
            HealthState::Unspecified as i32
        );
    }
    #[tokio::test]
    async fn standard_errors_only() {
        let h = DeepHealth::new(Collection::noop(), None, Handler::noop());

        for (code, poll) in [
            (Code::Unavailable, true),
            (Code::InvalidArgument, false),
            (Code::DeadlineExceeded, false),
        ] {
            let _ = h
                .observe("GetMutableStateRequest", poll, async {
                    Err::<(), _>(Status::new(code, "probe"))
                })
                .await;
        }
        assert_eq!(h.check(Ok("SERVING")).checks[2].value, 0.5);
    }
}
