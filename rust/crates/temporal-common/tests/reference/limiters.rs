//! Rules for limits, and trees of rate limiters.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use chrono::DateTime;
use serde_json::{Value as Json, json};
use temporal_common::clock::EventTimeSource;
use temporal_common::quotas::calculator::{MemberCounter, cluster_aware_quota};
use temporal_common::quotas::{
    ForRequests, INCOMING_BURST_RATIO, MapRequestRateLimiter, MultiRateLimiter,
    MultiRequestRateLimiter, OUTGOING_BURST_RATIO, OperatorRateBurst, PriorityRateLimiter,
    RateBurst, RateBurstFn, RateLimiter, Request, RequestRateLimiter, RoutingRateLimiter,
    SimpleRateLimiter, Unlimited,
};

use super::parse;

fn number(bits: &str) -> f64 {
    f64::from_bits(bits.parse().unwrap())
}

fn bits(number: f64) -> String {
    number.to_bits().to_string()
}

pub fn quota(input: &Json) -> Json {
    type Input = (String, String, String, i64, i64, i64);
    let (limit, ratio, operator, count, instance, global): Input = parse(input);
    let (limit, ratio, operator) = (number(&limit), number(&ratio), number(&operator));
    let shared = Arc::new(RateBurstFn::with_ratio(move || limit, move || ratio));
    let all: [Box<dyn RateBurst>; 5] = [
        Box::new(shared.clone()),
        Box::new(RateBurstFn::with_ratio(
            move || limit,
            || INCOMING_BURST_RATIO,
        )),
        Box::new(RateBurstFn::with_ratio(
            move || limit,
            || OUTGOING_BURST_RATIO,
        )),
        Box::new(RateBurstFn::for_namespace(
            "ns",
            move |_| limit,
            move |_| ratio,
        )),
        Box::new(OperatorRateBurst {
            base: shared,
            ratio: move || operator,
        }),
    ];
    let limits = all.map(|r| {
        let rate = r.rate();
        let rate = if rate.is_nan() {
            "NaN".to_owned()
        } else {
            bits(rate)
        };
        json!([rate, r.burst()])
    });
    let members = move || usize::try_from(count).unwrap();
    let members = (count >= 0).then_some(&members as &dyn MemberCounter);
    json!([limits, bits(cluster_aware_quota(members, instance, global))])
}

/// The limiters in a tree, in the order of their creation.
#[derive(Clone, Default)]
struct Limiters {
    all: Arc<Mutex<Vec<Arc<dyn RateLimiter>>>>,
    single: Arc<Mutex<Vec<Arc<SimpleRateLimiter>>>>,
}

impl Limiters {
    fn build(&self, spec: &Json) -> Arc<dyn RateLimiter> {
        let limiter: Arc<dyn RateLimiter> = if spec[0] == "single" {
            let single = Arc::new(SimpleRateLimiter::new(
                number(spec[1].as_str().unwrap()),
                spec[2].as_i64().unwrap(),
            ));
            self.single.lock().unwrap().push(single.clone());
            single
        } else {
            let parts = spec[1].as_array().unwrap();
            let parts = parts.iter().map(|part| self.build(part)).collect();
            Arc::new(MultiRateLimiter::new(parts))
        };
        self.all.lock().unwrap().push(limiter.clone());
        limiter
    }

    fn build_for_requests(&self, spec: &Json) -> Arc<dyn RequestRateLimiter> {
        let parts = || {
            let parts = spec[1].as_array().unwrap().iter();
            parts.map(|part| self.build_for_requests(part))
        };
        match spec[0].as_str().unwrap() {
            "for_requests" => Arc::new(ForRequests(self.build(&spec[1]))),
            "unlimited" => Arc::new(Unlimited),
            "routing" => Arc::new(RoutingRateLimiter(
                ["a", "b"]
                    .map(str::to_owned)
                    .into_iter()
                    .zip(parts())
                    .collect(),
            )),
            "multi_request" => Arc::new(MultiRequestRateLimiter::new(parts().collect())),
            "per_caller" => {
                let (limiters, spec) = (self.clone(), spec[1].clone());
                Arc::new(MapRequestRateLimiter::per_caller(move |_| {
                    limiters.build_for_requests(&spec)
                }))
            }
            "shared" => {
                let [rate, ratio, operator] = [1, 2, 3].map(|i| number(spec[i].as_str().unwrap()));
                Arc::new(PriorityRateLimiter::with_shared_limit(
                    Arc::new(RateBurstFn::with_ratio(move || rate, move || ratio)),
                    move || operator,
                    priority,
                    [0, 1, 2],
                ))
            }
            "priority" => {
                let limiters: BTreeMap<_, _> = (0..).zip(parts()).collect();
                Arc::new(PriorityRateLimiter::new(priority, limiters))
            }
            kind => panic!("unknown limiter {kind}"),
        }
    }
}

fn priority(request: &Request) -> i32 {
    request.caller_type.parse().unwrap()
}

type Operation = (i32, i64, String, String, String, i64, String);

/// Like Go's `nil` slices, empty lists are null.
fn list(items: Vec<Json>) -> Json {
    if items.is_empty() {
        Json::Null
    } else {
        items.into()
    }
}

pub fn tree(input: &Json) -> Json {
    let (spec, ops): (Json, Vec<Operation>) = parse(input);
    let limiters = Limiters::default();
    let root = limiters.build_for_requests(&spec);
    let mut reservations = Vec::new();
    let mut out = Vec::new();
    for (op, time, api, caller, caller_type, n, argument) in ops {
        let time = DateTime::from_timestamp_nanos(time);
        let mut result = Json::Null;
        let index = || usize::try_from(n).unwrap();
        match op {
            0..6 => {
                let request = Request {
                    api,
                    tokens: n,
                    caller,
                    caller_type,
                    ..Request::default()
                };
                if op < 3 {
                    result = root.allow(time, &request).into();
                } else {
                    let reservation = root.reserve(time, &request);
                    result = reservation.ok().into();
                    reservations.push(reservation);
                }
            }
            6 => reservations[index()].cancel_at(time),
            7 => {
                let single = limiters.single.lock().unwrap();
                let single = &single[caller.parse::<usize>().unwrap()];
                single.set_rate_burst(number(&argument), n);
                // From the real time, which the limiter used, back to the time of the test.
                single.reserve_n(time, 0);
            }
            _ => {}
        }
        let delays = reservations.iter().map(|r| r.delay_from(time).0.into());
        let all = limiters.all.lock().unwrap();
        let states = all
            .iter()
            .map(|l| json!([bits(l.rate()), l.burst(), l.tokens_at(time)]));
        out.push(json!([
            result,
            list(delays.collect()),
            list(states.collect())
        ]));
    }
    out.into()
}

/// One request at a time waits for tokens. It is polled by hand after every step.
pub fn wait(input: &Json) -> Json {
    type Time = (i64, u32);
    type Step = (String, i64, Option<Time>, Time);
    let (rate, burst, steps): (String, i64, Vec<Step>) = parse(input);
    let time = |(seconds, nanos)| DateTime::from_timestamp(seconds, nanos).unwrap();
    let source = EventTimeSource::new();
    source.update(time((4_000_000_000, 0)));
    let limiter =
        SimpleRateLimiter::with_time_source(number(&rate), burst, Arc::new(source.clone()));

    let mut waiting = None;
    let mut out = Vec::new();
    for (step, tokens, deadline, now) in steps {
        match step.as_str() {
            "wait" => waiting = Some(limiter.wait_n(tokens, deadline.map(time))),
            "recycle" => limiter.recycle_token(),
            "cancel" => waiting = None,
            // "next" and "advance"
            _ => source.update(time(now)),
        }
        let mut status = "idle".to_owned();
        if let Some(request) = &mut waiting {
            match request
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                Poll::Pending => status = "waiting".to_owned(),
                Poll::Ready(result) => {
                    status = result.map_or_else(|error| error.to_string(), |()| "done".to_owned());
                    waiting = None;
                }
            }
        }
        out.push(json!([status, limiter.tokens_at(time(now))]));
    }
    out.into()
}
