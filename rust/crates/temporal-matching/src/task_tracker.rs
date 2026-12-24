//! Measures the rate of tasks over a sliding interval. Port of `task_tracker.go`.
//!
//! Callers pass the current time in unix nanoseconds.

use std::time::Duration;

use crate::clock::{NANOS_PER_MILLI, NANOS_PER_SECOND, duration_nanos};

#[derive(Debug, Clone, PartialEq, Eq)]
struct CircularBuffer {
    buffer: Vec<i32>,
    current: usize,
}

impl CircularBuffer {
    /// Adds to the bucket `ago` buckets older than the current one.
    fn add(&mut self, ago: usize, n: i32) {
        let len = self.buffer.len();
        let position = (self.current + len - ago % len) % len;
        self.buffer[position] = self.buffer[position].wrapping_add(n);
    }

    fn advance(&mut self) {
        self.current = (self.current + 1) % self.buffer.len();
        self.buffer[self.current] = 0;
    }

    fn total(&self) -> i64 {
        self.buffer.iter().map(|n| i64::from(*n)).sum()
    }
}

#[derive(Debug, Clone)]
pub struct TaskTracker {
    start: i64,
    bucket_start: i64,
    bucket_size: i64,
    total_interval: i64,
    tasks: CircularBuffer,
}

impl TaskTracker {
    pub fn new(now: i64, bucket_size: Duration, total_interval: Duration) -> Self {
        let bucket_size = duration_nanos(bucket_size).max(NANOS_PER_MILLI);
        let total_interval = duration_nanos(total_interval);
        Self {
            start: now,
            bucket_start: now,
            bucket_size,
            total_interval,
            tasks: CircularBuffer {
                buffer: vec![0; (total_interval / bucket_size) as usize + 1],
                current: 0,
            },
        }
    }

    /// Forgets all tasks and restarts the interval.
    pub fn clear(&mut self, now: i64) {
        self.start = now;
        self.bucket_start = now;
        self.tasks.buffer.fill(0);
        self.tasks.current = 0;
    }

    fn advance_to(&mut self, now: i64) {
        // Negative if the clock moved backwards, which only moves the bucket start.
        let intervals = (now - self.bucket_start) / self.bucket_size;
        for _ in 0..intervals.min(self.tasks.buffer.len() as i64) {
            self.tasks.advance();
        }
        self.bucket_start += intervals * self.bucket_size;
    }

    pub fn inc(&mut self, now: i64, n: i32) {
        self.advance_to(now);
        self.tasks.add(0, n);
    }

    /// Adds `n` tasks that arrived evenly over `(from, now]`, such as a flushed batch.
    pub fn inc_over(&mut self, now: i64, n: i32, from: i64) {
        self.advance_to(now);
        let span = now.saturating_sub(from);
        if span <= 0 || n == 0 || now < self.bucket_start {
            self.tasks.add(0, n);
            return;
        }
        // The rate only measures time since the start, so tasks from before it are dropped.
        let lower = from.max(self.start);
        let (mut start, mut end) = (self.bucket_start, now);
        let mut covered = 0;
        let mut assigned = 0;
        for ago in 0..self.tasks.buffer.len() {
            if end <= lower {
                break;
            }
            start = start.max(lower);
            covered += end - start;
            // Rounding the running total keeps the error of each bucket at 1 and the total exact.
            let through = (f64::from(n) * covered as f64 / span as f64 + 0.5) as i32;
            self.tasks.add(ago, through.wrapping_sub(assigned));
            assigned = through;
            end = start;
            start -= self.bucket_size;
        }
    }

    pub fn rate(&mut self, now: i64) -> f32 {
        self.rate_and_full(now).0
    }

    /// The rate per second, and whether the full interval has been measured.
    pub fn rate_and_full(&mut self, now: i64) -> (f32, bool) {
        self.advance_to(now);
        let elapsed = (now - self.bucket_start + self.total_interval).min(now - self.start);
        if elapsed <= 0 {
            return (0.0, false);
        }
        let seconds = (elapsed as f64 / NANOS_PER_SECOND as f64) as f32;
        (
            self.tasks.total() as f32 / seconds,
            elapsed >= self.total_interval,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = NANOS_PER_SECOND;
    const T0: i64 = 1_700_000_000 * S;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[track_caller]
    fn close(want: f32, got: f32, epsilon: f32) {
        assert!(
            (want - got).abs() <= want.abs() * epsilon,
            "want {want}, got {got}"
        );
    }

    #[test]
    fn add_tasks_rate() {
        let mut now = T0;
        let mut tr = TaskTracker::new(now, secs(5), secs(30));
        // The rate is zero while no time has passed.
        assert_eq!(tr.rate_and_full(now), (0.0, false));
        tr.inc(now, 100);
        assert_eq!(tr.rate_and_full(now), (0.0, false));

        now += S; // 1 second
        let (rate, full) = tr.rate_and_full(now);
        close(100.0, rate, 0.001);
        assert!(!full);

        now += 5 * S; // 6 seconds: 300 / 6
        tr.inc(now, 100);
        tr.inc(now, 100);
        let (rate, full) = tr.rate_and_full(now);
        close(50.0, rate, 0.001);
        assert!(!full);

        now += 24 * S; // 30 seconds: 600 / 30
        for _ in 0..3 {
            tr.inc(now, 100);
        }
        let (rate, full) = tr.rate_and_full(now);
        close(20.0, rate, 0.001);
        assert!(full);

        now += 5 * S; // 35 seconds: the first bucket is gone
        tr.inc(now, 10);
        close(17.0, tr.rate(now), 0.001);

        now += 15 * S; // 50 seconds: 320 / 30
        tr.inc(now, 10);
        close(10.666_667, tr.rate(now), 0.001);

        now += 60 * S;
        assert_eq!(tr.rate(now), 0.0);
    }

    fn check_inc_over(age_ms: i64, n: i32, span: i64, kept: i64, rate: f32) -> TaskTracker {
        let mut tr = TaskTracker::new(T0, secs(1), secs(10));
        let now = T0 + age_ms * NANOS_PER_MILLI;
        tr.inc_over(now, n, now - span);
        let tolerance = i64::from(kept != i64::from(n));
        assert!((tr.tasks.total() - kept).abs() <= tolerance);
        assert!(tr.tasks.buffer.iter().all(|c| *c >= 0));
        close(rate, tr.rate(now), 0.01);
        tr
    }

    #[test]
    fn inc_over_spreads_over_buckets() {
        let tr = check_inc_over(4_000, 400, 4 * S, 400, 100.0);
        let len = tr.tasks.buffer.len();
        for (ago, want) in [0, 100, 100, 100, 100].into_iter().enumerate() {
            assert_eq!(tr.tasks.buffer[(tr.tasks.current + len - ago) % len], want);
        }
    }

    #[test]
    fn inc_over_drops_what_is_older_than_the_buffer() {
        // The buffer covers the current half bucket and 10 full ones: 10.5s of 21s.
        check_inc_over(40_500, 2100, 21 * S, 1050, 100.0);
    }

    #[test]
    fn inc_over_drops_what_is_before_the_start() {
        check_inc_over(3_000, 600, 6 * S, 300, 100.0);
        let mut tr = TaskTracker::new(T0, secs(1), secs(10));
        tr.inc_over(T0, 50, T0 - 2 * S);
        assert_eq!(tr.tasks.total(), 0);
    }

    #[test]
    fn inc_over_without_a_span_is_inc() {
        let mut a = TaskTracker::new(T0, secs(1), secs(10));
        let mut b = a.clone();
        let mut now = T0 + 2_500 * NANOS_PER_MILLI;
        a.inc(now, 50);
        b.inc_over(now, 50, now);
        now += S;
        a.inc(now, 30);
        b.inc_over(now, 30, now + S);
        assert_eq!(a.tasks, b.tasks);
        close(a.rate(now), b.rate(now), 1e-6);
    }

    /// Batches flushed less often than the window is long are measured at their true rate.
    #[test]
    fn inc_over_removes_batch_bias() {
        const RATE: i64 = 150;
        const BATCH: i32 = 400;
        let readings = |spread: bool| {
            let mut now = T0;
            let mut tr = TaskTracker::new(now, Duration::from_millis(200), secs(2));
            let mut last = now;
            let mut out = Vec::new();
            for _ in 0..100 {
                now += S * i64::from(BATCH) / RATE;
                if spread {
                    tr.inc_over(now, BATCH, last);
                } else {
                    tr.inc(now, BATCH);
                }
                last = now;
                let (rate, full) = tr.rate_and_full(now);
                assert!(full);
                out.push(rate);
            }
            out
        };
        for rate in readings(true) {
            close(RATE as f32, rate, 0.05);
        }
        let highest = readings(false).into_iter().fold(0.0, f32::max);
        assert!(highest >= 1.2 * RATE as f32);
    }

    #[test]
    fn clear_restarts_the_interval() {
        let mut now = T0;
        let mut tr = TaskTracker::new(now, secs(5), secs(30));
        for _ in 0..7 {
            tr.inc(now, 100);
            now += 5 * S;
        }
        assert!(tr.rate_and_full(now).1);

        tr.clear(now);
        now += S;
        assert_eq!(tr.rate_and_full(now), (0.0, false));
        tr.inc(now, 30);
        now += 28 * S;
        assert!(!tr.rate_and_full(now).1);
        now += S;
        let (rate, full) = tr.rate_and_full(now);
        assert!(full);
        close(1.0, rate, 0.001);
    }
}
