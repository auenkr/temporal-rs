//! Limits how fast new runs with the same business ID (workflow ID) start.

use std::sync::Arc;

use temporal_common::cache::{Lru, Options};
use temporal_common::clock::TimeSource;
use temporal_common::quotas::{RateLimiter, SimpleRateLimiter};

use super::Config;

/// Namespace name, business ID and archetype.
type Key = (String, String, u32);

pub(super) struct BusinessIdLimiters {
    limiters: Lru<Key, Arc<SimpleRateLimiter>>,
}

impl BusinessIdLimiters {
    pub(super) fn new(config: &Config, time_source: Arc<dyn TimeSource>) -> Self {
        let options = Options {
            ttl: config.business_id_reuse_limiter_cache_ttl.get(),
            time_source,
            ..Default::default()
        };
        let size = config.business_id_reuse_limiter_cache_size.get();
        Self {
            limiters: Lru::new(size, options),
        }
    }

    /// `None` if there is no limit.
    pub(super) fn get(
        &self,
        config: &Config,
        namespace: &str,
        business_id: &str,
        archetype_id: u32,
    ) -> Option<Arc<dyn RateLimiter>> {
        let rate = config.business_id_reuse_rate.value(namespace);
        if rate <= 0 {
            return None;
        }
        let rate = rate as f64;
        let ratio = config.business_id_reuse_burst_ratio.value(namespace);
        let burst = ((rate * ratio) as i64).max(1);

        let key = (namespace.to_owned(), business_id.to_owned(), archetype_id);
        let limiter = self.limiters.get(&key).unwrap_or_else(|| {
            let new = Arc::new(SimpleRateLimiter::new(rate, burst));
            // It fails only if the cache is full of entries in use, and this one has none.
            self.limiters.put_if_absent(key, new.clone()).unwrap_or(new)
        });
        if limiter.rate() != rate || limiter.burst() != burst {
            limiter.set_rate_burst(rate, burst);
        }
        Some(limiter)
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::clock::RealTimeSource;
    use temporal_dynamicconfig::{Collection, Property};

    use super::*;

    fn config(rate: i64, ratio: f64) -> Config {
        let mut config = Config::new(&Collection::noop(), 1);
        config.business_id_reuse_rate = Property::fixed(rate);
        config.business_id_reuse_burst_ratio = Property::fixed(ratio);
        config
    }

    fn allowed(limiter: Option<Arc<dyn RateLimiter>>) -> usize {
        let Some(limiter) = limiter else {
            return usize::MAX;
        };
        (0..100).take_while(|_| limiter.allow()).count()
    }

    #[test]
    fn limits() {
        let cases = [
            (0, 1.0, usize::MAX),
            (10, 1.0, 10),
            (1, 1.0, 1),
            (2, 3.0, 6),
        ];
        for (rate, ratio, expected) in cases {
            let config = config(rate, ratio);
            let limiters = BusinessIdLimiters::new(&config, Arc::new(RealTimeSource));
            assert_eq!(allowed(limiters.get(&config, "ns", "wf", 1)), expected);
        }
    }

    #[test]
    fn independent_keys_and_new_settings() {
        let config_1 = config(1, 1.0);
        let limiters = BusinessIdLimiters::new(&config_1, Arc::new(RealTimeSource));
        let keys = [
            ("ns", "a", 1),
            ("ns", "b", 1),
            ("other", "a", 1),
            ("ns", "a", 2),
        ];
        for (namespace, id, archetype) in keys {
            let limiter = limiters.get(&config_1, namespace, id, archetype);
            assert_eq!(allowed(limiter), 1);
        }
        assert_eq!(allowed(limiters.get(&config_1, "ns", "a", 1)), 0);

        let limiter = limiters.get(&config(2, 3.0), "ns", "a", 1);
        assert_eq!(limiter.map(|l| l.burst()), Some(6));
    }
}
