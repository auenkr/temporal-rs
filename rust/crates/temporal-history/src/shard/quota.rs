//! Shares limits of the cluster among hosts by the number of shards they own
//! (`ownership_based_quota_scaler.go`, `ownership_based_quota_calculator.go`).

use temporal_common::quotas::calculator::{MemberCounter, cluster_aware_quota};
use tokio::sync::watch;

/// The number of shards of this host, or `None` before the first count.
pub type ShardCount = watch::Receiver<Option<usize>>;

#[derive(Clone, Debug)]
pub struct QuotaScaler {
    count: ShardCount,
    total: i32,
}

impl QuotaScaler {
    /// `total` is the number of shards of the cluster.
    pub fn new(count: ShardCount, total: i32) -> Result<Self, String> {
        if total <= 0 {
            return Err(format!("totalNumShards must be greater than 0: {total}"));
        }
        Ok(Self { count, total })
    }

    pub fn scale_factor(&self) -> Option<f64> {
        let count = *self.count.borrow();
        count.map(|count| count as f64 / f64::from(self.total))
    }

    /// The limit for this host. Until the number of shards is known, and without a limit for the
    /// cluster, it is the same as without a scaler.
    pub fn quota(
        &self,
        members: Option<&dyn MemberCounter>,
        instance_limit: i64,
        global_limit: i64,
    ) -> f64 {
        match self.scale_factor() {
            Some(factor) if global_limit > 0 => factor * global_limit as f64,
            _ => cluster_aware_quota(members, instance_limit, global_limit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_total() {
        let (_sender, count) = watch::channel(None);
        assert!(QuotaScaler::new(count, 0).is_err());
    }

    #[test]
    fn scales_with_shards() -> Result<(), String> {
        let (sender, count) = watch::channel(None);
        let scaler = QuotaScaler::new(count, 10)?;
        let two_hosts = || 2_usize;
        let quota = |global| scaler.quota(Some(&two_hosts), 7, global);
        assert_eq!(scaler.scale_factor(), None);
        assert_eq!((quota(100), quota(0)), (50.0, 7.0));

        sender.send_replace(Some(3));
        assert_eq!(scaler.scale_factor(), Some(0.3));
        assert_eq!((quota(100), quota(0)), (30.0, 7.0));
        Ok(())
    }
}
