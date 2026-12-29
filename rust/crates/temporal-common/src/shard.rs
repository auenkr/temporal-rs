//! Mapping of workflows to history shards, and of shards between clusters with different shard
//! counts.

use crate::{error::ServiceError, farm::fingerprint32};

/// The shard that owns a workflow. Shard ids start with 1.
pub fn workflow_shard(namespace_id: &str, workflow_id: &str, shard_count: i32) -> i32 {
    let hash = fingerprint32(format!("{namespace_id}_{workflow_id}").as_bytes());
    ((hash % shard_count as u32) as i32).wrapping_add(1)
}

/// Counts accepted by the mapping helpers. Check peer metadata before calling them.
pub fn compatible(a: i32, b: i32) -> bool {
    a > 0 && b > 0 && (a % b == 0 || b % a == 0)
}

/// The shards of a cluster with `target_count` shards that hold the workflows of `source_shard`.
///
/// # Panics
/// If neither shard count is a multiple of the other.
pub fn map_shard(source_count: i32, target_count: i32, source_shard: i32) -> Vec<i32> {
    assert!(
        compatible(source_count, target_count),
        "cannot map shard ID between source & target shard count: {source_count} vs {target_count}"
    );
    let source = source_shard.wrapping_sub(1);
    if source_count < target_count {
        (0..target_count.wrapping_div(source_count))
            .map(|i| {
                source
                    .wrapping_add(i.wrapping_mul(source_count))
                    .wrapping_add(1)
            })
            .collect()
    } else {
        vec![source.wrapping_rem(target_count).wrapping_add(1)]
    }
}

/// Checks that two shards of different clusters can hold the same workflows.
///
/// # Panics
/// If neither shard count is a multiple of the other.
pub fn verify_shard_mapping(
    this_count: i32,
    that_count: i32,
    this_shard: i32,
    that_shard: i32,
) -> Result<(), ServiceError> {
    assert!(
        compatible(this_count, that_count),
        "cannot verify shard ID mapping between diff shard count: {this_count} vs {that_count}"
    );
    let count = this_count.min(that_count);
    if this_shard.wrapping_rem(count) == that_shard.wrapping_rem(count) {
        return Ok(());
    }
    Err(ServiceError::internal(format!(
        "shard ID mapping verification failed; shard count: {this_count} vs {that_count}, \
         shard ID: {this_shard} vs {that_shard}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapping() {
        assert_eq!(map_shard(4, 16, 2), [2, 6, 10, 14]);
        assert_eq!(map_shard(16, 4, 14), [2]);
        assert_eq!(map_shard(4, 4, 3), [3]);
        assert!(verify_shard_mapping(4, 16, 2, 14).is_ok());
        assert!(verify_shard_mapping(4, 16, 2, 15).is_err());
    }
}
