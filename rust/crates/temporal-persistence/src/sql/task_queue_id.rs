//! Row keys of the matching tables (`go/common/persistence/sql/task_util.go`).

/// The `task_queue_id` column and its `range_hash`. Subqueue 0 holds the lease.
pub fn id_and_hash(
    namespace_id: &[u8],
    name: &str,
    task_type: i32,
    subqueue: u32,
) -> (Vec<u8>, u32) {
    const HAS_SUBQUEUE: u8 = 0x80;
    let mut id = Vec::with_capacity(16 + name.len() + 4);
    id.extend_from_slice(namespace_id);
    id.extend_from_slice(name.as_bytes());
    if subqueue > 0 {
        id.push(task_type as u8 | HAS_SUBQUEUE);
        let mut rest = subqueue;
        while rest >= 0x80 {
            id.push(rest as u8 | 0x80);
            rest >>= 7;
        }
        id.push(rest as u8);
    } else {
        id.push(task_type as u8);
    }
    let hash = temporal_common::farm::fingerprint32(&id);
    (id, hash)
}

pub fn partition_of(range_hash: u32, partitions: u32) -> u32 {
    if partitions == 0 {
        return 0;
    }
    range_hash / boundary_start(1, partitions)
}

/// In single precision, like Go: page tokens from either server must land in the same partition.
fn boundary_start(partition: u32, partitions: u32) -> u32 {
    if partitions == 0 {
        return 0;
    }
    if partition >= partitions {
        return u32::MAX;
    }
    ((partition as f32 / partitions as f32) * u32::MAX as f32) as u32
}

/// The inclusive range of hashes in a partition.
pub fn boundaries(partition: u32, partitions: u32) -> (u32, u32) {
    let mut end = boundary_start(partition + 1, partitions);
    if end != u32::MAX {
        end -= 1;
    }
    (boundary_start(partition, partitions), end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subqueue_ids_do_not_collide() {
        let ns = [7u8; 16];
        let (id, _) = id_and_hash(&ns, "q", 1, 0);
        assert_eq!(id[16..], [b'q', 1]);
        let (id, _) = id_and_hash(&ns, "q", 2, 300);
        assert_eq!(id[16..], [b'q', 0x82, 0xac, 0x02]);
    }

    #[test]
    fn partitions_cover_every_hash() {
        for partitions in [1, 2, 3, 7, 16, 1000] {
            let mut next = 0;
            for p in 0..partitions {
                let (start, end) = boundaries(p, partitions);
                assert_eq!(start, next);
                assert!(end >= start);
                next = end.wrapping_add(1);
            }
            assert_eq!(next, 0);
        }
        assert_eq!(boundaries(0, 1), (0, u32::MAX));
        assert_eq!(partition_of(5, 1), 0);
    }
}
