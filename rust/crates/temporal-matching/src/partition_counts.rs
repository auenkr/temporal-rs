//! Checks whether clients know how many partitions a task queue has. Port of
//! `client/matching/partition_counts.go` for the server, with the checks of the partition manager.
//!
//! Clients spread requests over the partitions. They send the numbers they assume in a header, get
//! the current ones in a trailer, and retry once if their numbers were too far off.

use prost::Message;
use temporal_common::baggage;
use temporal_dynamicconfig::keys::PartitionScaleAllowedDrift;
use temporal_proto::temporal::server::api::taskqueue::v1::{
    ClientPartitionCounts, PartitionScaleInfo,
};
use tonic::metadata::MetadataMap;

use crate::error::{Error, ErrorKind, Result};

/// The name of the header and of the trailer. Because of the suffix, gRPC encodes the value.
const COUNTS: &str = "pcnt-bin";
/// How many tasks this request stands for over all partitions.
const ESTIMATED_TASKS: &str = "etap";

/// What a client says about the partitions.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ClientView {
    pub counts: Option<ClientPartitionCounts>,
    /// Zero if it is not known.
    pub estimated_tasks: i64,
}

impl ClientView {
    pub fn from_headers(headers: &MetadataMap) -> Self {
        let counts = headers.get_bin(COUNTS).and_then(|value| {
            let bytes = value.to_bytes().ok()?;
            ClientPartitionCounts::decode(bytes)
                .inspect_err(|error| tracing::info!(%error, "partition count header parse error"))
                .ok()
        });
        let estimate = headers.get(ESTIMATED_TASKS);
        let estimate = estimate.and_then(|value| value.to_str().ok()?.parse().ok());
        Self {
            counts,
            estimated_tasks: estimate.unwrap_or(0).max(0),
        }
    }
}

/// Tells the client of the current request the current numbers. Zeros make it use its
/// configuration.
pub fn send(scale: Option<&PartitionScaleInfo>) {
    baggage::set_trailer(COUNTS, encode(scale));
}

fn encode(scale: Option<&PartitionScaleInfo>) -> Vec<u8> {
    let counts = scale.map_or_else(ClientPartitionCounts::default, |scale| {
        ClientPartitionCounts {
            read: scale.read,
            write: scale.write,
            backlog_count: scale.backlog_counts.clone(),
            // One byte, see `compact8`.
            backlog_cap: scale.backlog_cap & 0xff,
        }
    });
    counts.encode_to_vec()
}

fn stale(message: &str) -> Error {
    Error::new(ErrorKind::StalePartitionCounts, message)
}

/// Checks that the partition is in use, and that the client knows about how many there are.
pub fn check(
    partition: i64,
    scale: Option<&PartitionScaleInfo>,
    for_write: bool,
    client: &ClientView,
    allowed_drift: impl FnOnce() -> PartitionScaleAllowedDrift,
) -> Result<()> {
    let valid = |scale: &&PartitionScaleInfo| scale.write > 0 && scale.write <= scale.read;
    let Some(scale) = scale.filter(valid) else {
        return Ok(());
    };
    if partition < 0 {
        return Err(Error::internal("negative partition id"));
    }
    if partition >= scale.read.into() {
        return Err(stale("partition is invalid"));
    }
    if for_write && partition >= scale.write.into() {
        return Err(stale("partition is draining"));
    }

    let counts = client.counts.as_ref();
    let Some(counts) = counts.filter(|counts| counts.read > 0 && counts.write > 0) else {
        return Ok(());
    };
    let (assumed, actual) = if for_write {
        (counts.write, scale.write)
    } else {
        (counts.read, scale.read)
    };
    let allowed = allowed_drift();
    let delta = i64::from(assumed) - i64::from(actual);
    let ratio = assumed as f32 / actual as f32;
    let max_ratio = allowed.ratio.max(1.001);
    let is_close =
        delta.abs() <= i64::from(allowed.delta) || (1.0 / max_ratio..=max_ratio).contains(&ratio);
    if is_close {
        Ok(())
    } else {
        Err(stale("counts are too far off"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::metadata::MetadataValue;

    fn scale(read: i32, write: i32) -> PartitionScaleInfo {
        PartitionScaleInfo {
            read,
            write,
            ..Default::default()
        }
    }

    fn client(read: i32, write: i32) -> ClientView {
        ClientView {
            counts: Some(ClientPartitionCounts {
                read,
                write,
                ..Default::default()
            }),
            estimated_tasks: 0,
        }
    }

    fn check_with(
        partition: i64,
        scale: &PartitionScaleInfo,
        for_write: bool,
        client: &ClientView,
    ) -> std::result::Result<(), String> {
        let drift = || PartitionScaleAllowedDrift {
            delta: 1,
            ratio: 1.5,
        };
        let result = check(partition, Some(scale), for_write, client, drift);
        result.map_err(|error| error.message().to_owned())
    }

    #[test]
    fn partitions_in_use() {
        let unknown = ClientView::default();
        let check = |id, for_write| check_with(id, &scale(4, 2), for_write, &unknown);
        assert_eq!(check(1, true), Ok(()));
        assert_eq!(check(2, true), Err("partition is draining".into()));
        assert_eq!(check(2, false), Ok(()));
        for for_write in [false, true] {
            assert_eq!(check(4, for_write), Err("partition is invalid".into()));
            assert_eq!(check(-1, for_write), Err("negative partition id".into()));
        }
        // Without valid numbers everything is accepted.
        for scale in [scale(0, 0), scale(2, 0), scale(2, 3)] {
            assert_eq!(check_with(9, &scale, true, &unknown), Ok(()));
        }
    }

    #[test]
    fn drift() {
        let far = Err("counts are too far off".to_owned());
        for (assumed, actual, want) in [
            (4, 4, Ok(())),
            (3, 4, Ok(())),
            (2, 4, far.clone()),
            (1, 2, Ok(())),
            (6, 4, Ok(())),
            (7, 4, far.clone()),
            (12, 8, Ok(())),
            (13, 8, far.clone()),
            (6, 8, Ok(())),
            (5, 8, far),
        ] {
            let writes = check_with(0, &scale(20, actual), true, &client(1, assumed));
            assert_eq!(writes, want, "{assumed} {actual}");
            let reads = check_with(0, &scale(actual, 1), false, &client(assumed, 1));
            assert_eq!(reads, want, "{assumed} {actual}");
        }
        assert_eq!(check_with(0, &scale(8, 8), true, &client(0, 1)), Ok(()));
    }

    #[test]
    fn metadata() {
        let mut map = MetadataMap::new();
        assert_eq!(ClientView::from_headers(&map), ClientView::default());
        let info = PartitionScaleInfo {
            backlog_counts: vec![1, 2].into(),
            backlog_cap: 300,
            ..scale(4, 2)
        };
        map.insert_bin(COUNTS, MetadataValue::from_bytes(&encode(Some(&info))));
        map.insert(ESTIMATED_TASKS, "12".parse().unwrap());
        let want = ClientView {
            counts: Some(ClientPartitionCounts {
                read: 4,
                write: 2,
                backlog_count: vec![1, 2].into(),
                backlog_cap: 44,
            }),
            estimated_tasks: 12,
        };
        assert_eq!(ClientView::from_headers(&map), want);

        map.insert_bin(COUNTS, MetadataValue::from_bytes(&encode(None)));
        map.insert(ESTIMATED_TASKS, "-1".parse().unwrap());
        let view = ClientView::from_headers(&map);
        assert_eq!(view.counts, Some(ClientPartitionCounts::default()));
        assert_eq!(view.estimated_tasks, 0);

        map.insert_bin(COUNTS, MetadataValue::from_bytes(&[0xff]));
        map.insert(ESTIMATED_TASKS, "many".parse().unwrap());
        assert_eq!(ClientView::from_headers(&map), ClientView::default());
    }
}
