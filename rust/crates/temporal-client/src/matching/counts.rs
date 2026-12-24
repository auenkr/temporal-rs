//! What client and server tell each other about the partitions of a task queue.

use bytes::Bytes;
use prost::{DecodeError, Message};
use temporal_common::{go::strconv, headers};
use temporal_proto::temporal::server::api::taskqueue::v1::ClientPartitionCounts;
use tonic::metadata::{MetadataMap, MetadataValue};

const COUNTS: &str = "pcnt-bin";
const ESTIMATED_TASKS: &str = "etap";

/// The number of partitions that a task queue has, and their backlogs. Clients send what they know with each
/// request that may go to any partition. Servers answer with what is right, and refuse requests that relied
/// on wrong numbers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartitionCounts {
    pub read: i32,
    pub write: i32,
    /// Partitions with a larger backlog get no tasks if possible. Zero if backlogs do not matter. This and the
    /// backlogs are 8-bit floating point numbers (`common/number/compact8.go`).
    pub backlog_cap: u8,
    /// One for each partition.
    pub backlogs: Bytes,
}

impl PartitionCounts {
    /// Without valid counts, the dynamic config decides.
    pub fn is_valid(&self) -> bool {
        self.read > 0 && self.write > 0
    }

    /// Reads the header of a request, or the trailer of a response or status. Returns the default if there is
    /// none.
    pub fn from_metadata(metadata: &MetadataMap) -> Result<Self, DecodeError> {
        let Some(value) = metadata.get_bin(COUNTS) else {
            return Ok(Self::default());
        };
        // Go treats text that is not base64 as a broken connection.
        let value = value.to_bytes().unwrap_or_default();
        let counts = ClientPartitionCounts::decode(value)?;
        Ok(Self {
            read: counts.read,
            write: counts.write,
            backlog_cap: counts.backlog_cap as u8,
            backlogs: counts.backlog_count,
        })
    }

    /// For requests, which do not need the backlogs.
    pub fn set_header(&self, metadata: &mut MetadataMap) {
        let counts = ClientPartitionCounts {
            read: self.read,
            write: self.write,
            ..Default::default()
        };
        set(metadata, &counts);
    }

    /// For responses, and for the status of requests that failed.
    pub fn set_trailer(&self, metadata: &mut MetadataMap) {
        let counts = ClientPartitionCounts {
            read: self.read,
            write: self.write,
            backlog_cap: self.backlog_cap.into(),
            backlog_count: self.backlogs.clone(),
        };
        set(metadata, &counts);
    }
}

fn set(metadata: &mut MetadataMap, counts: &ClientPartitionCounts) {
    metadata.insert_bin(COUNTS, MetadataValue::from_bytes(&counts.encode_to_vec()));
}

/// Removes the trailer, which is not for the caller.
pub(super) fn take(metadata: &mut MetadataMap) -> PartitionCounts {
    let counts = PartitionCounts::from_metadata(metadata).unwrap_or_else(|error| {
        tracing::info!(%error, "partition count trailer parse error");
        PartitionCounts::default()
    });
    metadata.remove_bin(COUNTS);
    counts
}

/// The header with which the root partition can estimate how many tasks are added to all partitions: the
/// number of tasks that this one stands for. Zero if there is none.
pub fn estimated_tasks(metadata: &MetadataMap) -> i64 {
    strconv::parse_int(&headers::get(metadata, ESTIMATED_TASKS), 10)
        .unwrap_or_default()
        .max(0)
}

pub(super) fn set_estimated_tasks(metadata: &mut MetadataMap, tasks: i64) {
    if tasks > 0 {
        metadata.insert(ESTIMATED_TASKS, MetadataValue::from(tasks));
    } else {
        metadata.remove(ESTIMATED_TASKS);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata() {
        let counts = PartitionCounts {
            read: 6,
            write: 4,
            backlog_cap: 200,
            backlogs: Bytes::from_static(&[0, 255]),
        };
        let mut metadata = MetadataMap::new();
        assert_eq!(
            PartitionCounts::from_metadata(&metadata),
            Ok(PartitionCounts::default())
        );
        counts.set_trailer(&mut metadata);
        assert_eq!(
            PartitionCounts::from_metadata(&metadata),
            Ok(counts.clone())
        );
        assert_eq!(take(&mut metadata), counts);
        assert!(metadata.is_empty());
        counts.set_header(&mut metadata);
        let sent = PartitionCounts::from_metadata(&metadata).unwrap();
        assert_eq!((sent.read, sent.write, sent.backlog_cap), (6, 4, 0));
        assert!(sent.backlogs.is_empty());
        metadata.insert_bin(COUNTS, MetadataValue::from_bytes(b"this is not a message"));
        assert!(PartitionCounts::from_metadata(&metadata).is_err());
        assert_eq!(take(&mut metadata), PartitionCounts::default());
    }

    #[test]
    fn estimates() {
        let mut metadata = MetadataMap::new();
        assert_eq!(estimated_tasks(&metadata), 0);
        set_estimated_tasks(&mut metadata, 17);
        assert_eq!(metadata.get(ESTIMATED_TASKS).unwrap(), "17");
        assert_eq!(estimated_tasks(&metadata), 17);
        set_estimated_tasks(&mut metadata, 0);
        assert!(metadata.is_empty());
        for invalid in ["-1", "x", ""] {
            metadata.insert(ESTIMATED_TASKS, invalid.parse().unwrap());
            assert_eq!(estimated_tasks(&metadata), 0);
        }
    }
}
