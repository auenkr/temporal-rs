//! The headers of replication streams, which tell the shards at both ends.

use temporal_common::error::ServiceError;
use temporal_common::go::strconv;
use temporal_common::headers;
use tonic::metadata::{MetadataMap, MetadataValue};

const CLIENT_CLUSTER_ID: &str = "temporal-client-cluster-id";
const CLIENT_SHARD_ID: &str = "temporal-client-shard-id";
const SERVER_CLUSTER_ID: &str = "temporal-server-cluster-id";
const SERVER_SHARD_ID: &str = "temporal-server-shard-id";

/// A shard of one of several connected clusters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ClusterShardId {
    pub cluster_id: i32,
    pub shard_id: i32,
}

pub fn encode_cluster_shards(client: ClusterShardId, server: ClusterShardId) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    for (key, value) in [
        (CLIENT_CLUSTER_ID, client.cluster_id),
        (CLIENT_SHARD_ID, client.shard_id),
        (SERVER_CLUSTER_ID, server.cluster_id),
        (SERVER_SHARD_ID, server.shard_id),
    ] {
        metadata.insert(key, MetadataValue::from(value));
    }
    metadata
}

/// Returns the shards of the client and of the server.
pub fn decode_cluster_shards(
    metadata: &MetadataMap,
) -> Result<(ClusterShardId, ClusterShardId), ServiceError> {
    let client = ClusterShardId {
        cluster_id: number(metadata, CLIENT_CLUSTER_ID)?,
        shard_id: number(metadata, CLIENT_SHARD_ID)?,
    };
    let server = ClusterShardId {
        cluster_id: number(metadata, SERVER_CLUSTER_ID)?,
        shard_id: number(metadata, SERVER_SHARD_ID)?,
    };
    Ok((client, server))
}

fn number(metadata: &MetadataMap, key: &str) -> Result<i32, ServiceError> {
    let value = headers::get(metadata, key);
    if value.is_empty() {
        return Err(ServiceError::invalid_argument(
            "missing cluster & shard ID metadata",
        ));
    }
    if let Some(number) = strconv::parse_int(&value, 10) {
        // Go does not check the range either.
        return Ok(number as i32);
    }
    let digits = value.strip_prefix(['+', '-']).unwrap_or(&value);
    let reason = if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        "value out of range"
    } else {
        "invalid syntax"
    };
    Err(ServiceError::invalid_argument(format!(
        "unable to parse metadata key {key}: strconv.Atoi: parsing {}: {reason}",
        strconv::quote(&value)
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLIENT: ClusterShardId = ClusterShardId {
        cluster_id: 1,
        shard_id: 2,
    };
    const SERVER: ClusterShardId = ClusterShardId {
        cluster_id: -3,
        shard_id: i32::MAX,
    };

    #[test]
    fn round_trip() {
        let metadata = encode_cluster_shards(CLIENT, SERVER);
        assert_eq!(decode_cluster_shards(&metadata).unwrap(), (CLIENT, SERVER));
    }

    #[test]
    fn invalid() {
        for key in [
            CLIENT_CLUSTER_ID,
            CLIENT_SHARD_ID,
            SERVER_CLUSTER_ID,
            SERVER_SHARD_ID,
        ] {
            let mut metadata = encode_cluster_shards(CLIENT, SERVER);
            metadata.remove(key);
            let error = decode_cluster_shards(&metadata).unwrap_err();
            assert_eq!(error.message(), "missing cluster & shard ID metadata");
            for (value, reason) in [
                ("x", "invalid syntax"),
                ("-", "invalid syntax"),
                ("99999999999999999999", "value out of range"),
            ] {
                metadata.insert(key, value.parse().unwrap());
                let error = decode_cluster_shards(&metadata).unwrap_err();
                assert_eq!(
                    error.message(),
                    format!(
                        "unable to parse metadata key {key}: strconv.Atoi: parsing \"{value}\": {reason}"
                    )
                );
            }
        }
    }
}
