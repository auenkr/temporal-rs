//! Page tokens. A client may send a token from a Go node to a Rust node and back, so the bytes
//! follow Go: little-endian integers, `encoding/json` and `encoding/gob`.

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::error::{PersistenceError, Result};
use crate::time::{self, Time};

pub fn encode_i64(offset: i64) -> Vec<u8> {
    offset.to_le_bytes().to_vec()
}

pub fn decode_i64(payload: &[u8]) -> Result<i64> {
    let bytes = payload.try_into().map_err(|_| {
        PersistenceError::Other(format!("invalid token of {} length", payload.len()))
    })?;
    Ok(i64::from_le_bytes(bytes))
}

pub fn encode_json<T: Serialize>(token: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(token).map_err(|e| PersistenceError::Other(e.to_string()))
}

pub fn decode_json<T: DeserializeOwned>(payload: &[u8]) -> Result<T> {
    serde_json::from_slice(payload).map_err(|e| PersistenceError::Other(e.to_string()))
}

/// `[]byte` in Go JSON: standard base64, or null.
mod go_bytes {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(v))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        match Option::<String>::deserialize(d)? {
            Some(s) => STANDARD.decode(s).map_err(D::Error::custom),
            None => Ok(Vec::new()),
        }
    }
}

mod go_time {
    use super::{Time, time};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(v: &Time, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&time::to_rfc3339_nano(*v))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Time, D::Error> {
        let s = String::deserialize(d)?;
        time::parse_rfc3339(&s).ok_or_else(|| D::Error::custom(format!("invalid time {s:?}")))
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledTaskToken {
    #[serde(rename = "TaskID")]
    pub task_id: i64,
    #[serde(rename = "Timestamp", with = "go_time")]
    pub timestamp: Time,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[derive(Default)]
pub struct HistoryNodeToken {
    #[serde(rename = "LastNodeID")]
    pub last_node_id: i64,
    #[serde(rename = "LastTxnID")]
    pub last_txn_id: i64,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoryTreeBranchToken {
    #[serde(rename = "ShardID")]
    pub shard_id: i32,
    #[serde(rename = "TreeID", with = "go_bytes")]
    pub tree_id: Vec<u8>,
    #[serde(rename = "BranchID", with = "go_bytes")]
    pub branch_id: Vec<u8>,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MatchingTaskToken {
    #[serde(rename = "TaskPass", skip_serializing_if = "is_zero")]
    pub task_pass: i64,
    #[serde(rename = "TaskID")]
    pub task_id: i64,
}

fn is_zero(v: &i64) -> bool {
    *v == 0
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UserDataToken {
    #[serde(rename = "LastTaskQueueName")]
    pub last_task_queue_name: String,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct NexusEndpointToken {
    #[serde(rename = "LastID", with = "go_bytes")]
    pub last_id: Vec<u8>,
}

/// `historyPagingToken` in `go/common/persistence/json_history_token_serializer.go`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoryPagingToken {
    #[serde(rename = "LastEventID")]
    pub last_event_id: i64,
    /// The token of the store within the current range.
    #[serde(rename = "StoreToken", with = "go_bytes")]
    pub store_token: Vec<u8>,
    /// The branch range being read, or -1 before the first read.
    #[serde(rename = "CurrentRangeIndex")]
    pub current_range_index: i64,
    #[serde(rename = "FinalRangeIndex")]
    pub final_range_index: i64,
    #[serde(rename = "LastNodeID")]
    pub last_node_id: i64,
    #[serde(rename = "LastTransactionID")]
    pub last_transaction_id: i64,
}

/// The two values the SQL stores put into `encoding/gob` tokens.
pub mod gob {
    use super::*;

    const STRING_ID: i64 = 6;
    /// Go numbers user types per process, starting here. Decoders read the number from the stream.
    const STRUCT_ID: i64 = 65;

    fn put_uint(out: &mut Vec<u8>, v: u64) {
        if v < 0x80 {
            out.push(v as u8);
            return;
        }
        let bytes = v.to_be_bytes();
        let skip = (v.leading_zeros() / 8) as usize;
        out.push((8 - skip as u8).wrapping_neg());
        out.extend_from_slice(&bytes[skip..]);
    }

    fn put_int(out: &mut Vec<u8>, v: i64) {
        put_uint(out, ((v << 1) ^ (v >> 63)) as u64);
    }

    fn put_bytes(out: &mut Vec<u8>, v: &[u8]) {
        put_uint(out, v.len() as u64);
        out.extend_from_slice(v);
    }

    fn put_message(out: &mut Vec<u8>, body: &[u8]) {
        put_bytes(out, body);
    }

    struct Reader<'a>(&'a [u8]);

    impl<'a> Reader<'a> {
        fn take(&mut self, n: usize) -> Result<&'a [u8]> {
            if n > self.0.len() {
                return Err(corrupt());
            }
            let (head, tail) = self.0.split_at(n);
            self.0 = tail;
            Ok(head)
        }

        fn uint(&mut self) -> Result<u64> {
            let first = self.take(1)?[0];
            if first < 0x80 {
                return Ok(u64::from(first));
            }
            let n = first.wrapping_neg() as usize;
            if n > 8 {
                return Err(corrupt());
            }
            Ok(self
                .take(n)?
                .iter()
                .fold(0, |acc, b| (acc << 8) | u64::from(*b)))
        }

        fn int(&mut self) -> Result<i64> {
            let u = self.uint()?;
            Ok((u >> 1) as i64 ^ -((u & 1) as i64))
        }

        fn bytes(&mut self) -> Result<&'a [u8]> {
            let n = usize::try_from(self.uint()?).map_err(|_| corrupt())?;
            self.take(n)
        }

        /// The first value message, skipping type definitions. Returns the type ID and the body.
        fn value(&mut self) -> Result<(i64, Reader<'a>)> {
            loop {
                let mut msg = Reader(self.bytes()?);
                let id = msg.int()?;
                if id >= 0 {
                    return Ok((id, msg));
                }
            }
        }
    }

    fn corrupt() -> PersistenceError {
        PersistenceError::Internal("Error in deserialization: corrupt gob token".into())
    }

    pub fn encode_string(s: &str) -> Vec<u8> {
        let mut body = Vec::new();
        put_int(&mut body, STRING_ID);
        body.push(0); // a value that is not a struct
        put_bytes(&mut body, s.as_bytes());
        let mut out = Vec::new();
        put_message(&mut out, &body);
        out
    }

    pub fn decode_string(payload: &[u8]) -> Result<String> {
        let (id, mut msg) = Reader(payload).value()?;
        if id != STRING_ID || msg.uint()? != 0 {
            return Err(corrupt());
        }
        String::from_utf8(msg.bytes()?.to_vec()).map_err(|_| corrupt())
    }

    /// `taskQueuePageToken` in `go/common/persistence/sql/task_queues.go`.
    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct TaskQueuePageToken {
        pub min_range_hash: u32,
        pub min_task_queue_id: Vec<u8>,
    }

    impl TaskQueuePageToken {
        pub fn encode(&self) -> Vec<u8> {
            const UINT_ID: i64 = 3;
            const BYTES_ID: i64 = 5;

            let mut def = Vec::new();
            put_int(&mut def, -STRUCT_ID);
            put_uint(&mut def, 3); // wireType.StructT
            put_uint(&mut def, 1); // structType.CommonType
            put_uint(&mut def, 1); // CommonType.Name
            put_bytes(&mut def, b"taskQueuePageToken");
            put_uint(&mut def, 1); // CommonType.Id
            put_int(&mut def, STRUCT_ID);
            put_uint(&mut def, 0);
            put_uint(&mut def, 1); // structType.Field
            put_uint(&mut def, 2);
            for (name, id) in [("MinRangeHash", UINT_ID), ("MinTaskQueueId", BYTES_ID)] {
                put_uint(&mut def, 1);
                put_bytes(&mut def, name.as_bytes());
                put_uint(&mut def, 1);
                put_int(&mut def, id);
                put_uint(&mut def, 0);
            }
            put_uint(&mut def, 0);
            put_uint(&mut def, 0);

            let mut body = Vec::new();
            put_int(&mut body, STRUCT_ID);
            let mut delta = 1;
            if self.min_range_hash != 0 {
                put_uint(&mut body, delta);
                put_uint(&mut body, u64::from(self.min_range_hash));
            } else {
                delta = 2;
            }
            if !self.min_task_queue_id.is_empty() {
                put_uint(&mut body, delta);
                put_bytes(&mut body, &self.min_task_queue_id);
            }
            put_uint(&mut body, 0);

            let mut out = Vec::new();
            put_message(&mut out, &def);
            put_message(&mut out, &body);
            out
        }

        pub fn decode(payload: &[u8]) -> Result<Self> {
            let (_, mut msg) = Reader(payload).value()?;
            let mut token = Self::default();
            let mut field = 0;
            loop {
                match msg.uint()? {
                    0 => return Ok(token),
                    delta => field += delta,
                }
                match field {
                    1 => {
                        token.min_range_hash = u32::try_from(msg.uint()?).map_err(|_| corrupt())?
                    }
                    2 => token.min_task_queue_id = msg.bytes()?.to_vec(),
                    _ => return Err(corrupt()),
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn string_matches_go() {
            let hello = [0x08, 0x0c, 0x00, 0x05, b'h', b'e', b'l', b'l', b'o'];
            assert_eq!(encode_string("hello"), hello);
            assert_eq!(decode_string(&hello).unwrap(), "hello");
            assert_eq!(decode_string(&encode_string("")).unwrap(), "");
        }

        #[test]
        fn integers_match_the_gob_documentation() {
            let mut out = Vec::new();
            put_uint(&mut out, 256);
            put_int(&mut out, -129);
            assert_eq!(out, [0xfe, 0x01, 0x00, 0xfe, 0x01, 0x01]);
            let mut reader = Reader(&out);
            assert_eq!(reader.uint().unwrap(), 256);
            assert_eq!(reader.int().unwrap(), -129);
        }

        #[test]
        fn page_token_round_trip() {
            for (hash, id) in [
                (0, vec![]),
                (0, vec![1]),
                (u32::MAX, vec![]),
                (7, vec![9; 300]),
            ] {
                let token = TaskQueuePageToken {
                    min_range_hash: hash,
                    min_task_queue_id: id,
                };
                assert_eq!(TaskQueuePageToken::decode(&token.encode()).unwrap(), token);
            }
        }

        #[test]
        fn rejects_truncated_tokens() {
            let full = TaskQueuePageToken {
                min_range_hash: 70_000,
                min_task_queue_id: vec![1, 2, 3],
            }
            .encode();
            for n in 0..full.len() {
                assert!(TaskQueuePageToken::decode(&full[..n]).is_err());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_tokens_use_go_names() {
        let token = ScheduledTaskToken {
            task_id: 5,
            timestamp: Time::from_timestamp(1, 500_000_000).unwrap(),
        };
        let bytes = encode_json(&token).unwrap();
        assert_eq!(
            bytes,
            br#"{"TaskID":5,"Timestamp":"1970-01-01T00:00:01.5Z"}"#
        );
        assert_eq!(decode_json::<ScheduledTaskToken>(&bytes).unwrap(), token);

        let token = MatchingTaskToken {
            task_pass: 0,
            task_id: 3,
        };
        assert_eq!(encode_json(&token).unwrap(), br#"{"TaskID":3}"#);

        let token = HistoryTreeBranchToken {
            shard_id: 1,
            tree_id: vec![1, 2],
            branch_id: vec![],
        };
        let bytes = encode_json(&token).unwrap();
        assert_eq!(bytes, br#"{"ShardID":1,"TreeID":"AQI=","BranchID":""}"#);
        assert_eq!(
            decode_json::<HistoryTreeBranchToken>(&bytes).unwrap(),
            token
        );
    }
}
