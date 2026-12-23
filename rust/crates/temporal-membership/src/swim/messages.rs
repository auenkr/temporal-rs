//! JSON bodies of the protocol. Field names are those of ringpop-go.

use serde::{Deserialize, Serialize};

use super::member::{Change, Labels, nullable};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Ping {
    #[serde(deserialize_with = "nullable")]
    pub changes: Vec<Change>,
    pub checksum: u32,
    pub source: String,
    #[serde(rename = "sourceIncarnationNumber")]
    pub source_incarnation: i64,
    pub app: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PingReq {
    pub source: String,
    #[serde(rename = "sourceIncarnationNumber")]
    pub source_incarnation: i64,
    pub target: String,
    pub checksum: u32,
    #[serde(deserialize_with = "nullable")]
    pub changes: Vec<Change>,
    pub app: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PingRes {
    #[serde(rename = "pingStatus")]
    pub ok: bool,
    pub target: String,
    #[serde(deserialize_with = "nullable")]
    pub changes: Vec<Change>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Join {
    pub app: String,
    pub source: String,
    #[serde(rename = "incarnationNumber")]
    pub incarnation: i64,
    /// Nanoseconds.
    pub timeout: i64,
    #[serde(
        deserialize_with = "nullable",
        skip_serializing_if = "Labels::is_empty"
    )]
    pub labels: Labels,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Joined {
    pub app: String,
    pub coordinator: String,
    #[serde(deserialize_with = "nullable")]
    pub membership: Vec<Change>,
    #[serde(rename = "membershipChecksum")]
    pub checksum: u32,
}
