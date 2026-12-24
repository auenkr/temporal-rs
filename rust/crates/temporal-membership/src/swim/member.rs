use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};
use temporal_common::farm::fingerprint32;

pub type Labels = BTreeMap<String, String>;

/// Go's zero time in Unix seconds, which it sends for changes without a timestamp.
const NO_TIMESTAMP: i64 = -62_135_596_800;
/// Set by ringpop applications that place members on the ring by something else than their address.
const IDENTITY: &str = "__identity";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub enum Status {
    Alive,
    Suspect,
    Faulty,
    Leave,
    Tombstone,
    /// Kept as is, and beaten by every known status.
    Unknown(String),
}

impl Status {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Alive => "alive",
            Self::Suspect => "suspect",
            Self::Faulty => "faulty",
            Self::Leave => "leave",
            Self::Tombstone => "tombstone",
            Self::Unknown(other) => other,
        }
    }

    pub(super) fn precedence(&self) -> i8 {
        match self {
            Self::Alive => 0,
            Self::Suspect => 1,
            Self::Faulty => 2,
            Self::Leave => 3,
            Self::Tombstone => 4,
            Self::Unknown(_) => -1,
        }
    }

    /// Whether the member takes part in the cluster, and so gets pinged and is on the ring.
    pub fn is_reachable(&self) -> bool {
        matches!(self, Self::Alive | Self::Suspect)
    }
}

impl From<String> for Status {
    fn from(text: String) -> Self {
        match text.as_str() {
            "alive" => Self::Alive,
            "suspect" => Self::Suspect,
            "faulty" => Self::Faulty,
            "leave" => Self::Leave,
            "tombstone" => Self::Tombstone,
            _ => Self::Unknown(text),
        }
    }
}

impl From<Status> for String {
    fn from(status: Status) -> Self {
        status.as_str().to_owned()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Member {
    pub address: String,
    pub status: Status,
    #[serde(rename = "incarnationNumber")]
    pub incarnation: i64,
    #[serde(skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,
}

impl Member {
    pub fn identity(&self) -> &str {
        self.labels.get(IDENTITY).unwrap_or(&self.address)
    }

    /// The member's part of the membership checksum.
    pub(super) fn checksum_text(&self) -> String {
        let mut text = format!(
            "{}{}{}",
            self.address,
            self.status.as_str(),
            self.incarnation
        );
        // Left out when zero, for compatibility with versions that knew no labels.
        match labels_checksum(&self.labels) {
            0 => {}
            sum => text += &format!("#labels{sum}"),
        }
        text
    }

    /// Whether gossip about this member is news. `self` is what is known now.
    pub(super) fn is_superseded_by(&self, gossip: &Change) -> bool {
        let rank = |incarnation, status: &Status, labels| {
            (incarnation, status.precedence(), labels_checksum(labels))
        };
        rank(gossip.incarnation, &gossip.status, &gossip.labels)
            > rank(self.incarnation, &self.status, &self.labels)
    }
}

/// The checksum with which nodes find out whether they agree.
pub(crate) fn membership_checksum<'a>(members: impl Iterator<Item = &'a Member>) -> u32 {
    // Tombstones are left out so that full syncs do not bring them back.
    let listed = members.filter(|member| member.status != Status::Tombstone);
    let mut texts: Vec<_> = listed.map(Member::checksum_text).collect();
    texts.sort_unstable();
    let text: String = texts.into_iter().map(|text| text + ";").collect();
    fingerprint32(text.as_bytes())
}

/// XOR over the labels, so that their order does not matter.
fn labels_checksum(labels: &Labels) -> i32 {
    let sum = labels.iter().fold(0, |sum, (key, value)| {
        let mut bytes = Vec::with_capacity(8 + key.len() + value.len());
        for text in [key, value] {
            bytes.extend_from_slice(&(text.len() as u32).to_be_bytes());
            bytes.extend_from_slice(text.as_bytes());
        }
        sum ^ fingerprint32(&bytes)
    });
    sum as i32
}

/// Gossip about a member.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Change {
    #[serde(default)]
    pub source: String,
    #[serde(default, rename = "sourceIncarnationNumber")]
    pub source_incarnation: i64,
    pub address: String,
    #[serde(rename = "incarnationNumber")]
    pub incarnation: i64,
    pub status: Status,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tombstone: bool,
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "Labels::is_empty"
    )]
    pub labels: Labels,
    /// Unix seconds. Informative.
    #[serde(default = "no_timestamp")]
    pub timestamp: i64,
}

fn no_timestamp() -> i64 {
    NO_TIMESTAMP
}

/// Go writes nil slices and maps as `null`.
pub(super) fn nullable<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

impl Change {
    /// The state of `member` as told by `source`.
    pub fn new(member: &Member, source: &Member) -> Self {
        Self {
            source: source.address.clone(),
            source_incarnation: source.incarnation,
            address: member.address.clone(),
            incarnation: member.incarnation,
            status: member.status.clone(),
            tombstone: false,
            labels: member.labels.clone(),
            timestamp: NO_TIMESTAMP,
        }
    }

    pub fn to_member(&self) -> Member {
        Member {
            address: self.address.clone(),
            status: self.status.clone(),
            incarnation: self.incarnation,
            labels: self.labels.clone(),
        }
    }

    /// Tombstones travel as faulty members with a flag, which older versions understand.
    pub fn into_wire(mut self) -> Self {
        if self.status == Status::Tombstone {
            self.status = Status::Faulty;
            self.tombstone = true;
        }
        self
    }

    pub fn received(mut self) -> Self {
        if self.status == Status::Faulty && self.tombstone {
            self.status = Status::Tombstone;
        }
        self
    }

    pub fn overrides(&self, other: &Self) -> bool {
        (self.incarnation, self.status.precedence())
            > (other.incarnation, other.status.precedence())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub fn change(status: Status, incarnation: i64, labels: &[(&str, &str)]) -> Change {
        let labels = labels.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        let member = Member {
            address: "a:1".into(),
            status,
            incarnation,
            labels: labels.collect(),
        };
        Change::new(&member, &member)
    }

    #[test]
    fn precedence() {
        let ordered = [
            change(Status::Unknown("odd".into()), 1, &[]),
            change(Status::Alive, 1, &[]),
            change(Status::Suspect, 1, &[]),
            change(Status::Faulty, 1, &[]),
            change(Status::Leave, 1, &[]),
            change(Status::Tombstone, 1, &[]),
            change(Status::Alive, 2, &[]),
        ];
        for (i, old) in ordered.iter().enumerate() {
            for (j, new) in ordered.iter().enumerate() {
                assert_eq!(old.to_member().is_superseded_by(new), j > i);
                assert_eq!(new.overrides(old), j > i);
            }
        }
        // Labels only break ties, in one direction.
        let (a, b) = (
            change(Status::Alive, 1, &[("k", "1")]),
            change(Status::Alive, 1, &[("k", "2")]),
        );
        assert_ne!(
            a.to_member().is_superseded_by(&b),
            b.to_member().is_superseded_by(&a)
        );
    }

    #[test]
    fn wire_format_of_changes() {
        let mut sent = change(Status::Tombstone, 7, &[]).into_wire();
        assert_eq!(
            serde_json::to_string(&sent).unwrap(),
            r#"{"source":"a:1","sourceIncarnationNumber":7,"address":"a:1","incarnationNumber":7,"status":"faulty","tombstone":true,"timestamp":-62135596800}"#
        );
        sent = sent.received();
        assert_eq!(sent.status, Status::Tombstone);

        let read: Change = serde_json::from_str(
            r#"{"address":"a:1","incarnationNumber":1,"status":"odd","labels":null}"#,
        )
        .unwrap();
        assert_eq!(read.status, Status::Unknown("odd".into()));
        assert_eq!(read.timestamp, NO_TIMESTAMP);
    }
}
