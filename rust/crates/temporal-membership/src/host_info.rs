use temporal_common::farm::fingerprint64;

use crate::swim::Labels;

pub(crate) const SERVICE_NAME: &str = "serviceName";
pub(crate) const SERVICE_PORT: &str = "servicePort";
pub(crate) const DRAINING: &str = "draining";

/// A host that runs a service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostInfo {
    address: String,
    labels: Labels,
    labels_checksum: u64,
}

impl HostInfo {
    pub fn new(address: impl Into<String>, labels: Labels) -> Self {
        Self {
            address: address.into(),
            labels_checksum: labels_checksum(&labels),
            labels,
        }
    }

    /// The ip:port of the service's gRPC listener.
    pub fn address(&self) -> &str {
        &self.address
    }

    pub fn label(&self, key: &str) -> Option<&str> {
        self.labels.get(key).map(String::as_str)
    }

    pub(crate) fn labels_checksum(&self) -> u64 {
        self.labels_checksum
    }

    /// Whether the host is shutting down and asks for no new requests.
    pub fn is_draining(&self) -> bool {
        // What Go's strconv.ParseBool takes for true.
        matches!(
            self.label(DRAINING),
            Some("1" | "t" | "T" | "TRUE" | "true" | "True")
        )
    }
}

pub(crate) fn labels_checksum(labels: &Labels) -> u64 {
    labels.iter().fold(0, |sum, (key, value)| {
        let value = fingerprint64(value.as_bytes()).rotate_left(3);
        sum ^ fingerprint64(key.as_bytes()).wrapping_add(value)
    })
}
