//! Checksums of persisted records (`go/common/checksum`).

use prost::Message;
use temporal_proto::temporal::server::api::enums::v1::ChecksumFlavor;
use temporal_proto::temporal::server::api::persistence::v1::Checksum;
use thiserror::Error;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum ChecksumError {
    #[error("checksum mismatch error")]
    Mismatch,
    #[error("unknown checksum flavor {0}")]
    UnknownFlavor(i32),
}

/// CRC32 (IEEE) of the encoded message.
///
/// Go and Rust encode a message identically only if it has no map fields and no unknown fields, so
/// use this only for messages without them.
pub fn generate_crc32(payload: &impl Message, payload_version: i32) -> Checksum {
    let crc = crc32fast::hash(&payload.encode_to_vec());
    Checksum {
        version: payload_version,
        flavor: ChecksumFlavor::IeeeCrc32OverProto3Binary as i32,
        value: crc.to_be_bytes().to_vec().into(),
    }
}

pub fn verify(payload: &impl Message, checksum: &Checksum) -> Result<(), ChecksumError> {
    if checksum.flavor != ChecksumFlavor::IeeeCrc32OverProto3Binary as i32 {
        return Err(ChecksumError::UnknownFlavor(checksum.flavor));
    }
    if generate_crc32(payload, checksum.version).value != checksum.value {
        return Err(ChecksumError::Mismatch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::common::v1::WorkflowExecution;

    #[test]
    fn crc32_over_proto() {
        // Encodes to "\x0a\x09123456789"; the CRC is big-endian.
        let payload = WorkflowExecution {
            workflow_id: "123456789".to_owned(),
            run_id: String::new(),
        };
        let checksum = generate_crc32(&payload, 1);
        let expected = crc32fast::hash(b"\x0a\x09123456789").to_be_bytes();
        assert_eq!(checksum.value[..], expected);
        // Check value of CRC-32/ISO-HDLC, which is Go's IEEE polynomial.
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf4_3926);
        assert_eq!(checksum.version, 1);
        assert_eq!(verify(&payload, &checksum), Ok(()));

        let other = WorkflowExecution::default();
        assert_eq!(verify(&other, &checksum), Err(ChecksumError::Mismatch));
        let unknown = Checksum {
            flavor: 0,
            ..checksum
        };
        assert_eq!(
            verify(&payload, &unknown),
            Err(ChecksumError::UnknownFlavor(0))
        );
    }
}
