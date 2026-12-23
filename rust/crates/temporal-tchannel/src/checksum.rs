use crate::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChecksumType {
    None,
    /// CRC-32 (IEEE), what tchannel-go sends by default.
    #[default]
    Crc32,
    Crc32C,
}

impl ChecksumType {
    pub(crate) fn from_wire(code: u8) -> Result<Self, Error> {
        match code {
            0 => Ok(Self::None),
            1 => Ok(Self::Crc32),
            3 => Ok(Self::Crc32C),
            other => Err(Error::Protocol(format!(
                "unsupported checksum type {other}"
            ))),
        }
    }

    pub(crate) fn wire(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Crc32 => 1,
            Self::Crc32C => 3,
        }
    }

    pub(crate) fn size(self) -> usize {
        match self {
            Self::None => 0,
            Self::Crc32 | Self::Crc32C => 4,
        }
    }
}

/// Running checksum over the argument bytes of one message, across all its fragments.
pub(crate) enum Checksum {
    None,
    Crc32(crc32fast::Hasher),
    Crc32C(u32),
}

impl Checksum {
    pub fn new(kind: ChecksumType) -> Self {
        match kind {
            ChecksumType::None => Self::None,
            ChecksumType::Crc32 => Self::Crc32(crc32fast::Hasher::new()),
            ChecksumType::Crc32C => Self::Crc32C(0),
        }
    }

    pub fn kind(&self) -> ChecksumType {
        match self {
            Self::None => ChecksumType::None,
            Self::Crc32(_) => ChecksumType::Crc32,
            Self::Crc32C(_) => ChecksumType::Crc32C,
        }
    }

    pub fn add(&mut self, data: &[u8]) {
        match self {
            Self::None => {}
            Self::Crc32(hasher) => hasher.update(data),
            Self::Crc32C(sum) => *sum = crc32c::crc32c_append(*sum, data),
        }
    }

    /// The sum so far. Zero for `None`, which is never put on the wire.
    pub fn sum(&self) -> u32 {
        match self {
            Self::None => 0,
            Self::Crc32(hasher) => hasher.clone().finalize(),
            Self::Crc32C(sum) => *sum,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_values_are_cumulative() {
        for (kind, want) in [
            (ChecksumType::Crc32, 0xcbf4_3926),
            (ChecksumType::Crc32C, 0xe306_9283),
        ] {
            let mut sum = Checksum::new(kind);
            sum.add(b"1234");
            sum.sum();
            sum.add(b"56789");
            assert_eq!(sum.sum(), want);
        }
    }
}
