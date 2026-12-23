//! `temporal.api.common.v1.DataBlob` as the stores see it.

/// `temporal.api.enums.v1.EncodingType`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum EncodingType {
    #[default]
    Unspecified = 0,
    Proto3 = 1,
    Json = 2,
}

impl EncodingType {
    /// The value Go writes to `data_encoding` columns (`EncodingType.String()`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "Unspecified",
            Self::Proto3 => "Proto3",
            Self::Json => "Json",
        }
    }

    /// Go's `EncodingTypeFromString`, which accepts both spellings.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "Unspecified" | "ENCODING_TYPE_UNSPECIFIED" => Some(Self::Unspecified),
            "Proto3" | "ENCODING_TYPE_PROTO3" => Some(Self::Proto3),
            "Json" | "ENCODING_TYPE_JSON" => Some(Self::Json),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DataBlob {
    pub data: Vec<u8>,
    pub encoding_type: EncodingType,
}

impl DataBlob {
    pub fn new(data: impl Into<Vec<u8>>, encoding_type: EncodingType) -> Self {
        Self {
            data: data.into(),
            encoding_type,
        }
    }

    pub fn proto3(data: impl Into<Vec<u8>>) -> Self {
        Self::new(data, EncodingType::Proto3)
    }

    /// Go's `NewDataBlob`: an unknown encoding becomes `Unspecified` and fails when deserialized.
    pub fn from_row(data: Vec<u8>, encoding: &str) -> Self {
        Self {
            data,
            encoding_type: EncodingType::parse(encoding).unwrap_or_default(),
        }
    }
}
