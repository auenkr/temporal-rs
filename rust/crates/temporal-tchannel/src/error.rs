use std::{fmt, io, sync::Arc};

/// Codes carried by TChannel error frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ErrorCode {
    Invalid = 0x00,
    Timeout = 0x01,
    Cancelled = 0x02,
    Busy = 0x03,
    Declined = 0x04,
    Unexpected = 0x05,
    BadRequest = 0x06,
    Network = 0x07,
    Protocol = 0xff,
}

impl From<u8> for ErrorCode {
    fn from(code: u8) -> Self {
        match code {
            0x01 => Self::Timeout,
            0x02 => Self::Cancelled,
            0x03 => Self::Busy,
            0x04 => Self::Declined,
            0x05 => Self::Unexpected,
            0x06 => Self::BadRequest,
            0x07 => Self::Network,
            0xff => Self::Protocol,
            _ => Self::Invalid,
        }
    }
}

/// An error reported through an error frame rather than through a call response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemError {
    pub code: ErrorCode,
    pub message: String,
}

impl SystemError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl fmt::Display for SystemError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tchannel error {:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for SystemError {}

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    /// The peer answered with an error frame.
    #[error(transparent)]
    System(#[from] SystemError),
    #[error("i/o error: {0}")]
    Io(Arc<io::Error>),
    /// The peer sent something that violates the protocol.
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("timed out")]
    Timeout,
    #[error("connection closed")]
    ConnectionClosed,
    #[error("channel closed")]
    ChannelClosed,
    #[error("channel is already listening")]
    AlreadyListening,
    #[error("{0} is too long to send")]
    TooLong(&'static str),
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::Io(Arc::new(err))
    }
}
