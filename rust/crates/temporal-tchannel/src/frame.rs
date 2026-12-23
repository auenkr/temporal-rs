use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const HEADER_SIZE: usize = 16;
pub const MAX_PAYLOAD_SIZE: usize = u16::MAX as usize - HEADER_SIZE;

pub mod kind {
    pub const INIT_REQ: u8 = 0x01;
    pub const INIT_RES: u8 = 0x02;
    pub const CALL_REQ: u8 = 0x03;
    pub const CALL_RES: u8 = 0x04;
    pub const CALL_REQ_CONTINUE: u8 = 0x13;
    pub const CALL_RES_CONTINUE: u8 = 0x14;
    pub const PING_REQ: u8 = 0xd0;
    pub const PING_RES: u8 = 0xd1;
    pub const ERROR: u8 = 0xff;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub kind: u8,
    pub id: u32,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn new(kind: u8, id: u32, payload: Vec<u8>) -> Self {
        debug_assert!(payload.len() <= MAX_PAYLOAD_SIZE);
        Self { kind, id, payload }
    }

    pub async fn read<R: AsyncRead + Unpin + ?Sized>(reader: &mut R) -> io::Result<Self> {
        let mut header = [0u8; HEADER_SIZE];
        reader.read_exact(&mut header).await?;
        let size = usize::from(u16::from_be_bytes([header[0], header[1]]));
        let Some(payload_size) = size.checked_sub(HEADER_SIZE) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid frame size {size}"),
            ));
        };
        let mut payload = vec![0; payload_size];
        reader.read_exact(&mut payload).await?;
        Ok(Self {
            kind: header[2],
            id: u32::from_be_bytes([header[4], header[5], header[6], header[7]]),
            payload,
        })
    }

    /// Writes the frame without flushing.
    pub async fn write<W: AsyncWrite + Unpin + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        let size = u16::try_from(HEADER_SIZE + self.payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
        let mut header = [0u8; HEADER_SIZE];
        header[..2].copy_from_slice(&size.to_be_bytes());
        header[2] = self.kind;
        header[4..8].copy_from_slice(&self.id.to_be_bytes());
        writer.write_all(&header).await?;
        writer.write_all(&self.payload).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_layout() {
        let frame = Frame::new(kind::PING_REQ, 0x01020304, vec![9, 8]);
        let mut out = Vec::new();
        frame.write(&mut out).await.unwrap();
        assert_eq!(
            out,
            [0, 18, 0xd0, 0, 1, 2, 3, 4, 0, 0, 0, 0, 0, 0, 0, 0, 9, 8]
        );
        assert_eq!(Frame::read(&mut out.as_slice()).await.unwrap(), frame);
    }

    #[tokio::test]
    async fn rejects_undersized_and_truncated_frames() {
        let mut bytes = [0u8; 16];
        bytes[1] = 15;
        assert!(Frame::read(&mut bytes.as_slice()).await.is_err());
        bytes[1] = 17;
        assert!(Frame::read(&mut bytes.as_slice()).await.is_err());
    }
}
