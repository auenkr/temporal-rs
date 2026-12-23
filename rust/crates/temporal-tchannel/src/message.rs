//! Encoding and decoding of frame payloads, without the fragmented arguments.

use crate::{Error, ErrorCode, SystemError};

pub const PROTOCOL_VERSION: u16 = 2;

/// Reads big-endian fields from a payload.
pub struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn bytes(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let (head, tail) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| Error::Protocol("message is truncated".into()))?;
        self.0 = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let mut out = [0; N];
        out.copy_from_slice(self.bytes(N)?);
        Ok(out)
    }

    pub fn u8(&mut self) -> Result<u8, Error> {
        Ok(self.array::<1>()?[0])
    }

    pub fn u16(&mut self) -> Result<u16, Error> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub fn u32(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, Error> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn len8_string(&mut self) -> Result<String, Error> {
        let len = self.u8()?;
        self.string(len.into())
    }

    fn len16_string(&mut self) -> Result<String, Error> {
        let len = self.u16()?;
        self.string(len.into())
    }

    /// Go strings may hold any bytes. Replacing invalid UTF-8 keeps the rest of the message usable.
    fn string(&mut self, len: usize) -> Result<String, Error> {
        Ok(String::from_utf8_lossy(self.bytes(len)?).into_owned())
    }
}

fn put_len8(out: &mut Vec<u8>, value: &str, what: &'static str) -> Result<(), Error> {
    out.push(u8::try_from(value.len()).map_err(|_| Error::TooLong(what))?);
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn put_len16(out: &mut Vec<u8>, value: &str, what: &'static str) -> Result<(), Error> {
    let len = u16::try_from(value.len()).map_err(|_| Error::TooLong(what))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tracing {
    pub span: u64,
    pub parent: u64,
    pub trace: u64,
    pub flags: u8,
}

impl Tracing {
    /// A new root span, as tchannel-go creates when no tracer is configured.
    pub fn random() -> Self {
        let id = rand::random::<u64>() >> 1;
        Self {
            span: id,
            parent: 0,
            trace: id,
            flags: 0,
        }
    }

    fn read(r: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            span: r.u64()?,
            parent: r.u64()?,
            trace: r.u64()?,
            flags: r.u8()?,
        })
    }

    fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.span.to_be_bytes());
        out.extend_from_slice(&self.parent.to_be_bytes());
        out.extend_from_slice(&self.trace.to_be_bytes());
        out.push(self.flags);
    }
}

pub type Headers = Vec<(String, String)>;

fn read_headers(r: &mut Reader<'_>) -> Result<Headers, Error> {
    let count = r.u8()?;
    (0..count)
        .map(|_| Ok((r.len8_string()?, r.len8_string()?)))
        .collect()
}

fn write_headers(out: &mut Vec<u8>, headers: &[(String, String)]) -> Result<(), Error> {
    out.push(u8::try_from(headers.len()).map_err(|_| Error::TooLong("header list"))?);
    for (key, value) in headers {
        put_len8(out, key, "header key")?;
        put_len8(out, value, "header value")?;
    }
    Ok(())
}

/// Init request and response, which have the same layout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Init {
    pub version: u16,
    pub params: Headers,
}

impl Init {
    pub fn read(payload: &[u8]) -> Result<Self, Error> {
        let mut r = Reader(payload);
        let version = r.u16()?;
        let count = r.u16()?;
        let params = (0..count)
            .map(|_| Ok((r.len16_string()?, r.len16_string()?)))
            .collect::<Result<_, Error>>()?;
        Ok(Self { version, params })
    }

    pub fn write(&self) -> Result<Vec<u8>, Error> {
        let mut out = self.version.to_be_bytes().to_vec();
        let count = u16::try_from(self.params.len()).map_err(|_| Error::TooLong("init params"))?;
        out.extend_from_slice(&count.to_be_bytes());
        for (key, value) in &self.params {
            put_len16(&mut out, key, "init key")?;
            put_len16(&mut out, value, "init value")?;
        }
        Ok(out)
    }

    pub fn param(&self, name: &str) -> Option<&str> {
        // Go reads the pairs into a map, so the last one wins.
        let found = self.params.iter().rev().find(|(key, _)| key == name);
        found.map(|(_, value)| value.as_str())
    }
}

/// Everything in a call request between the fragment flags and the checksum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallReq {
    pub ttl_ms: u32,
    pub tracing: Tracing,
    pub service: String,
    pub headers: Headers,
}

impl CallReq {
    pub fn read(r: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            ttl_ms: r.u32()?,
            tracing: Tracing::read(r)?,
            service: r.len8_string()?,
            headers: read_headers(r)?,
        })
    }

    pub fn write(&self) -> Result<Vec<u8>, Error> {
        let mut out = self.ttl_ms.to_be_bytes().to_vec();
        self.tracing.write(&mut out);
        put_len8(&mut out, &self.service, "service name")?;
        write_headers(&mut out, &self.headers)?;
        Ok(out)
    }
}

/// Everything in a call response between the fragment flags and the checksum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallRes {
    pub code: u8,
    pub tracing: Tracing,
    pub headers: Headers,
}

impl CallRes {
    pub fn read(r: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            code: r.u8()?,
            tracing: Tracing::read(r)?,
            headers: read_headers(r)?,
        })
    }

    pub fn write(&self) -> Result<Vec<u8>, Error> {
        let mut out = vec![self.code];
        self.tracing.write(&mut out);
        write_headers(&mut out, &self.headers)?;
        Ok(out)
    }
}

pub fn read_error(payload: &[u8]) -> Result<SystemError, Error> {
    let mut r = Reader(payload);
    let code = ErrorCode::from(r.u8()?);
    Tracing::read(&mut r)?;
    Ok(SystemError::new(code, r.len16_string()?))
}

pub fn write_error(err: &SystemError, tracing: Tracing) -> Vec<u8> {
    const MAX_MESSAGE: usize = 32 * 1024;
    let mut message = err.message.as_str();
    if message.len() > MAX_MESSAGE {
        message = &message[..message.floor_char_boundary(MAX_MESSAGE)];
    }
    let mut out = vec![err.code as u8];
    tracing.write(&mut out);
    out.extend_from_slice(&(message.len() as u16).to_be_bytes());
    out.extend_from_slice(message.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(a: &str, b: &str) -> (String, String) {
        (a.into(), b.into())
    }

    #[test]
    fn init_layout() {
        let init = Init {
            version: 2,
            params: vec![pair("k", "vw")],
        };
        let bytes = init.write().unwrap();
        assert_eq!(bytes, b"\x00\x02\x00\x01\x00\x01k\x00\x02vw");
        assert_eq!(Init::read(&bytes).unwrap(), init);
        assert!(Init::read(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn call_layouts() {
        let tracing = Tracing {
            span: 1,
            parent: 2,
            trace: 3,
            flags: 4,
        };
        let req = CallReq {
            ttl_ms: 258,
            tracing,
            service: "svc".into(),
            headers: vec![pair("as", "json")],
        };
        let bytes = req.write().unwrap();
        let mut want = vec![0, 0, 1, 2];
        want.extend([0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2]);
        want.extend([0, 0, 0, 0, 0, 0, 0, 3, 4]);
        want.extend(b"\x03svc\x01\x02as\x04json");
        assert_eq!(bytes, want);
        assert_eq!(CallReq::read(&mut Reader(&bytes)).unwrap(), req);

        let res = CallRes {
            code: 1,
            tracing,
            headers: vec![pair("as", "json")],
        };
        assert_eq!(
            CallRes::read(&mut Reader(&res.write().unwrap())).unwrap(),
            res
        );
    }

    #[test]
    fn error_round_trip() {
        let err = SystemError::new(ErrorCode::Declined, "closed channel");
        assert_eq!(
            read_error(&write_error(&err, Tracing::default())).unwrap(),
            err
        );
    }
}
