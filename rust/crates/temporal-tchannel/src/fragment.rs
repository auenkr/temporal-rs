//! Splitting the three call arguments over frames and putting them back together.

use crate::{
    ChecksumType, Error,
    checksum::Checksum,
    frame::{Frame, MAX_PAYLOAD_SIZE},
    message::Reader,
};

const MORE_FRAGMENTS: u8 = 0x01;
const CHUNK_HEADER: usize = 2;
const ARGS: usize = 3;

pub type Args = [Vec<u8>; ARGS];

struct Writer {
    id: u32,
    continue_kind: u8,
    checksum: Checksum,
    frames: Vec<Frame>,
    kind: u8,
    payload: Vec<u8>,
    checksum_at: usize,
}

impl Writer {
    fn start(&mut self, kind: u8, header: &[u8]) {
        self.kind = kind;
        self.payload = vec![0];
        self.payload.extend_from_slice(header);
        self.payload.push(self.checksum.kind().wire());
        self.checksum_at = self.payload.len();
        let end = self.checksum_at + self.checksum.kind().size();
        self.payload.resize(end, 0);
    }

    fn finish(&mut self, more: bool) {
        let mut payload = std::mem::take(&mut self.payload);
        payload[0] = if more { MORE_FRAGMENTS } else { 0 };
        let size = self.checksum.kind().size();
        payload[self.checksum_at..self.checksum_at + size]
            .copy_from_slice(&self.checksum.sum().to_be_bytes()[..size]);
        self.frames.push(Frame::new(self.kind, self.id, payload));
    }

    fn next_fragment(&mut self) {
        self.finish(true);
        self.start(self.continue_kind, &[]);
    }

    fn room(&self) -> usize {
        MAX_PAYLOAD_SIZE - self.payload.len()
    }

    /// Writes as much of `data` as fits in one chunk and returns the rest.
    fn chunk<'a>(&mut self, data: &'a [u8]) -> &'a [u8] {
        let (now, rest) = data.split_at(data.len().min(self.room() - CHUNK_HEADER));
        self.payload
            .extend_from_slice(&(now.len() as u16).to_be_bytes());
        self.payload.extend_from_slice(now);
        self.checksum.add(now);
        rest
    }
}

/// Builds the frames of a call. `kinds` are the types of the first and the following frames, and `header`
/// is the message-specific part of the first one.
pub fn split(
    kinds: (u8, u8),
    id: u32,
    header: &[u8],
    checksum: ChecksumType,
    args: [&[u8]; ARGS],
) -> Vec<Frame> {
    let mut w = Writer {
        id,
        continue_kind: kinds.1,
        checksum: Checksum::new(checksum),
        frames: Vec::new(),
        kind: kinds.0,
        payload: Vec::new(),
        checksum_at: 0,
    };
    w.start(kinds.0, header);
    for (index, arg) in args.into_iter().enumerate() {
        let mut rest = w.chunk(arg);
        while !rest.is_empty() {
            w.next_fragment();
            rest = w.chunk(rest);
        }
        // The next argument needs room for a chunk header and at least one byte. If there is none, an empty
        // chunk in the next fragment marks the end of this argument.
        if index + 1 < ARGS && w.room() <= CHUNK_HEADER {
            w.next_fragment();
            w.chunk(&[]);
        }
    }
    w.finish(false);
    w.frames
}

/// Collects the fragments of one call.
pub struct Assembler {
    checksum: Option<Checksum>,
    args: Args,
    current: usize,
    size: usize,
    max_size: usize,
}

impl Assembler {
    pub fn new(max_size: usize) -> Self {
        Self {
            checksum: None,
            args: Args::default(),
            current: 0,
            size: 0,
            max_size,
        }
    }

    pub fn checksum_type(&self) -> ChecksumType {
        self.checksum
            .as_ref()
            .map_or(ChecksumType::None, Checksum::kind)
    }

    /// Adds a fragment, given its flags and the payload from the checksum type on. Returns the arguments
    /// once the last fragment has been added.
    pub fn add(&mut self, flags: u8, mut r: Reader<'_>) -> Result<Option<Args>, Error> {
        let kind = ChecksumType::from_wire(r.u8()?)?;
        let first = self.checksum.is_none();
        let checksum = self.checksum.get_or_insert_with(|| Checksum::new(kind));
        if checksum.kind() != kind {
            return Err(Error::Protocol("checksum type changed mid-call".into()));
        }
        let want = if kind.size() > 0 { r.u32()? } else { 0 };
        if r.0.is_empty() {
            return Err(Error::Protocol("fragment has no chunks".into()));
        }
        // The first chunk continues the current argument; every later one starts the next.
        let mut starts_argument = false;
        while !r.0.is_empty() {
            let len = r.u16()?;
            let chunk = r.bytes(len.into())?;
            if starts_argument {
                self.current += 1;
            }
            starts_argument = true;
            let arg = self
                .args
                .get_mut(self.current)
                .ok_or_else(|| Error::Protocol("too many arguments".into()))?;
            self.size += chunk.len();
            if self.size > self.max_size {
                return Err(Error::Protocol(format!(
                    "message is larger than {} bytes",
                    self.max_size
                )));
            }
            arg.extend_from_slice(chunk);
            checksum.add(chunk);
        }
        if checksum.sum() != want {
            return Err(Error::Protocol(format!(
                "checksum mismatch in {} fragment",
                if first { "first" } else { "continuation" }
            )));
        }
        if flags & MORE_FRAGMENTS != 0 {
            return Ok(None);
        }
        if self.current != ARGS - 1 {
            return Err(Error::Protocol(
                "call ended before its last argument".into(),
            ));
        }
        Ok(Some(std::mem::take(&mut self.args)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(header: &[u8], args: [&[u8]; 3], checksum: ChecksumType) -> usize {
        let frames = split((3, 0x13), 7, header, checksum, args);
        let mut assembler = Assembler::new(1 << 20);
        for (i, frame) in frames.iter().enumerate() {
            assert!(frame.payload.len() <= MAX_PAYLOAD_SIZE);
            assert_eq!((frame.id, frame.kind), (7, if i == 0 { 3 } else { 0x13 }));
            let skip = 1 + if i == 0 { header.len() } else { 0 };
            let done = assembler
                .add(frame.payload[0], Reader(&frame.payload[skip..]))
                .unwrap();
            assert_eq!(done.is_some(), i + 1 == frames.len());
            if let Some(got) = done {
                assert_eq!(got.each_ref().map(Vec::as_slice), args);
            }
        }
        frames.len()
    }

    #[test]
    fn small_call_layout() {
        let frames = split((3, 0x13), 1, b"H", ChecksumType::None, [b"a", b"", b"bc"]);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload, b"\0H\0\0\x01a\0\0\0\x02bc");
    }

    #[test]
    fn arguments_ending_around_the_frame_boundary() {
        // flags, checksum type, checksum, chunk header
        let room = MAX_PAYLOAD_SIZE - 1 - 1 - 4 - 2;
        for len in room - 6..room + 6 {
            let big = vec![b'x'; len];
            for kind in [ChecksumType::Crc32, ChecksumType::Crc32C] {
                round_trip(b"", [&big, b"2", b"3"], kind);
                round_trip(b"", [&big, b"", b""], kind);
                round_trip(b"", [b"", &big, &big], kind);
                round_trip(b"", [b"", b"", &big], kind);
            }
        }
        // Exactly full: the next fragment has to start with an empty chunk.
        let big = vec![b'x'; room];
        let frames = split((3, 0x13), 1, b"", ChecksumType::Crc32, [&big, b"2", b"3"]);
        assert_eq!(frames.len(), 2);
        assert_eq!(&frames[1].payload[6..], b"\0\0\0\x012\0\x013");
    }

    #[test]
    fn large_arguments_span_many_frames() {
        let big: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        assert_eq!(
            round_trip(b"head", [b"m", b"h", &big], ChecksumType::Crc32),
            5
        );
    }

    #[test]
    fn rejects_corruption_and_oversized_messages() {
        let args: [&[u8]; 3] = [b"one", b"two", b"three"];
        let frame = split((3, 0x13), 1, b"", ChecksumType::Crc32, args).remove(0);
        let mut bad = frame.payload.clone();
        *bad.last_mut().unwrap() ^= 1;
        assert!(Assembler::new(99).add(0, Reader(&bad[1..])).is_err());
        assert!(
            Assembler::new(5)
                .add(0, Reader(&frame.payload[1..]))
                .is_err()
        );
        // Two arguments only, and no chunk at all.
        assert!(Assembler::new(99).add(0, Reader(b"\0\0\0\0\0")).is_err());
        assert!(Assembler::new(99).add(0, Reader(b"\0")).is_err());
        assert!(
            Assembler::new(99)
                .add(0, Reader(b"\0\0\0\0\0\0\0\0\0"))
                .is_err()
        );
    }
}
