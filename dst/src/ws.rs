//! WebSocket frames as the peer writes and reads them. Written from RFC 6455
//! and sharing nothing with slopio-ws, so a framing bug there cannot hide
//! behind the same bug here.

pub const CONTINUATION: u8 = 0x0;
pub const TEXT: u8 = 0x1;
pub const BINARY: u8 = 0x2;
pub const CLOSE: u8 = 0x8;
pub const PING: u8 = 0x9;
pub const PONG: u8 = 0xA;

/// A client's upgrade request, and the only answer a server may give it: the
/// key and its accept value are RFC 6455 §1.3's own example.
pub const REQUEST: &[u8] = b"GET /chat HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
    Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
    Sec-WebSocket-Version: 13\r\n\r\n";
pub const RESPONSE: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
    Connection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";

/// A frame on the wire. `first` is its whole first byte: FIN, RSV, opcode.
pub fn raw(first: u8, mask: Option<[u8; 4]>, payload: &[u8]) -> Vec<u8> {
    let mut out = header(first, mask.is_some(), payload.len() as u64);
    match mask {
        None => out.extend_from_slice(payload),
        Some(key) => {
            out.extend_from_slice(&key);
            out.extend(payload.iter().enumerate().map(|(i, b)| b ^ key[i % 4]));
        }
    }
    out
}

/// A frame header, up to the masking key: its length need not be the truth.
pub fn header(first: u8, masked: bool, len: u64) -> Vec<u8> {
    let bit = (masked as u8) << 7;
    let mut out = vec![first];
    match len {
        0..=125 => out.push(bit | len as u8),
        126..=0xFFFF => {
            out.push(bit | 126);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        }
        _ => {
            out.push(bit | 127);
            out.extend_from_slice(&len.to_be_bytes());
        }
    }
    out
}

/// A whole frame a server sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame<'a> {
    pub first: u8,
    pub masked: bool,
    pub payload: &'a [u8],
}

impl Frame<'_> {
    pub fn opcode(&self) -> u8 {
        self.first & 0xF
    }

    /// What makes it a frame a server may not send (§5.1, §5.2, §5.5). Ours
    /// never fragments, so FIN is always set.
    pub fn fault(&self) -> Option<&'static str> {
        match self.opcode() {
            _ if self.masked => Some("masked"),
            _ if self.first & 0x70 != 0 => Some("with reserved bits set"),
            _ if self.first & 0x80 == 0 => Some("without FIN"),
            CLOSE | PING | PONG if self.payload.len() > 125 => Some("of control, over 125 bytes"),
            TEXT if std::str::from_utf8(self.payload).is_err() => Some("of text, not UTF-8"),
            CLOSE if self.payload.len() == 1 => Some("of close, with half a code"),
            TEXT | BINARY | CLOSE | PING | PONG => None,
            _ => Some("of an unknown type"),
        }
    }

    /// A close frame's status code, if it has one.
    pub fn code(&self) -> Option<u16> {
        Some(u16::from_be_bytes(self.payload.get(..2)?.try_into().ok()?))
    }
}

/// The frame `bytes` start with and its length on the wire, once all of it
/// has arrived.
pub fn frame_at(bytes: &[u8]) -> Option<(Frame<'_>, usize)> {
    let (&first, &second) = (bytes.first()?, bytes.get(1)?);
    let (len, at) = match second & 0x7F {
        126 => (
            u16::from_be_bytes(bytes.get(2..4)?.try_into().ok()?) as u64,
            4,
        ),
        127 => (u64::from_be_bytes(bytes.get(2..10)?.try_into().ok()?), 10),
        n => (n as u64, 2),
    };
    let end = at + usize::try_from(len).ok()?;
    let frame = Frame {
        first,
        masked: second & 0x80 != 0,
        payload: bytes.get(at..end)?,
    };
    Some((frame, end))
}
