use std::cell::RefCell;
use std::rc::Rc;

use slopio::io_driver::operations::io_traits::IoBuf;

use crate::frame::{MAX_HEADER_LEN, OpCode, encode_header};
use crate::split::{Shared, WsSender};

/// Connections of this thread that receive the same messages: a chat room, a
/// feed. Cheap to clone, every clone being the same set. Make as many as
/// needed; a connection may be in several.
///
/// A message is encoded and stored once, however many connections it goes to.
/// Each of them gets the messages sent while it is in the set, in order, and
/// in order with those of its own [`WsSender::send`].
///
/// A connection that cannot keep up is closed, so that none ever misses a
/// message without knowing: see [`send_text`](Self::send_text).
#[derive(Clone, Default)]
pub struct BroadcastSet(Rc<RefCell<Members>>);

#[derive(Default)]
struct Members {
    /// By id, hence in the order they joined.
    list: Vec<(u64, Rc<Shared>)>,
    next_id: u64,
}

/// A connection's place in a [`BroadcastSet`], left by dropping this.
#[must_use = "dropping it leaves the set"]
pub struct Membership {
    set: BroadcastSet,
    id: u64,
}

impl BroadcastSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Send the connection behind `sender` what this set is sent from now on,
    /// until the [`Membership`] drops. Being in a set does not keep a
    /// connection open: dropping its `WsSender` still closes it. One that
    /// joins twice gets everything twice.
    pub fn join(&self, sender: &WsSender) -> Membership {
        let mut members = self.0.borrow_mut();
        let id = members.next_id;
        members.next_id += 1;
        members.list.push((id, sender.shared().clone()));
        Membership {
            set: self.clone(),
            id,
        }
    }

    /// Queue a text message for every connection of the set, without waiting;
    /// returns how many it was queued for. Those closing or closed are skipped,
    /// and leave the set.
    ///
    /// One whose queue has no room left, by its `Config::max_outbound_bytes`,
    /// is too slow: its queue is dropped, [`WsReceiver::recv`] returns a
    /// `QuotaExceeded` error, and the connection closes with 1013 ("try again
    /// later") if its peer still reads. A connection with no bytes
    /// waiting takes a message of any size.
    ///
    /// Nothing is written before the caller next waits: a loop that sends more
    /// than `max_outbound_bytes` without an `await` in between finds every
    /// connection too slow.
    ///
    /// [`WsReceiver::recv`]: crate::WsReceiver::recv
    pub fn send_text(&self, text: &str) -> usize {
        self.send(OpCode::Text, text.as_bytes())
    }

    /// [`send_text`](Self::send_text), for a binary message.
    pub fn send_binary(&self, data: &[u8]) -> usize {
        self.send(OpCode::Binary, data)
    }

    /// Connections in the set. One that closed counts until its
    /// [`Membership`] drops, or until the next message.
    pub fn len(&self) -> usize {
        self.0.borrow().list.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn send(&self, opcode: OpCode, payload: &[u8]) -> usize {
        let mut members = self.0.borrow_mut();
        if members.list.is_empty() {
            return 0;
        }
        let frame = SharedFrame::new(opcode, payload);
        // One that takes no more never will again.
        members.list.retain(|(_, to)| to.broadcast(&frame));
        members.shrink();
        members.list.len()
    }
}

impl Members {
    /// A crowd left: so does its room.
    fn shrink(&mut self) {
        if self.list.len() < self.list.capacity() / 4 {
            self.list.shrink_to(self.list.capacity() / 2);
        }
    }
}

impl Drop for Membership {
    fn drop(&mut self) {
        let mut members = self.set.0.borrow_mut();
        if let Ok(at) = members.list.binary_search_by_key(&self.id, |(id, _)| *id) {
            members.list.remove(at);
            members.shrink();
        }
    }
}

/// A data frame as a server writes it, unmasked, its bytes shared by every
/// connection it goes to.
#[derive(Clone)]
pub(crate) struct SharedFrame {
    bytes: SharedBytes,
    header_len: u8,
    opcode: OpCode,
}

impl SharedFrame {
    fn new(opcode: OpCode, payload: &[u8]) -> Self {
        let mut header = [0; MAX_HEADER_LEN];
        let n = encode_header(&mut header, true, opcode, payload.len(), None);
        let mut bytes = Vec::with_capacity(n + payload.len());
        bytes.extend_from_slice(&header[..n]);
        bytes.extend_from_slice(payload);
        Self {
            bytes: SharedBytes(Rc::new(bytes)),
            header_len: n as u8,
            opcode,
        }
    }

    pub(crate) fn opcode(&self) -> OpCode {
        self.opcode
    }

    pub(crate) fn payload(&self) -> &[u8] {
        &self.whole()[self.header_len as usize..]
    }

    /// Header and payload.
    pub(crate) fn whole(&self) -> &[u8] {
        &self.bytes.0
    }

    pub(crate) fn into_bytes(self) -> SharedBytes {
        self.bytes
    }
}

/// Bytes nobody writes to any more: there is no way to them but `&`.
#[derive(Clone)]
pub(crate) struct SharedBytes(Rc<Vec<u8>>);

// SAFETY: the bytes are on the heap, where moving or cloning the `Rc` leaves
// them. They are all initialized, never change, as nothing here hands out a
// `&mut` to the `Vec`, and live for as long as any clone does.
unsafe impl IoBuf for SharedBytes {
    fn stable_ptr(&self) -> *const u8 {
        self.0.as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.0.len()
    }
}
