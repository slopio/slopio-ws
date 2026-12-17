//! The clients of the simulations, and what they say.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use slopio::deterministic_testing::{
    Actor, ActorCx, Check, Dialogue, DialogueReport, ReadReply, WriteReply,
};

use crate::{Rng, ws};

/// What the world saw of a connection, filled in as it goes.
#[derive(Default)]
pub struct Seen {
    /// When the server was last given bytes, or had some taken.
    pub moved: Duration,
    /// Since when the write it has in hand is stuck.
    pub stuck: Option<Duration>,
    pub closed: Option<Duration>,
}

/// A dialogue that stops taking what the server writes after some bytes, for
/// a while or for good, and goes on talking; it notes what it sees either way.
pub struct Peer {
    dialogue: Dialogue,
    pub report: Rc<RefCell<DialogueReport>>,
    pub seen: Rc<RefCell<Seen>>,
    /// Bytes taken before it stops, and for how long.
    deaf: Option<(usize, Option<Duration>)>,
    taken: usize,
}

const HEARS_AGAIN: u64 = 100;

impl Peer {
    pub fn new(
        dialogue: Dialogue,
        report: Rc<RefCell<DialogueReport>>,
        deaf: Option<(usize, Option<Duration>)>,
    ) -> Self {
        Self {
            dialogue,
            report,
            seen: Rc::default(),
            deaf,
            taken: 0,
        }
    }

    /// Whether the connection is still up: a dead one refuses writes at once.
    fn alive(&self) -> bool {
        let report = self.report.borrow();
        report.fault.is_none() && report.failure.is_none()
    }
}

impl Actor for Peer {
    fn on_open(&mut self, cx: &mut ActorCx) {
        self.dialogue.on_open(cx);
    }

    fn read(&mut self, max: usize, cx: &mut ActorCx) -> ReadReply {
        let reply = self.dialogue.read(max, cx);
        if let ReadReply::Data(_) = reply {
            self.seen.borrow_mut().moved = cx.now();
        }
        reply
    }

    fn write(&mut self, bytes: &[u8], cx: &mut ActorCx) -> WriteReply {
        let mut offered = bytes;
        if let Some((after, lasts)) = self.deaf
            && self.alive()
        {
            let room = after.saturating_sub(self.taken);
            if room == 0 {
                let mut seen = self.seen.borrow_mut();
                if seen.stuck.is_none() {
                    cx.note(|| format!("deaf for {lasts:?}"));
                    seen.stuck = Some(cx.now());
                    if let Some(lasts) = lasts {
                        cx.timer(lasts, HEARS_AGAIN);
                    }
                }
                return WriteReply::Pending;
            }
            offered = &bytes[..room.min(bytes.len())];
        }
        let reply = self.dialogue.write(offered, cx);
        let mut seen = self.seen.borrow_mut();
        match reply {
            WriteReply::Accepted(n) | WriteReply::AcceptedAfter(n, _) => {
                self.taken += n;
                seen.moved = cx.now();
                seen.stuck = None;
            }
            WriteReply::Pending => {
                seen.stuck.get_or_insert(cx.now());
            }
            WriteReply::Error(_) => seen.stuck = None,
        }
        reply
    }

    fn on_closed(&mut self, cx: &mut ActorCx) {
        self.seen.borrow_mut().closed = Some(cx.now());
        self.dialogue.on_closed(cx);
    }

    fn on_timer(&mut self, tag: u64, cx: &mut ActorCx) {
        match tag {
            HEARS_AGAIN => self.deaf = None,
            _ => self.dialogue.on_timer(tag, cx),
        }
    }
}

/// A length, often one where the framing or the batching changes.
fn length(rng: &mut Rng) -> usize {
    const EDGES: [usize; 12] = [
        0, 1, 125, 126, 127, 4095, 4096, 4097, 16_384, 16_385, 65_535, 65_536,
    ];
    match rng.between(0, 5) {
        0 => EDGES[rng.upto((0, EDGES.len() - 1))],
        1 => rng.upto((0, 20_000)),
        _ => rng.upto((0, 300)),
    }
}

/// A message no other could be taken for.
pub fn message(rng: &mut Rng) -> (u8, Vec<u8>) {
    let len = length(rng);
    if rng.one_in(2) {
        return (ws::BINARY, (0..len).map(|_| rng.next_u64() as u8).collect());
    }
    let mut text = String::new();
    while text.len() < len {
        text.push(['a', 'z', '0', 'é', '漢', '🦀'][rng.upto((0, 5))]);
    }
    (ws::TEXT, text.into_bytes())
}

pub fn mask(rng: &mut Rng) -> Option<[u8; 4]> {
    Some((rng.next_u64() as u32).to_be_bytes())
}

/// The upgrade's answer, and nothing else.
pub fn response(got: &[u8]) -> Check {
    let n = got.len().min(ws::RESPONSE.len());
    match got[..n] == ws::RESPONSE[..n] {
        false => Check::Fail(String::from_utf8_lossy(got).into_owned()),
        true if n < ws::RESPONSE.len() => Check::More,
        true => Check::Pass(n),
    }
}
