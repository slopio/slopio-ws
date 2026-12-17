//! The server under a world drawn from a seed.
//!
//! No scenario here is written by hand. Each seed draws how many clients
//! connect and when, what each says, how it leaves, and which of three echo
//! programs serves it: fed and flushed in batches, sent back from reused
//! buffers, or through `split`. A client sends rounds of messages, fragmented
//! anywhere, pings in between, in sends of any grouping that reach the server
//! in pieces of any size, and waits for every echo and pong before the next
//! round. Then it closes, waits to be closed, hangs up, breaks the protocol,
//! or goes quiet. Some never finish their upgrade request; some stop reading,
//! for a while or for good, and go on talking.
//!
//! Each seed also draws how hostile the world is, one axis at a time: clients
//! that reset in the middle of a send, vanish, or make a send of the server's
//! fail; sends taken only in part or drained slowly; a kernel that interrupts
//! or ends the multishot read on its own; buffers that run out; a graceful
//! shutdown in the middle of it all.
//!
//! What must hold whatever the seed, besides nothing panicking:
//!
//! - what a client is sent is whole, valid frames, its own messages back in
//!   order, and nothing after a close frame;
//! - a healthy client gets every echo and every pong, and the connection ends
//!   for the reason it should, with the close code it should;
//! - no write outlives `write_timeout`, and no connection its deadlines;
//! - `split` never queues more than `max_outbound_bytes`;
//! - nothing is left open, owed or in flight.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use popple_ws::{
    CloseFrame, Config, HandshakeError, Message, Plain, SendError, Shutdown, Upgrade, WebSocket,
};
use popple_ws_dst::ws::{self, Frame, frame_at, header, raw};
use popple_ws_dst::{
    Profile, Rng, Slot, assert_explored, explore, judge, kind, leftovers, profile, ring, seeds,
    spread,
};
use slopio::deterministic_testing::{
    AcceptEvent, Actor, ActorCx, Check, Dialogue, DialogueReport, FakeRingHandle, Fault, FdKind,
    ReadReply, Scripted, WriteReply, mint,
};
use slopio::io_driver::operations::sockets::SocketWrapper;
use slopio::io_driver::operations::sockets::multi_accept::MultiAccept;
use slopio::runtime::select::{SelectResult, select};
use slopio::runtime::time::Sleep;
use slopio::runtime::{RuntimeInner, spawn};
use slopio::streams::StreamExt;

// Small buffers, so a frame spans many completions, and few enough of them
// that the clients of one run can drain the ring.
slopio::define_buf_ring!(
    DstRing,
    bgid = 0,
    buffer_size = 512,
    ring_size = 16,
    pool_size = 64
);

const SEEDS: u64 = 2000;

/// Inclusive ranges.
const CLIENTS: (usize, usize) = (1, 5);
const ROUNDS: (usize, usize) = (0, 4);
const MESSAGES: (usize, usize) = (1, 6);

/// The runtime's timers tick every 10 ms; what a deadline may be late by.
const SLACK: Duration = Duration::from_millis(40);

/// The largest message the server takes.
const LIMIT: usize = 100_000;

const GOING_AWAY: u16 = 1001;

/// How the server echoes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Program {
    /// `feed` while `has_ready`, then `flush`.
    Batches,
    /// `send_binary` and `send_text`, the buffer handed back each time.
    Buffers,
    /// Through `split`.
    Split,
}

/// How a client leaves once it said everything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leave {
    /// Starts the closing handshake, with this code or none.
    Closes(Option<u16>),
    /// The server starts it; the client answers, or never does.
    IsClosed { answers: bool },
    /// FIN, without a close frame.
    HangsUp,
    /// Breaks the protocol, to be closed with this code.
    Violates(u16),
    /// Says nothing more, and waits to be let go.
    Quiet,
    /// Never finishes its upgrade request.
    NeverUpgrades,
    /// Never waited for an answer: it stopped reading, and talks on.
    Deaf,
}

/// Why the server's side of a connection ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum End {
    /// Both close frames went through.
    Closed,
    /// The peer never answered our close frame.
    CloseTimeout,
    IdleTimeout,
    WriteTimeout,
    HandshakeTimeout,
    /// The peer was refused for breaking the protocol.
    Protocol,
    /// FIN without a close frame.
    Eof,
    /// The socket failed.
    Broken,
    /// `split`'s budget was spent.
    Full,
}

impl End {
    fn of(e: &io::Error) -> Self {
        match (e.kind(), e.to_string().as_str()) {
            (io::ErrorKind::TimedOut, "idle timeout") => Self::IdleTimeout,
            (io::ErrorKind::TimedOut, "no close frame from the peer") => Self::CloseTimeout,
            (io::ErrorKind::TimedOut, "the peer does not read") => Self::WriteTimeout,
            (io::ErrorKind::InvalidData, _) => Self::Protocol,
            (io::ErrorKind::UnexpectedEof, _) => Self::Eof,
            _ => Self::Broken,
        }
    }
}

/// What one client says, and what becomes of it.
struct Plan {
    program: Program,
    config: Config,
    leave: Leave,
    /// Data messages, in order, as opcode and payload.
    messages: Vec<(u8, Vec<u8>)>,
    pings: Vec<Vec<u8>>,
    /// It stops reading for a while, short enough to be forgiven.
    dozes: bool,
}

/// What the world saw of a connection, filled in as it goes.
#[derive(Default)]
struct Seen {
    /// When the server was last given bytes, or had some taken.
    moved: Duration,
    /// Since when the write it has in hand is stuck.
    stuck: Option<Duration>,
    closed: Option<Duration>,
}

struct Client {
    fd: i32,
    plan: Rc<Plan>,
    report: Rc<RefCell<DialogueReport>>,
    seen: Rc<RefCell<Seen>>,
    end: Rc<Cell<Option<End>>>,
}

/// A dialogue that stops taking what the server writes after some bytes, for
/// a while or for good, and goes on talking; it notes what it sees either way.
struct Peer {
    dialogue: Dialogue,
    report: Rc<RefCell<DialogueReport>>,
    seen: Rc<RefCell<Seen>>,
    /// Bytes taken before it stops, and for how long.
    deaf: Option<(usize, Option<Duration>)>,
    taken: usize,
}

const HEARS_AGAIN: u64 = 100;

impl Peer {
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
fn message(rng: &mut Rng) -> (u8, Vec<u8>) {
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

fn mask(rng: &mut Rng) -> Option<[u8; 4]> {
    Some((rng.next_u64() as u32).to_be_bytes())
}

/// A round's frames: `messages` fragmented anywhere, `pings` between them and
/// between their fragments.
fn frames(rng: &mut Rng, messages: &[(u8, Vec<u8>)], pings: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for (opcode, payload) in messages {
        let (mut at, mut opcode) = (0, *opcode);
        while rng.one_in(3) {
            let end = rng.upto((at, payload.len()));
            out.push(raw(opcode, mask(rng), &payload[at..end]));
            (at, opcode) = (end, ws::CONTINUATION);
        }
        out.push(raw(0x80 | opcode, mask(rng), &payload[at..]));
    }
    // Left to right, so the pings go out in the order they are listed.
    let mut from = 0;
    for ping in pings {
        let at = rng.upto((from, out.len()));
        out.insert(at, raw(0x80 | ws::PING, mask(rng), ping));
        from = at + 1;
    }
    out
}

/// Everything up to the `echoes`-th data message and `pongs`-th pong of a
/// round, whatever pings come between. Their content is checked at the end,
/// on all that was sent. A graceful shutdown may close first: `closed` says
/// so, and no later round waits for anything.
fn answers(echoes: usize, pongs: usize, closed: Rc<Cell<bool>>) -> impl FnMut(&[u8]) -> Check {
    move |got| {
        if closed.get() {
            return Check::Pass(got.len());
        }
        let (mut data, mut pong, mut at) = (0, 0, 0);
        while (data, pong) != (echoes, pongs) {
            let Some((frame, len)) = frame_at(&got[at..]) else {
                return Check::More;
            };
            at += len;
            match frame.opcode() {
                ws::TEXT | ws::BINARY => data += 1,
                ws::PONG => pong += 1,
                ws::CLOSE if frame.code() == Some(GOING_AWAY) => {
                    closed.set(true);
                    return Check::Pass(at);
                }
                ws::CLOSE => return Check::Fail(format!("closed with {:?}", frame.code())),
                _ => {}
            }
        }
        Check::Pass(at)
    }
}

/// A close frame with this code, after any pings.
fn closes(want: Option<u16>, closed: Rc<Cell<bool>>) -> impl FnMut(&[u8]) -> Check {
    move |got| {
        if closed.get() {
            return Check::Pass(got.len());
        }
        let mut at = 0;
        while let Some((frame, len)) = frame_at(&got[at..]) {
            at += len;
            match (frame.opcode(), frame.code()) {
                (ws::PING, _) => {}
                (ws::CLOSE, code) if code == want || code == Some(GOING_AWAY) => {
                    return Check::Pass(at);
                }
                other => return Check::Fail(format!("{other:?} for a close with {want:?}")),
            }
        }
        Check::More
    }
}

fn response(got: &[u8]) -> Check {
    let n = got.len().min(ws::RESPONSE.len());
    match got[..n] == ws::RESPONSE[..n] {
        false => Check::Fail(String::from_utf8_lossy(got).into_owned()),
        true if n < ws::RESPONSE.len() => Check::More,
        true => Check::Pass(n),
    }
}

/// Bytes that break the protocol, and the close code they deserve.
fn violation(rng: &mut Rng) -> (Vec<u8>, u16) {
    let key = mask(rng);
    match rng.between(0, 8) {
        0 => (raw(0xC0 | ws::TEXT, key, b"reserved bit"), 1002),
        1 => (raw(0x80 | ws::TEXT, None, b"unmasked"), 1002),
        2 => (raw(0x83, key, b"unknown opcode"), 1002),
        3 => (raw(ws::PING, key, b"fragmented ping"), 1002),
        4 => (raw(0x80, key, b"continues nothing"), 1002),
        5 => (raw(0x80 | ws::PING, key, &[0; 126]), 1002),
        6 => (raw(0x80 | ws::TEXT, key, b"not UTF-8 \xFF"), 1007),
        7 => (raw(0x80 | ws::CLOSE, key, &1005u16.to_be_bytes()), 1002),
        // Refused on its header: the payload never comes.
        _ => {
            let mut bytes = header(0x80 | ws::BINARY, true, LIMIT as u64 + 1);
            bytes.extend([0; 4]);
            (bytes, 1009)
        }
    }
}

/// `frames` grouped into sends of the seed's choosing, glued to `pending`.
fn sends(
    rng: &mut Rng,
    mut dialogue: Dialogue,
    mut pending: Vec<u8>,
    frames: Vec<Vec<u8>>,
) -> Dialogue {
    for frame in frames {
        pending.extend(frame);
        if rng.one_in(2) {
            dialogue = dialogue.send(std::mem::take(&mut pending));
            if rng.one_in(4) {
                dialogue = dialogue.wait(rng.millis(0, 20));
            }
        }
    }
    match pending.is_empty() {
        true => dialogue,
        false => dialogue.send(pending),
    }
}

/// One client, under `profile`; `stopped` if the server shuts down mid-run.
fn client(rng: &mut Rng, profile: &Profile, stopped: bool) -> (Plan, Peer) {
    let program = [Program::Batches, Program::Buffers, Program::Split][rng.upto((0, 2))];
    let leave = match rng.between(0, if stopped { 2 } else { 13 }) {
        0 => Leave::Closes(Some([1000, 1001, 3000, 4999][rng.upto((0, 3))])),
        1 => Leave::Closes(None),
        2 | 3 => Leave::HangsUp,
        4 | 5 => Leave::IsClosed { answers: true },
        6 => Leave::IsClosed { answers: false },
        7 | 8 => Leave::Violates(0),
        9 | 10 => Leave::Quiet,
        11 => Leave::NeverUpgrades,
        _ => Leave::Deaf,
    };
    // Past `close_timeout`, so which of the two ends a connection is known.
    let idle = rng.millis(300, 500);
    let mut config = Config {
        max_frame_size: LIMIT,
        max_message_size: LIMIT,
        handshake_timeout: rng.millis(100, 200),
        idle_timeout: Some(idle),
        ping_interval: rng.one_in(2).then(|| idle / 3),
        close_timeout: rng.millis(100, 200),
        write_timeout: rng.millis(100, 300),
        max_outbound_bytes: usize::MAX >> 1,
        allowed_origins: &[],
    };

    let closed = Rc::new(Cell::new(false));
    let mut dialogue = Dialogue::new();
    let mut plan_messages = Vec::new();
    let mut plan_pings = Vec::new();
    let mut leave = leave;
    let rounds = match leave {
        Leave::NeverUpgrades => 0,
        Leave::Deaf => 1,
        // It is closed once its last message is echoed.
        Leave::IsClosed { .. } => rng.upto((1, ROUNDS.1)),
        _ => rng.upto(ROUNDS),
    };
    // A client may talk before its upgrade is answered.
    let eager = rng.one_in(3);
    let mut pending = ws::REQUEST.to_vec();
    if leave == Leave::NeverUpgrades {
        pending.truncate(rng.upto((0, ws::REQUEST.len() - 1)));
        dialogue = dialogue.send(pending);
        // Dripping bytes does not stretch the deadline.
        for _ in 0..rng.upto((0, 10)) {
            dialogue = dialogue.wait(rng.millis(10, 50)).send(*b"x");
        }
    } else {
        if rounds == 0 || !eager {
            dialogue = dialogue
                .send(std::mem::take(&mut pending))
                .expect("the upgrade's answer", response);
        }
        for round in 0..rounds {
            let messages: Vec<_> = (0..rng.upto(MESSAGES)).map(|_| message(rng)).collect();
            let last = round + 1 == rounds;
            // Closed on its last message, it may not see a later pong.
            let pings = match leave {
                Leave::IsClosed { .. } if last => 0,
                _ => rng.upto((0, 3)),
            };
            let pings: Vec<Vec<u8>> = (0..pings)
                .map(|_| {
                    (0..rng.upto((0, 125)))
                        .map(|_| rng.next_u64() as u8)
                        .collect()
                })
                .collect();
            let wire = frames(rng, &messages, &pings);
            dialogue = sends(rng, dialogue, std::mem::take(&mut pending), wire);
            if leave != Leave::Deaf {
                if round == 0 && eager {
                    dialogue = dialogue.expect("the upgrade's answer", response);
                }
                dialogue = dialogue.expect(
                    format!("{} echoes, {} pongs", messages.len(), pings.len()),
                    answers(messages.len(), pings.len(), closed.clone()),
                );
                if rng.one_in(2) {
                    dialogue = dialogue.wait(rng.millis(0, 20));
                }
            }
            plan_messages.extend(messages);
            plan_pings.extend(pings);
        }
    }
    let code = |code: Option<u16>| code.map_or(Vec::new(), |c| c.to_be_bytes().to_vec());
    let bye = |rng: &mut Rng, c| raw(0x80 | ws::CLOSE, mask(rng), &code(c));
    match leave {
        Leave::Closes(code) => {
            let bytes = bye(rng, code);
            dialogue = dialogue.send(bytes);
            dialogue = dialogue
                .expect("the close reply", closes(code, closed.clone()))
                .close();
        }
        Leave::IsClosed { answers } => {
            dialogue = dialogue.expect("the server's close", closes(Some(1000), closed.clone()));
            if answers {
                dialogue = dialogue.send(bye(rng, Some(1000))).close();
            }
        }
        Leave::HangsUp => dialogue = dialogue.close(),
        Leave::Violates(_) => {
            let (bytes, code) = violation(rng);
            leave = Leave::Violates(code);
            dialogue = dialogue
                .send(bytes)
                .expect("to be refused", closes(Some(code), closed.clone()))
                .close();
        }
        Leave::Quiet => {
            dialogue = dialogue.expect("to be let go", closes(Some(GOING_AWAY), closed.clone()));
        }
        Leave::NeverUpgrades => {}
        Leave::Deaf => {
            // Never idle, and always owed a pong.
            for _ in 0..40 {
                let ping = raw(0x80 | ws::PING, mask(rng), b"still here");
                dialogue = dialogue.wait(Duration::from_millis(20)).send(ping);
            }
            if rng.one_in(2) {
                config.max_outbound_bytes = rng.upto((1, 10_000));
            }
        }
    }

    // What the server is sure to send, so that it does get stuck.
    let owed = ws::RESPONSE.len() + plan_messages.iter().map(|(_, p)| p.len()).sum::<usize>();
    let deaf = match leave {
        Leave::Deaf => Some((rng.upto((0, owed)), None)),
        _ if rng.one_in(4) => Some((rng.upto((0, 8000)), Some(rng.millis(0, 50)))),
        _ => None,
    };
    let steps = 4 * rounds + 4;
    dialogue = dialogue
        .faults(spread(
            profile.faults,
            2 * rounds + 2,
            steps,
            2 * rounds + 2,
        ))
        .short_writes(profile.short_writes);
    if let Some(max) = profile.write_latency {
        dialogue = dialogue.write_latency(Duration::ZERO, max);
    }
    let (dialogue, report) = dialogue.build();
    let plan = Plan {
        program,
        config,
        leave,
        messages: plan_messages,
        pings: plan_pings,
        dozes: deaf.is_some() && leave != Leave::Deaf,
    };
    let peer = Peer {
        dialogue,
        report,
        seen: Rc::default(),
        deaf,
        taken: 0,
    };
    (plan, peer)
}

/// The program under test: upgrade, echo, and see the connection to its end.
async fn serve(socket: SocketWrapper, plan: Rc<Plan>, shutdown: Shutdown) -> End {
    let transport = Plain::<DstRing>::new(socket);
    let upgraded = async { Upgrade::read(transport, plan.config).await?.accept().await };
    let mut ws = match upgraded.await {
        Ok(ws) => ws,
        Err(HandshakeError::Timeout) => return End::HandshakeTimeout,
        Err(HandshakeError::Io(e)) => return End::of(&e),
        Err(_) => return End::Protocol,
    };
    ws.watch(&shutdown);
    // Whether the server is the one to close, once it echoed everything.
    let quits = match plan.leave {
        Leave::IsClosed { .. } => Some(plan.messages.len()),
        _ => None,
    };
    match plan.program {
        Program::Split => echo_split(ws, &plan, quits).await,
        _ => echo_direct(ws, &plan, quits, shutdown).await,
    }
}

async fn echo_direct(
    mut ws: WebSocket<Plain<DstRing>>,
    plan: &Plan,
    quits: Option<usize>,
    shutdown: Shutdown,
) -> End {
    let bye = |code| {
        let reason = "bye".to_owned();
        Some(CloseFrame { code, reason })
    };
    let mut echoed = 0;
    loop {
        let next = match ws.is_closing() {
            true => ws.next().await,
            false => match select(ws.next(), shutdown.triggered()).await {
                SelectResult::First(next) => next,
                SelectResult::Second(()) => {
                    if let Err(e) = ws.close(bye(GOING_AWAY)).await {
                        return End::of(&e);
                    }
                    continue;
                }
            },
        };
        let sent = match next {
            None => {
                return match ws.flush().await {
                    Ok(()) => End::Closed,
                    Err(e) => End::of(&e),
                };
            }
            // The ring ran dry: others will give buffers back.
            Some(Err(e)) if e.kind() == io::ErrorKind::WouldBlock => {
                Sleep::during(Duration::from_millis(1)).await;
                continue;
            }
            Some(Err(e)) => {
                // The close frame it owes, if the peer still takes it.
                let _ = ws.flush().await;
                return End::of(&e);
            }
            Some(Ok(message)) => {
                let data = matches!(message, Message::Text(_) | Message::Binary(_));
                echoed += data as usize;
                match message {
                    _ if ws.is_closing() => Ok(()),
                    Message::Binary(data) if plan.program == Program::Buffers => {
                        let (sent, back) = ws.send_binary(data).await;
                        assert!(back.is_empty(), "handed back a buffer with bytes in it");
                        sent
                    }
                    Message::Text(text) if plan.program == Program::Buffers => {
                        let (sent, back) = ws.send_text(text).await;
                        assert!(back.is_empty(), "handed back a buffer with bytes in it");
                        sent
                    }
                    message if data => ws.feed(message).await,
                    _ => Ok(()),
                }
            }
        };
        let sent = match sent {
            Ok(()) if quits == Some(echoed) && !ws.is_closing() => ws.close(bye(1000)).await,
            Ok(()) if !ws.has_ready() => ws.flush().await,
            sent => sent,
        };
        if let Err(e) = sent {
            return End::of(&e);
        }
    }
}

async fn echo_split(ws: WebSocket<Plain<DstRing>>, plan: &Plan, quits: Option<usize>) -> End {
    let (tx, rx) = ws.split(4);
    let mut echoed = 0;
    while let Some(message) = rx.recv().await {
        match message {
            Err(e) => return End::of(&e),
            Ok(message @ (Message::Text(_) | Message::Binary(_))) => {
                echoed += 1;
                match tx.send(message) {
                    Err(SendError::Full(_)) => return End::Full,
                    // It is closing already.
                    Err(SendError::Closed(_)) => {}
                    Ok(()) => assert!(tx.queued_bytes() <= plan.config.max_outbound_bytes),
                }
                if quits == Some(echoed) {
                    let _ = tx.send(Message::Close(Some(CloseFrame {
                        code: 1000,
                        reason: "bye".to_owned(),
                    })));
                    assert!(tx.is_closed(), "open to sends after our close");
                }
            }
            Ok(Message::Close(_)) => assert!(tx.is_closed(), "open to sends after theirs"),
            Ok(_) => {}
        }
    }
    End::Closed
}

/// What one run produced, for the tallies and the replay check.
#[derive(Debug, PartialEq, Eq)]
struct Report {
    faults: Vec<Option<Fault>>,
    ends: Vec<End>,
    /// Steps each client played, of how many.
    progress: Vec<(usize, usize)>,
    /// Bytes each client sent and was sent.
    bytes: Vec<(usize, usize)>,
    dozed: usize,
    stopped: bool,
    elapsed: Duration,
}

fn run(seed: u64, journal: Option<&Slot>) -> Result<Report, String> {
    let mut rng = Rng(seed);
    let profile = profile(&mut rng);
    let (fake, handle) = ring(seed, &profile, journal);
    let stop = rng.one_in(4).then(|| rng.millis(0, 100));

    let mut clients = Vec::new();
    let mut arrivals: Vec<Vec<Scripted>> = Vec::new();
    for _ in 0..rng.upto(CLIENTS) {
        let (plan, peer) = client(&mut rng, &profile, stop.is_some());
        let fd = mint(FdKind::Socket);
        let (report, seen) = (peer.report.clone(), peer.seen.clone());
        handle.attach(fd, peer);
        let at = AcceptEvent::On(fd).after_between(Duration::ZERO, rng.millis(0, 20));
        arrivals.push(vec![at]);
        clients.push(Client {
            fd,
            plan: Rc::new(plan),
            report,
            seen,
            end: Rc::default(),
        });
    }

    let script = handle.clone();
    let mut plans: BTreeMap<i32, _> = clients
        .iter()
        .map(|c| (c.fd, (c.plan.clone(), c.end.clone())))
        .collect();
    let drained = RuntimeInner::simulated(fake).block_on::<DstRing, _>(
        async move {
            let mut listener = MultiAccept::new(0).expect("bind");
            // Declared before the first poll of the accept, so it is part of
            // the scenario and not a race with it.
            script.on_multishot_accept(listener.socket().fd(), arrivals);

            let shutdown = Shutdown::new();
            let mut tasks = Vec::new();
            while !plans.is_empty() {
                let Some(Ok(socket)) = listener.next().await else {
                    continue;
                };
                let (plan, end) = plans.remove(&socket.fd()).expect("one of ours");
                let (alive, shutdown) = (shutdown.track(), shutdown.clone());
                tasks.push(spawn(async move {
                    end.set(Some(serve(socket, plan, shutdown).await));
                    drop(alive);
                }));
            }
            drop(listener);
            if let Some(after) = stop {
                Sleep::during(after).await;
                shutdown.trigger();
            }
            for task in tasks {
                task.await;
            }
            // `split`'s own task may outlive the program's.
            shutdown.drained().await;
            let drained = shutdown.live() == 0;
            // The last sockets' closes are still to be submitted.
            Sleep::during(Duration::from_millis(10)).await;
            drained
        },
        None,
        |run| run(),
    );

    let mut failures = String::new();
    if !drained {
        let _ = writeln!(failures, "drained, yet some are live");
    }
    for client in &clients {
        if let Err(why) = check(&handle, client, stop.is_some()) {
            let plan = &client.plan;
            let _ = writeln!(
                failures,
                "fd {}: {why}\n  {:?}, {:?}, {} messages, ended {:?}, {:?}",
                client.fd,
                plan.program,
                plan.leave,
                plan.messages.len(),
                client.end.get(),
                client.report.borrow(),
            );
        }
    }
    leftovers(&handle, &mut failures);
    if !failures.is_empty() {
        return Err(failures);
    }
    let total = |chunks: Vec<Vec<u8>>| chunks.iter().map(Vec::len).sum();
    Ok(Report {
        faults: clients.iter().map(|c| c.report.borrow().fault).collect(),
        ends: clients.iter().filter_map(|c| c.end.get()).collect(),
        progress: clients
            .iter()
            .map(|c| (c.report.borrow().done, c.report.borrow().total))
            .collect(),
        bytes: clients
            .iter()
            .map(|c| (total(handle.reads(c.fd)), total(handle.writes(c.fd))))
            .collect(),
        dozed: clients.iter().filter(|c| c.plan.dozes).count(),
        stopped: stop.is_some(),
        elapsed: handle.clock().expect("virtual time").elapsed(),
    })
}

/// What must hold for a client, whatever the seed drew.
fn check(handle: &FakeRingHandle, client: &Client, stopped: bool) -> Result<(), String> {
    let Client { fd, plan, .. } = client;
    let report = client.report.borrow();
    let end = client.end.get().ok_or("never served")?;
    // A wrong answer is a wrong answer, fault or not.
    if let Some(failure) = &report.failure {
        return Err(failure.clone());
    }
    deadlines(client, plan)?;

    let healthy = report.fault.is_none();
    let written = handle.writes(*fd).concat();
    let sent = transcript(&written, healthy && plan.leave != Leave::Deaf)?;
    let echoes: Vec<(u8, &[u8])> = plan.messages.iter().map(|(o, p)| (*o, &p[..])).collect();
    if !echoes.starts_with(&sent.echoes) {
        return Err("echoes that are not its messages, in order".to_owned());
    }
    // Pongs answer pings in order; a flood may lose some, the oldest first.
    let mut pings = plan.pings.iter().map(|p| &p[..]);
    if plan.leave != Leave::Deaf && !sent.pongs.iter().all(|pong| pings.any(|p| p == *pong)) {
        return Err("pongs that are not its pings, in order".to_owned());
    }
    if !healthy {
        return Ok(());
    }

    // From here on nothing excuses the server.
    if stopped {
        let close = sent.close.map(|f| f.code());
        // Told to go away, or gone by itself before that.
        return match (end, close) {
            (End::Closed | End::CloseTimeout, Some(_)) | (End::Eof, _) => Ok(()),
            other => Err(format!("shut down, yet ended {other:?}")),
        };
    }
    let want = match plan.leave {
        Leave::Closes(_) | Leave::IsClosed { answers: true } => &[End::Closed][..],
        Leave::IsClosed { answers: false } => &[End::CloseTimeout],
        Leave::HangsUp => &[End::Eof],
        Leave::Violates(_) => &[End::Protocol],
        Leave::Quiet => &[End::IdleTimeout],
        Leave::NeverUpgrades => &[End::HandshakeTimeout],
        Leave::Deaf => &[End::WriteTimeout, End::HandshakeTimeout, End::Full],
    };
    if !want.contains(&end) {
        return Err(format!("ended {end:?} instead of {want:?}"));
    }
    if matches!(plan.leave, Leave::Deaf | Leave::NeverUpgrades) {
        return Ok(());
    }
    if report.done != report.total {
        return Err(format!("played {} of {} steps", report.done, report.total));
    }
    if sent.echoes.len() != echoes.len() || sent.pongs.len() != plan.pings.len() {
        return Err(format!(
            "{} of {} echoes, {} of {} pongs",
            sent.echoes.len(),
            echoes.len(),
            sent.pongs.len(),
            plan.pings.len(),
        ));
    }
    Ok(())
}

/// No write stuck past `write_timeout`, no connection past its deadlines.
fn deadlines(client: &Client, plan: &Plan) -> Result<(), String> {
    let seen = client.seen.borrow();
    let closed = seen.closed.ok_or("never closed")?;
    let config = &plan.config;
    if let Some(since) = seen.stuck {
        let stuck = closed - since;
        // The upgrade's answer is under the handshake's deadline instead.
        let limit = config.write_timeout.max(config.handshake_timeout);
        if stuck > limit + SLACK {
            return Err(format!("a write stuck for {stuck:?}, over {limit:?}"));
        }
    }
    let quiet = closed - seen.moved.min(closed);
    let reading = config.idle_timeout.expect("always drawn");
    let reading = reading
        .max(config.close_timeout)
        .max(config.handshake_timeout);
    let limit = reading + config.write_timeout;
    if quiet > limit + SLACK {
        return Err(format!(
            "held {quiet:?} after its last byte, over {limit:?}"
        ));
    }
    Ok(())
}

/// Everything the server sent one client, read back.
struct Transcript<'a> {
    echoes: Vec<(u8, &'a [u8])>,
    pongs: Vec<&'a [u8]>,
    close: Option<Frame<'a>>,
}

/// Read what the server sent. `whole` if nothing excuses a frame cut short.
fn transcript(written: &[u8], whole: bool) -> Result<Transcript<'_>, String> {
    let mut sent = Transcript {
        echoes: Vec::new(),
        pongs: Vec::new(),
        close: None,
    };
    let Some(mut rest) = written.strip_prefix(ws::RESPONSE) else {
        return match ws::RESPONSE.starts_with(written) && (!whole || written.is_empty()) {
            true => Ok(sent),
            false => Err("not the upgrade's answer".to_owned()),
        };
    };
    while let Some((frame, len)) = frame_at(rest) {
        rest = &rest[len..];
        if let Some(fault) = frame.fault() {
            return Err(format!("sent a frame {fault}"));
        }
        if sent.close.is_some() {
            return Err(format!("opcode {} sent after the close", frame.opcode()));
        }
        match frame.opcode() {
            ws::CLOSE => sent.close = Some(frame),
            ws::PONG => sent.pongs.push(frame.payload),
            ws::PING => {}
            opcode => sent.echoes.push((opcode, frame.payload)),
        }
    }
    if !rest.is_empty() && (whole || sent.close.is_some()) {
        return Err(format!("{} bytes of a frame cut short", rest.len()));
    }
    Ok(sent)
}

#[test]
fn every_client_is_echoed_right_or_let_go_in_time() {
    let (mut runs, mut clients, mut dozed, mut stopped) = (0, 0, 0, 0);
    let mut faults: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut ends: BTreeMap<End, usize> = BTreeMap::new();
    let mut longest = Duration::ZERO;
    explore("server", SEEDS, run, |_, report: Report| {
        runs += 1;
        clients += report.faults.len();
        dozed += report.dozed;
        stopped += report.stopped as usize;
        for fault in &report.faults {
            *faults.entry(kind(*fault)).or_default() += 1;
        }
        for end in report.ends {
            *ends.entry(end).or_default() += 1;
        }
        longest = longest.max(report.elapsed);
    });
    eprintln!(
        "{runs} seed(s), {stopped} shut down; {clients} clients, {dozed} dozing: {faults:?}\n\
         {ends:?}\nlongest run {longest:?} simulated"
    );
    assert_explored(
        &faults,
        &["healthy", "cut in send", "send error", "vanished"],
    );
    if runs == SEEDS {
        assert_eq!(ends.len(), 9, "some ends were never met: {ends:?}");
    }
}

#[test]
fn a_seed_replays_the_same_run() {
    for seed in seeds(SEEDS).take(8) {
        assert_eq!(judge(seed, run), judge(seed, run), "seed {seed}");
    }
}
