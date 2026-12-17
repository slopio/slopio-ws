//! A room of clients under a world drawn from a seed.
//!
//! Each seed draws a few clients that join one `BroadcastSet` as they come,
//! talk while they listen, and stop reading for a while or for good; and what
//! they are sent: broadcasts of any size, alone or in bursts, and messages to
//! one of them in between. Some leave the room early. Each has a budget of its
//! own, often a small one. Over it all, the same hostile world as in
//! `server.rs`.
//!
//! The program knows before each broadcast who should get it and who is too
//! slow for it, from `queued_bytes` alone, and holds the set to that. Then,
//! whatever the seed:
//!
//! - a client is sent what it was promised, whole, in order and without a gap,
//!   its own messages in their place, and nothing after a close frame;
//! - one that kept up gets all of it, and a close with 1000;
//! - one that did not is closed with 1013, its handler told at once, and its
//!   connection over within its deadlines;
//! - nothing is left open, owed or in flight.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use slopio::deterministic_testing::{
    AcceptEvent, Check, Dialogue, DialogueReport, FakeRingHandle, Fault, FdKind, Scripted, mint,
};
use slopio::io_driver::operations::sockets::SocketWrapper;
use slopio::io_driver::operations::sockets::multi_accept::MultiAccept;
use slopio::runtime::time::Sleep;
use slopio::runtime::{RuntimeInner, spawn};
use slopio::streams::StreamExt;
use slopio_ws::{
    BroadcastSet, CloseFrame, Config, HandshakeError, Membership, Message, Plain, SendError,
    Shutdown, Upgrade, WsSender,
};
use slopio_ws_dst::peer::{Peer, Seen, mask, message, response};
use slopio_ws_dst::ws::{self, frame_at, raw};
use slopio_ws_dst::{
    Profile, Rng, Slot, assert_explored, explore, judge, kind, leftovers, profile, ring, seeds,
    spread,
};

slopio::define_buf_ring!(
    RoomRing,
    bgid = 0,
    buffer_size = 512,
    ring_size = 16,
    pool_size = 64
);

const SEEDS: u64 = 2000;

/// Inclusive ranges.
const CLIENTS: (usize, usize) = (1, 6);
const BROADCASTS: (usize, usize) = (0, 30);

/// The runtime's timers tick every 10 ms; what a deadline may be late by.
const SLACK: Duration = Duration::from_millis(40);

const TOO_SLOW: u16 = 1013;

/// What piles up before it is written, 64 KiB, and the frame that goes past
/// it: a slow client's `write_timeout` is for that much.
const MAX_WRITE: usize = 2 * (65_536 + 16);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum End {
    Closed,
    TooSlow,
    CloseTimeout,
    WriteTimeout,
    HandshakeTimeout,
    Broken,
}

impl End {
    fn of(e: &io::Error) -> Self {
        match (e.kind(), e.to_string().as_str()) {
            (io::ErrorKind::QuotaExceeded, _) => Self::TooSlow,
            (io::ErrorKind::TimedOut, "no close frame from the peer") => Self::CloseTimeout,
            (io::ErrorKind::TimedOut, "the peer does not read") => Self::WriteTimeout,
            _ => Self::Broken,
        }
    }
}

/// A client's place in the program.
struct Member {
    config: Config,
    /// How long its handler takes over each message.
    busy: Option<Duration>,
    deaf_for_good: bool,
    tx: RefCell<Option<(WsSender, Option<Membership>)>>,
    /// What it was promised, as opcode and payload.
    promised: RefCell<Vec<(u8, Vec<u8>)>>,
    /// When a broadcast found it too slow.
    cut: Cell<Option<Duration>>,
    end: Cell<Option<End>>,
}

struct Client {
    fd: i32,
    member: Rc<Member>,
    report: Rc<RefCell<DialogueReport>>,
    seen: Rc<RefCell<Seen>>,
}

/// Anything up to a close frame, which must be one of these.
fn until_closed(got: &[u8]) -> Check {
    let mut at = 0;
    while let Some((frame, len)) = frame_at(&got[at..]) {
        at += len;
        match (frame.opcode(), frame.code()) {
            (ws::CLOSE, Some(1000 | TOO_SLOW)) => return Check::Pass(at),
            (ws::CLOSE, code) => return Check::Fail(format!("closed with {code:?}")),
            _ => {}
        }
    }
    Check::More
}

fn client(rng: &mut Rng, profile: &Profile) -> (Member, Peer) {
    let mut dialogue = Dialogue::new()
        .send(ws::REQUEST)
        .expect("the upgrade's answer", response);
    let said = rng.upto((0, 6));
    for _ in 0..said {
        let text = raw(0x80 | ws::TEXT, mask(rng), b"while you talk");
        dialogue = dialogue.wait(rng.millis(0, 30)).send(text);
    }
    dialogue = dialogue
        .expect("to be closed", until_closed)
        .send(raw(0x80 | ws::CLOSE, mask(rng), &1000u16.to_be_bytes()))
        .close();
    let deaf = match rng.between(0, 5) {
        0 => Some((rng.upto((0, 60_000)), None)),
        1 | 2 => Some((rng.upto((0, 60_000)), Some(rng.millis(10, 50)))),
        _ => None,
    };
    dialogue = dialogue
        .faults(spread(profile.faults, said + 2, said + 4, 20))
        .short_writes(profile.short_writes);
    if let Some(max) = profile.write_latency {
        dialogue = dialogue.write_latency(Duration::ZERO, max);
    }
    let (dialogue, report) = dialogue.build();
    let member = Member {
        config: Config {
            handshake_timeout: rng.millis(100, 200),
            // They may listen without a word.
            idle_timeout: None,
            ping_interval: rng.one_in(2).then(|| rng.millis(20, 100)),
            close_timeout: rng.millis(150, 250),
            write_timeout: rng.millis(150, 300),
            max_outbound_bytes: match rng.one_in(3) {
                true => 4 << 20,
                false => rng.upto((1, 70_000)),
            },
            ..Config::default()
        },
        busy: rng.one_in(4).then(|| rng.millis(1, 5)),
        deaf_for_good: matches!(deaf, Some((_, None))),
        tx: RefCell::default(),
        promised: RefCell::default(),
        cut: Cell::default(),
        end: Cell::default(),
    };
    (member, Peer::new(dialogue, report, deaf))
}

fn own(opcode: u8, payload: Vec<u8>) -> Message {
    match opcode {
        ws::TEXT => Message::Text(String::from_utf8(payload).expect("drawn as text")),
        _ => Message::Binary(payload),
    }
}

/// The handler: into the room, then listening until the end.
async fn serve(
    socket: SocketWrapper,
    member: &Member,
    room: &BroadcastSet,
    over: &Cell<bool>,
    shutdown: &Shutdown,
    now: impl Fn() -> Duration,
) -> End {
    let transport = Plain::<RoomRing>::new(socket);
    let upgraded = async {
        Upgrade::read(transport, member.config)
            .await?
            .accept()
            .await
    };
    let mut ws = match upgraded.await {
        Ok(ws) => ws,
        Err(HandshakeError::Timeout) => return End::HandshakeTimeout,
        Err(_) => return End::Broken,
    };
    ws.watch(shutdown);
    let (tx, rx) = ws.split(2);
    // Before anything the room is sent.
    if tx.send(Message::text("hi")).is_ok() {
        member
            .promised
            .borrow_mut()
            .push((ws::TEXT, b"hi".to_vec()));
    }
    let place = room.join(&tx);
    *member.tx.borrow_mut() = Some((tx, Some(place)));
    if over.get() {
        goodbye(member);
    }
    let end = loop {
        match rx.recv().await {
            None => break End::Closed,
            Some(Err(e)) => break End::of(&e),
            Some(Ok(_)) => {
                if let Some(busy) = member.busy {
                    Sleep::during(busy).await;
                }
            }
        }
    };
    if end == End::TooSlow {
        let cut = member
            .cut
            .get()
            .expect("too slow, yet no broadcast found it so");
        let late = now() - cut;
        assert!(
            member.busy.is_some() || late.is_zero(),
            "told {late:?} late"
        );
    }
    member.tx.take();
    end
}

/// Out of the room, and closed by the server.
fn goodbye(member: &Member) {
    if let Some((tx, place)) = &mut *member.tx.borrow_mut() {
        place.take();
        let open = !tx.is_closed();
        let sent = tx.send(Message::Close(Some(CloseFrame {
            code: 1000,
            reason: "over".to_owned(),
        })));
        assert_eq!(sent.is_ok(), open, "a close refused");
    }
}

/// One broadcast, held to who should get it.
fn broadcast(room: &BroadcastSet, members: &[Rc<Member>], what: (u8, Vec<u8>), now: Duration) {
    let (opcode, payload) = what;
    let (mut reached, mut place) = (Vec::new(), 0);
    let mut too_slow = Vec::new();
    for member in members {
        let Some((tx, Some(_))) = &*member.tx.borrow() else {
            continue;
        };
        place += 1;
        if tx.is_closed() {
            continue;
        }
        let queued = tx.queued_bytes();
        match queued > 0 && queued + payload.len() > member.config.max_outbound_bytes {
            true => too_slow.push(member),
            false => reached.push((member, queued)),
        }
    }
    // One closed leaves with the next broadcast, if not by itself before.
    assert!(room.len() <= place, "more in the room than joined");
    let sent = match opcode {
        ws::TEXT => room.send_text(std::str::from_utf8(&payload).expect("drawn as text")),
        _ => room.send_binary(&payload),
    };
    assert_eq!(sent, reached.len(), "reached others than it should");
    assert_eq!(room.len(), sent, "one who gets nothing is still in");
    let closed = |member: &Member| {
        let tx = member.tx.borrow();
        tx.as_ref().expect("in the room").0.is_closed()
    };
    for member in too_slow {
        assert!(closed(member), "too slow, yet open");
        member.cut.set(Some(now));
    }
    for (member, queued) in reached {
        assert!(!closed(member), "it had room, yet was closed");
        let now_queued = member.tx.borrow().as_ref().map(|(tx, _)| tx.queued_bytes());
        assert_eq!(now_queued, Some(queued + payload.len()), "miscounted");
        let mut promised = member.promised.borrow_mut();
        promised.push((opcode, payload.clone()));
    }
}

/// What one run produced, for the tallies and the replay check.
#[derive(Debug, PartialEq, Eq)]
struct Report {
    faults: Vec<Option<Fault>>,
    ends: Vec<End>,
    /// Data messages each client was promised, and bytes it was sent.
    sent: Vec<(usize, usize)>,
    /// Closed with 1013, as it was told.
    told: usize,
    elapsed: Duration,
}

fn run(seed: u64, journal: Option<&Slot>) -> Result<Report, String> {
    let mut rng = Rng(seed);
    let profile = profile(&mut rng);
    let (fake, handle) = ring(seed, &profile, journal);

    let mut clients = Vec::new();
    let mut arrivals: Vec<Vec<Scripted>> = Vec::new();
    for _ in 0..rng.upto(CLIENTS) {
        let (member, peer) = client(&mut rng, &profile);
        let fd = mint(FdKind::Socket);
        clients.push(Client {
            fd,
            member: Rc::new(member),
            report: peer.report.clone(),
            seen: peer.seen.clone(),
        });
        handle.attach(fd, peer);
        let at = AcceptEvent::On(fd).after_between(Duration::ZERO, rng.millis(0, 50));
        arrivals.push(vec![at]);
    }

    let script = handle.clone();
    let mut expected: BTreeMap<i32, _> = clients.iter().map(|c| (c.fd, c.member.clone())).collect();
    let members: Vec<_> = clients.iter().map(|c| c.member.clone()).collect();
    let clock = handle.clone();
    let now = move || clock.clock().expect("virtual time").elapsed();
    RuntimeInner::simulated(fake).block_on::<RoomRing, _>(
        async move {
            let mut listener = MultiAccept::new(0).expect("bind");
            script.on_multishot_accept(listener.socket().fd(), arrivals);
            let (room, over) = (BroadcastSet::new(), Rc::new(Cell::new(false)));
            let shutdown = Shutdown::new();

            let feed = {
                let (room, over, now) = (room.clone(), over.clone(), now.clone());
                spawn(async move {
                    for _ in 0..rng.upto(BROADCASTS) {
                        if rng.one_in(2) {
                            Sleep::during(rng.millis(0, 15)).await;
                        }
                        broadcast(&room, &members, message(&mut rng), now());
                        let one = &members[rng.upto((0, members.len() - 1))];
                        match rng.between(0, 9) {
                            0..3 => {
                                let (opcode, payload) = message(&mut rng);
                                if let Some((tx, _)) = &*one.tx.borrow() {
                                    match tx.send(own(opcode, payload.clone())) {
                                        Ok(()) => {
                                            one.promised.borrow_mut().push((opcode, payload));
                                        }
                                        Err(SendError::Full(_) | SendError::Closed(_)) => {}
                                    }
                                }
                            }
                            3 => {
                                if let Some((_, place)) = &mut *one.tx.borrow_mut() {
                                    place.take();
                                }
                            }
                            _ => {}
                        }
                    }
                    over.set(true);
                    members.iter().for_each(|member| goodbye(member));
                })
            };

            let mut tasks = Vec::new();
            while !expected.is_empty() {
                let Some(Ok(socket)) = listener.next().await else {
                    continue;
                };
                let member = expected.remove(&socket.fd()).expect("one of ours");
                let (room, over) = (room.clone(), over.clone());
                let (shutdown, now) = (shutdown.clone(), now.clone());
                tasks.push(spawn(async move {
                    let end = serve(socket, &member, &room, &over, &shutdown, now).await;
                    member.end.set(Some(end));
                }));
            }
            drop(listener);
            feed.await;
            for task in tasks {
                task.await;
            }
            assert!(room.is_empty(), "members who left are still in");
            // The connections' own tasks outlive their handlers.
            shutdown.drained().await;
            // The last sockets' closes are still to be submitted.
            Sleep::during(Duration::from_millis(10)).await;
        },
        None,
        |run| run(),
    );

    let mut failures = String::new();
    for client in &clients {
        if let Err(why) = check(&handle, client) {
            let _ = writeln!(
                failures,
                "fd {}: {why}\n  {:?}, {} promised, ended {:?}, {:?}",
                client.fd,
                client.member.config,
                client.member.promised.borrow().len(),
                client.member.end.get(),
                client.report.borrow(),
            );
        }
    }
    leftovers(&handle, &mut failures);
    if !failures.is_empty() {
        return Err(failures);
    }
    let code =
        |c: &&Client| received(&handle.writes(c.fd).concat()).is_ok_and(|r| r.1 == Some(TOO_SLOW));
    Ok(Report {
        faults: clients.iter().map(|c| c.report.borrow().fault).collect(),
        ends: clients.iter().filter_map(|c| c.member.end.get()).collect(),
        sent: clients
            .iter()
            .map(|c| {
                let sent = handle.writes(c.fd).iter().map(Vec::len).sum();
                (c.member.promised.borrow().len(), sent)
            })
            .collect(),
        told: clients.iter().filter(code).count(),
        elapsed: handle.clock().expect("virtual time").elapsed(),
    })
}

/// Data messages, as opcode and payload.
type Data = Vec<(u8, Vec<u8>)>;

/// What a client was sent: the data, the close code, and the bytes of a frame
/// cut short.
fn received(written: &[u8]) -> Result<(Data, Option<u16>, usize), String> {
    let Some(mut rest) = written.strip_prefix(ws::RESPONSE) else {
        return match ws::RESPONSE.starts_with(written) {
            true => Ok((Vec::new(), None, written.len())),
            false => Err("not the upgrade's answer".to_owned()),
        };
    };
    let (mut data, mut close) = (Vec::new(), None);
    while let Some((frame, len)) = frame_at(rest) {
        rest = &rest[len..];
        if let Some(fault) = frame.fault() {
            return Err(format!("sent a frame {fault}"));
        }
        if close.is_some() {
            return Err(format!("opcode {} sent after the close", frame.opcode()));
        }
        match frame.opcode() {
            ws::CLOSE => close = frame.code(),
            ws::PING | ws::PONG => {}
            opcode => data.push((opcode, frame.payload.to_vec())),
        }
    }
    Ok((data, close, rest.len()))
}

/// What must hold for a client, whatever the seed drew.
fn check(handle: &FakeRingHandle, client: &Client) -> Result<(), String> {
    let Client { fd, member, .. } = client;
    let report = client.report.borrow();
    let end = member.end.get().ok_or("never served")?;
    if let Some(failure) = &report.failure {
        return Err(failure.clone());
    }
    let closed = client.seen.borrow().closed.ok_or("never closed")?;
    if let Some(cut) = member.cut.get() {
        // The write under way, the close frame's own, then the answer to it.
        let held = closed.saturating_sub(cut);
        let limit = 2 * member.config.write_timeout + member.config.close_timeout;
        if held > limit + SLACK {
            return Err(format!("held {held:?} after it was cut, over {limit:?}"));
        }
        // It may have failed by itself first.
        if end != End::TooSlow && report.fault.is_none() && member.busy.is_none() {
            return Err(format!("cut, yet ended {end:?}"));
        }
    }
    let writes = handle.writes(*fd);
    if let Some(write) = writes.iter().find(|write| write.len() > MAX_WRITE) {
        return Err(format!("{} bytes in one write", write.len()));
    }
    let (data, close, partial) = received(&writes.concat())?;
    let promised = member.promised.borrow();
    if !promised.starts_with(&data) {
        return Err("not what it was promised, in order".to_owned());
    }
    if report.fault.is_some() || member.deaf_for_good {
        return Ok(());
    }

    // From here on nothing excuses the server.
    let want = match member.cut.get() {
        Some(_) => (End::TooSlow, Some(TOO_SLOW)),
        None => (End::Closed, Some(1000)),
    };
    if (end, close) != want {
        return Err(format!("ended {:?} instead of {want:?}", (end, close)));
    }
    if partial != 0 || report.done != report.total {
        return Err(format!(
            "{partial} bytes of a frame cut short, {} of {} steps played",
            report.done, report.total
        ));
    }
    if end == End::Closed && data.len() != promised.len() {
        return Err(format!("{} of {} messages", data.len(), promised.len()));
    }
    Ok(())
}

#[test]
fn a_room_is_sent_everything_or_told_it_was_too_slow() {
    let (mut runs, mut told, mut promised) = (0, 0, 0);
    let mut faults: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut ends: BTreeMap<End, usize> = BTreeMap::new();
    explore("broadcast", SEEDS, run, |_, report: Report| {
        runs += 1;
        told += report.told;
        promised += report.sent.iter().map(|(n, _)| n).sum::<usize>();
        for fault in &report.faults {
            *faults.entry(kind(*fault)).or_default() += 1;
        }
        for end in report.ends {
            *ends.entry(end).or_default() += 1;
        }
    });
    eprintln!(
        "{runs} seed(s), {promised} messages promised, {told} told 1013: {faults:?}\n{ends:?}"
    );
    assert_explored(
        &faults,
        &["healthy", "cut in send", "send error", "vanished"],
    );
    if runs == SEEDS {
        assert_eq!(ends.len(), 6, "some ends were never met: {ends:?}");
    }
}

#[test]
fn a_seed_replays_the_same_run() {
    for seed in seeds(SEEDS).take(8) {
        assert_eq!(judge(seed, run), judge(seed, run), "seed {seed}");
    }
}
