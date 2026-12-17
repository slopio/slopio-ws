use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use slopio::runtime::select::{SelectResult5, select5};
use slopio::runtime::time::Sleep;
use slopio::spawn;

use crate::broadcast::SharedFrame;
use crate::control::ControlBuf;
use crate::message::{CloseFrame, Message};
use crate::shutdown::Shutdown;
use crate::socket::WebSocket;
use crate::transport::Transport;

/// What the message queue may take whatever the budget, beside the payloads:
/// a small budget still holds a few dozen small messages.
const MIN_SLOTS: usize = 4096;

/// Room an empty message queue keeps for the next messages.
const SPARE_SLOTS: usize = 64;

/// Queues outgoing messages for the connection task. Sending never waits;
/// a [`Message::Close`] starts the closing handshake. Dropping the sender
/// closes the connection with 1000 once what was queued is out.
pub struct WsSender {
    shared: Rc<Shared>,
}

/// What the two handles and the connection task share: the only allocation
/// `split` makes besides the task itself.
pub(crate) struct Shared {
    /// Nothing more can be sent: a close frame went either way, the sender is
    /// gone, or the connection failed. Set as soon as that is known, though
    /// the connection may take a while longer to end.
    done: Cell<bool>,
    /// The connection task is over.
    ended: Cell<bool>,
    sender_gone: Cell<bool>,
    receiver_gone: Cell<bool>,
    /// A broadcast found no room: the receiver has its last word, and the
    /// connection task only has to say goodbye.
    too_slow: Cell<bool>,

    outbound: RefCell<VecDeque<Outgoing>>,
    /// Payload bytes sent by the program and not yet written to the socket,
    /// whether still in `outbound` or in the write under way.
    queued: Cell<usize>,
    budget: usize,

    inbound: RefCell<VecDeque<io::Result<Message>>>,
    inbound_capacity: usize,

    /// The connection task, waiting for something to send or for room in
    /// `inbound`.
    task: Cell<Option<Waker>>,
    receivers: RefCell<Waiting>,
}

/// What waits to be written.
enum Outgoing {
    Own(Message),
    Broadcast(SharedFrame),
}

impl Outgoing {
    fn payload_len(&self) -> usize {
        match self {
            Self::Own(message) => message.payload_len(),
            Self::Broadcast(frame) => frame.payload().len(),
        }
    }
}

/// What the connection task is told about `outbound`.
enum Outbound {
    Ready,
    /// The sender is gone, and all it sent was taken.
    Over,
    TooSlow,
}

impl Shared {
    fn wake_task(&self) {
        if let Some(waker) = self.task.take() {
            waker.wake();
        }
    }

    fn park_task(&self, cx: &Context<'_>) {
        let parked = self.task.take().filter(|w| w.will_wake(cx.waker()));
        self.task
            .set(Some(parked.unwrap_or_else(|| cx.waker().clone())));
    }

    /// Whether the budget has room for `len` more payload bytes.
    fn has_room(&self, len: usize) -> bool {
        self.queued.get() + len <= self.budget
    }

    /// Whether the queue may grow by one. Empty messages take memory too:
    /// their number is bounded with the budget.
    fn has_slot(&self) -> bool {
        let slots = (self.outbound.borrow().len() + 1) * size_of::<Outgoing>();
        slots <= self.budget.max(MIN_SLOTS)
    }

    fn push(&self, outgoing: Outgoing) {
        self.queued.set(self.queued.get() + outgoing.payload_len());
        self.outbound.borrow_mut().push_back(outgoing);
        self.wake_task();
    }

    /// Queue a broadcast; `false` if it goes nowhere, the connection being
    /// over, or too slow and closed for it.
    pub(crate) fn broadcast(&self, frame: &SharedFrame) -> bool {
        if self.done.get() {
            return false;
        }
        // With nothing waiting, any size goes: it is not the peer's doing.
        let fits = self.queued.get() == 0 || self.has_room(frame.payload().len());
        if !fits || !self.has_slot() {
            self.cut();
            return false;
        }
        self.push(Outgoing::Broadcast(frame.clone()));
        true
    }

    /// Give up on a peer that is too slow, and tell the receiver now: the
    /// goodbye may take until `write_timeout`.
    fn cut(&self) {
        self.done.set(true);
        self.too_slow.set(true);
        self.discard();
        if !self.receiver_gone.get() {
            // Past `inbound_capacity`, by one.
            self.inbound.borrow_mut().push_back(Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "too slow for the broadcasts",
            )));
            self.wake_receivers();
        }
        self.wake_task();
    }

    fn wake_receivers(&self) {
        let waiting = std::mem::take(&mut *self.receivers.borrow_mut());
        waiting
            .first
            .into_iter()
            .chain(waiting.rest)
            .for_each(Waker::wake);
    }

    /// Ready once there is something to send, or once there never will be.
    fn poll_outbound(&self, cx: &Context<'_>) -> Poll<Outbound> {
        if self.too_slow.get() {
            return Poll::Ready(Outbound::TooSlow);
        }
        if !self.outbound.borrow().is_empty() {
            return Poll::Ready(Outbound::Ready);
        }
        if self.sender_gone.get() {
            return Poll::Ready(Outbound::Over);
        }
        self.park_task(cx);
        Poll::Pending
    }

    /// Hand `item` to the receiver, once it has room. `false` if it is gone.
    /// Nothing follows the error of a connection that was too slow.
    async fn deliver(&self, item: io::Result<Message>) -> bool {
        let mut item = Some(item);
        poll_fn(|cx| {
            // Checked first: a receiver that left on that error must not cut
            // the goodbye short.
            if self.too_slow.get() {
                return Poll::Ready(true);
            }
            if self.receiver_gone.get() {
                return Poll::Ready(false);
            }
            let mut inbound = self.inbound.borrow_mut();
            if inbound.len() >= self.inbound_capacity {
                self.park_task(cx);
                return Poll::Pending;
            }
            inbound.extend(item.take());
            drop(inbound);
            self.wake_receivers();
            Poll::Ready(true)
        })
        .await
    }

    fn poll_inbound(&self, cx: &Context<'_>) -> Poll<Option<io::Result<Message>>> {
        let item = self.inbound.borrow_mut().pop_front();
        if let Some(item) = item {
            // The task may be waiting for that room.
            self.wake_task();
            return Poll::Ready(Some(item));
        }
        if self.ended.get() {
            return Poll::Ready(None);
        }
        self.receivers.borrow_mut().register(cx.waker());
        Poll::Pending
    }

    /// These payload bytes are with the kernel: they no longer count.
    fn release(&self, written: usize) {
        self.queued.set(self.queued.get() - written);
    }

    /// A burst is over: do not hold its room for every idle connection.
    fn shrink(&self) {
        let mut outbound = self.outbound.borrow_mut();
        if outbound.is_empty() && outbound.capacity() > SPARE_SLOTS {
            *outbound = VecDeque::new();
        }
    }

    /// Drop what is queued: it can no longer be sent.
    fn discard(&self) {
        let dropped = std::mem::take(&mut *self.outbound.borrow_mut());
        self.release(dropped.iter().map(Outgoing::payload_len).sum());
    }
}

/// Tasks waiting in [`WsReceiver::recv`]: nearly always one, kept inline.
/// Each wake-up wakes them all, so one that was cancelled loses nothing.
#[derive(Default)]
struct Waiting {
    first: Option<Waker>,
    rest: Vec<Waker>,
}

impl Waiting {
    fn register(&mut self, waker: &Waker) {
        if self.first.is_none() {
            self.first = Some(waker.clone());
        } else if !self
            .first
            .iter()
            .chain(&self.rest)
            .any(|w| w.will_wake(waker))
        {
            self.rest.push(waker.clone());
        }
    }
}

/// Held by the connection task: however it ends, the handles are told.
struct Ended(Rc<Shared>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.done.set(true);
        self.0.ended.set(true);
        self.0.outbound.take();
        self.0.queued.set(0);
        // Nothing to wake any more, and a waker keeps the task's memory.
        self.0.task.take();
        self.0.wake_receivers();
    }
}

/// Why [`WsSender::send`] handed the message back.
#[derive(Debug)]
pub enum SendError {
    /// The connection is closing, or over.
    Closed(Message),
    /// `Config::max_outbound_bytes` are already waiting to be written: the
    /// peer is not reading. Retry later, or drop the connection.
    Full(Message),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed(_) => "websocket closed",
            Self::Full(_) => "websocket outbound queue full",
        })
    }
}

impl std::error::Error for SendError {}

impl WsSender {
    /// Queue a message, within the outbound budget. After a
    /// [`Message::Close`], or once the peer closed, every send is refused. The
    /// close itself is taken however full the queue is.
    pub fn send(&self, message: Message) -> Result<(), SendError> {
        let shared = &self.shared;
        if shared.done.get() {
            return Err(SendError::Closed(message));
        }
        if let Message::Close(_) = message {
            // Small, and the last: a full queue is no reason to refuse it.
            shared.done.set(true);
        } else if !shared.has_room(message.payload_len()) || !shared.has_slot() {
            return Err(SendError::Full(message));
        }
        shared.push(Outgoing::Own(message));
        Ok(())
    }

    /// Whether [`send`](Self::send) would refuse any message: worth a look
    /// before building one. A peer that vanished is only found out by
    /// `Config::idle_timeout`.
    pub fn is_closed(&self) -> bool {
        self.shared.done.get()
    }

    /// Payload bytes not yet written to the socket.
    pub fn queued_bytes(&self) -> usize {
        self.shared.queued.get()
    }

    pub(crate) fn shared(&self) -> &Rc<Shared> {
        &self.shared
    }
}

impl Drop for WsSender {
    fn drop(&mut self) {
        // A set it is in still has a way to the queue: no more broadcasts.
        self.shared.done.set(true);
        self.shared.sender_gone.set(true);
        self.shared.wake_task();
    }
}

/// Incoming messages, delivered by the connection task. Pings are already
/// answered by the time they show up here. Yields `None` after the close
/// handshake, or after the error that ended the connection. A `QuotaExceeded`
/// error is a [`BroadcastSet`](crate::BroadcastSet) giving up on a peer that is
/// too slow: there is nothing more to receive, and the connection closes by
/// itself.
pub struct WsReceiver {
    shared: Rc<Shared>,
}

impl WsReceiver {
    pub async fn recv(&self) -> Option<io::Result<Message>> {
        poll_fn(|cx| self.shared.poll_inbound(cx)).await
    }
}

impl Drop for WsReceiver {
    fn drop(&mut self) {
        self.shared.receiver_gone.set(true);
        self.shared.inbound.take();
        self.shared.wake_task();
    }
}

impl<T: Transport + 'static> WebSocket<T> {
    /// Hand the connection to a task of its own and talk to it from anywhere
    /// on this thread: the task answers pings, pings a quiet peer every
    /// `Config::ping_interval`, completes the closing handshake, and
    /// interleaves reads and writes.
    ///
    /// At most `inbound_capacity` messages wait for the receiver; past that
    /// the task stops reading, and the multishot recv's own backpressure
    /// throttles the peer through TCP. Outgoing, at most
    /// `Config::max_outbound_bytes` wait for a peer that does not read.
    pub fn split(self, inbound_capacity: usize) -> (WsSender, WsReceiver) {
        let shared = Rc::new(Shared {
            done: Cell::new(false),
            ended: Cell::new(false),
            sender_gone: Cell::new(false),
            receiver_gone: Cell::new(false),
            too_slow: Cell::new(false),
            outbound: RefCell::default(),
            queued: Cell::new(0),
            budget: self.config().max_outbound_bytes,
            inbound: RefCell::default(),
            inbound_capacity: inbound_capacity.max(1),
            task: Cell::default(),
            receivers: RefCell::default(),
        });
        let ended = Ended(shared.clone());
        let mut ws = self;
        // Run through references: moved into a function of its own, the
        // socket would take its size twice in the task.
        spawn(async move {
            let shared = &*ended.0;
            if let Err(e) = pump(&mut ws, shared).await {
                shared.done.set(true);
                // Best effort: the peer may be gone, and so may the receiver.
                let _ = ws.flush().await;
                shared.deliver(Err(e)).await;
            }
        });
        let sender = WsSender {
            shared: shared.clone(),
        };
        (sender, WsReceiver { shared })
    }
}

// The write half is borrowed across awaits on purpose: by the write in
// flight, its only holder, and on the way out once `finish` has ended it.
#[allow(clippy::await_holding_refcell_ref)]
async fn pump<T: Transport>(ws: &mut WebSocket<T>, shared: &Shared) -> io::Result<()> {
    let ping_interval = ws.config().ping_interval;
    let mut keepalive = ping_interval.map(Sleep::during);
    // Built once and kept: a select loop re-polls it without re-registering.
    let mut stop = ws.watched().map(Shutdown::triggered);
    let (read, write, state) = ws.parts();

    // One write at a time, kept in flight across turns of the loop, so the
    // socket is read while the peer takes its time with what we send.
    // It carries what the program sent by now, then a keepalive ping or a
    // close, with the pongs and close reply reading owes.
    let run = |ping: bool, close: Option<Option<CloseFrame>>| async move {
        let mut writer = write.borrow_mut();
        // No more than that, or a program that never stops sending would keep
        // the pings and the close after it waiting.
        let batch = shared.outbound.borrow().len();
        let mut fed = 0;
        for _ in 0..batch {
            let Some(outgoing) = shared.outbound.borrow_mut().pop_front() else {
                break;
            };
            fed += outgoing.payload_len();
            match outgoing {
                Outgoing::Own(message) => writer.feed(state, message).await?,
                Outgoing::Broadcast(frame) => writer.feed_shared(state, frame).await?,
            }
            // Nothing may follow our close frame.
            if state.close_sent() {
                shared.discard();
                break;
            }
            // Feeding wrote what had piled up.
            if writer.is_empty() {
                shared.release(std::mem::take(&mut fed));
            }
        }
        if ping && !state.close_sent() {
            writer.feed(state, Message::Ping(ControlBuf::new())).await?;
        }
        match close {
            Some(frame) if !state.close_sent() => writer.close(state, frame).await?,
            _ => writer.flush(state).await?,
        }
        shared.release(fed);
        shared.shrink();
        Ok(())
    };
    let mut writing = pin!(None);
    let mut close_next: Option<Option<CloseFrame>> = None;
    let mut ping_next = false;
    let mut outbound_open = true;

    loop {
        let busy = writing.is_some();
        // `next` is cancel-safe, so losing the race to the others costs nothing.
        let event = select5(
            poll_fn(|cx| read.poll_next(state, cx)),
            // Taken only when the writer is free.
            poll_fn(|cx| match outbound_open && !busy {
                true => shared.poll_outbound(cx),
                false => Poll::Pending,
            }),
            async {
                match writing.as_mut().as_pin_mut() {
                    Some(job) => job.await,
                    None => std::future::pending().await,
                }
            },
            async {
                match keepalive.as_mut() {
                    Some(tick) => tick.await,
                    None => std::future::pending().await,
                }
            },
            async {
                match stop.as_mut() {
                    Some(triggered) => triggered.await,
                    None => std::future::pending().await,
                }
            },
        )
        .await;
        match event {
            SelectResult5::First(Some(Ok(message))) => {
                if let Message::Close(_) = message {
                    shared.done.set(true);
                }
                if !shared.deliver(Ok(message)).await {
                    // Nobody listens any more.
                    shared.done.set(true);
                    finish(writing.as_mut()).await;
                    return write.borrow_mut().close(state, None).await;
                }
            }
            SelectResult5::First(Some(Err(e))) if e.kind() == io::ErrorKind::WouldBlock => {
                // The ring is drained by other holders on this thread.
                Sleep::during(Duration::from_millis(1)).await;
            }
            SelectResult5::First(Some(Err(e))) => {
                // The close it owes goes out with the task's last flush.
                shared.done.set(true);
                finish(writing.as_mut()).await;
                return Err(e);
            }
            SelectResult5::First(None) => {
                finish(writing.as_mut()).await;
                return write.borrow_mut().flush(state).await;
            }
            SelectResult5::Second(Outbound::Ready) => writing.set(Some(run(false, None))),
            SelectResult5::Second(Outbound::Over) => {
                outbound_open = false;
                close_next.get_or_insert(None);
            }
            SelectResult5::Second(Outbound::TooSlow) => {
                // Any write under way is done. As at any close, the peer has
                // `close_timeout` to answer.
                outbound_open = false;
                close_next = Some(Some(CloseFrame {
                    code: 1013,
                    reason: "too slow".to_owned(),
                }));
            }
            SelectResult5::Third(result) => {
                writing.set(None);
                result?;
            }
            SelectResult5::Fourth(()) => {
                let interval = ping_interval.expect("ticks only with an interval");
                keepalive = Some(Sleep::during(interval));
                // Only a quiet peer is pinged; its pong resets the idle clock.
                ping_next = read.idle_for() >= interval;
            }
            SelectResult5::Fifth(()) => {
                // Once only: the future stays ready.
                stop = None;
                // Refuse new messages, say goodbye, and keep reading until the
                // peer answers our close or `close_timeout` passes.
                shared.done.set(true);
                close_next = Some(Some(CloseFrame {
                    code: 1001,
                    reason: "server shutting down".to_owned(),
                }));
            }
        }
        // The writer is free: send what is due, and the pongs of what one
        // read brought in once it is all read.
        let owed = state.owes() && !read.has_ready();
        if writing.is_none() && (close_next.is_some() || ping_next || owed) {
            let ping = std::mem::take(&mut ping_next);
            writing.set(Some(run(ping, close_next.take())));
        }
    }
}

/// Let a write in flight complete: dropping it mid-frame would spend the
/// socket. Its error, if any, shows on the next write.
async fn finish<F: Future<Output = io::Result<()>>>(mut writing: Pin<&mut Option<F>>) {
    if let Some(job) = writing.as_mut().as_pin_mut() {
        let _ = job.await;
        writing.set(None);
    }
}
