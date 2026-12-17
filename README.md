# slopio-ws

WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455)) for the
[`slopio`](https://crates.io/crates/slopio) io_uring runtime, over plain
TCP or TLS offloaded to the kernel by
[`slopio-tls`](https://crates.io/crates/slopio-tls).

- **One copy per byte.** Each payload byte is copied once, from the kernel's
  buffer into its message, and unmasked in place.
- **Batched writes.** `feed` queues frames, small ones packed together and
  large ones uncopied; `flush` writes them all in one operation, and with
  kTLS in as few records.
- **No allocation on the hot path** once a connection is warm: write buffers
  are reused, ping/pong/close payloads come from a per-thread pool, and
  `send_binary`/`send_text` hand the caller's buffer back.
- **Hardened against peers:** size limits checked on the frame header,
  allocation that grows only as bytes arrive, deadlines on the upgrade, on
  idle connections and on the closing handshake, a bounded outgoing queue,
  strict header parsing, and an optional `Origin` allow-list.

## Server

```rust
use slopio_ws::{Config, Message, Plain, Upgrade};
use slopio::net::MultiAccept;
use slopio::streams::StreamExt;

slopio::define_buf_ring!(Ring, bgid = 1, buffer_size = 16384, ring_size = 1024);

slopio::main_thread_with::<Ring, _>(async {
    let mut accept = MultiAccept::new(9001).unwrap();
    while let Some(Ok(socket)) = accept.next().await {
        slopio::spawn(async move {
            let upgrade = Upgrade::read(Plain::<Ring>::new(socket), Config::default()).await?;
            // Path, headers, Origin, cookies: check them here, or `upgrade.reject(401, ..)`.
            let mut ws = upgrade.accept().await?;
            while let Some(Ok(message)) = ws.next().await {
                if let Message::Text(_) | Message::Binary(_) = message {
                    ws.feed(message).await?; // queued, not written yet
                }
                // Once what one read brought in is handled, one write for all
                // the echoes, with the pongs and close reply reading owes.
                if !ws.has_ready() {
                    ws.flush().await?;
                }
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        });
    }
});
```

For TLS, build the transport from the handshaken socket instead:

```rust
let ktls = slopio_tls::handshake(socket, tls_config, Duration::from_secs(5)).await?;
let upgrade = Upgrade::read(Tls::new(ktls.into_messages::<Ring>()), Config::default()).await?;
```

## Client

```rust
let (mut ws, _response) = slopio_ws::connect::<Ring>(addr, "example.com", "/chat", Config::default()).await?;
// or: slopio_ws::connect_tls::<Ring>(addr, server_name, tls_client_config, "/chat", config)
ws.send(Message::text("hello")).await?;
```

## Reading and writing from different tasks

`next()` is cancel-safe, so a single task can `select` it against its own
events. To read and write from different tasks, `split` the socket: a driver
task then answers pings, completes the closing handshake, and runs both
directions at once, plain or TLS: it keeps reading while a write waits on a
slow peer.

```rust
let (tx, rx) = ws.split(32);      // at most 32 incoming messages wait for `rx`
tx.send(Message::text("hi"))?;    // never waits; `SendError::Full` past the budget
while let Some(message) = rx.recv().await { /* ... */ }
```

The driver feeds a whole batch of outgoing messages before flushing, so they
leave in one write. It also pings a quiet peer every `ping_interval`, so live connections
stay under `idle_timeout`. Driving the socket yourself, send your own pings
(`ws.idle_for()` tells how long it has been quiet), and call `flush` after
reading: pongs and the close reply only go out then.

## Broadcasting

A `BroadcastSet` sends the same message to many split connections of one
thread, storing it once. Make one per chat room, feed or topic.

```rust
let room = BroadcastSet::new();      // cheap to clone: hand one to each handler

// in a connection's handler
let (tx, rx) = ws.split(32);
let member = room.join(&tx);         // in the room until it drops, or the socket dies
while let Some(message) = rx.recv().await { /* ... */ }

// anywhere on this thread
let reached = room.send_text("hi");  // never waits
```

A member gets everything sent while it is in the room, in order, or is closed:
one with no room left under its `max_outbound_bytes` loses what it had queued,
its `rx` returns a `QuotaExceeded` error at once, and its peer is sent a close
with 1013 ("try again later") if it still reads. A page should reconnect on
1013, and on 1006, which it sees when the close could not get through.

- Nothing is written before the sender next waits: a loop that broadcasts more
  than `max_outbound_bytes` without an `await` closes every member.
- With one worker per core, a set reaches the connections of its own core
  only. A room that spans cores needs a set on each, and its messages passed
  between them.

## Configuration

The defaults suit a server facing untrusted peers. Every size limit is also
memory a single connection may hold, and every duration is up to one hour.

| Field | Default | |
|---|---|---|
| `max_frame_size` | 1 MiB | larger frames close the connection with 1009 |
| `max_message_size` | 4 MiB | across all fragments of a message |
| `handshake_timeout` | 5 s | one deadline over the whole HTTP upgrade |
| `idle_timeout` | 60 s | nothing received: close with 1001, `TimedOut` |
| `ping_interval` | 20 s | keepalive pings from `split` |
| `close_timeout` | 5 s | wait for the peer's close frame, then drop it |
| `write_timeout` | 30 s | a write the peer does not take fails the connection |
| `max_outbound_bytes` | 4 MiB | `split`: bytes sent and not yet written, for a peer that does not read |
| `allowed_origins` | any | browser `Origin` allow-list, else 403 |

Servers that authenticate with cookies should set `allowed_origins`: without
it, any web page can open a socket with the user's cookies. `Config::validate`
checks a configuration up front.

Each connection may hold up to its receive queue in ring buffers (`Plain<R, 32>`
by default) while it is not read. Size the buffer ring above the sum of those
queues, or a few slow connections starve the others on the same thread.

## Testing

```sh
cargo test                 # unit tests and loopback, plain and kTLS
(cd dst && cargo test)     # deterministic simulation: 2000 seeded worlds
cargo +nightly fuzz run websocket   # and frame_decoder, roundtrip, http_head: fuzz/README.md
autobahn/run.sh server     # Autobahn|Testsuite against our server
autobahn/run.sh client     # our client against Autobahn
```

`dst/` runs the server on slopio's simulated kernel and virtual time, against
clients that stall, vanish, reset or break the protocol, all drawn from a seed.
In a second simulation they share a `BroadcastSet`, which is held to a model of
who each broadcast must reach. A failure prints its seed; `DST_SEED=<n>`
replays it exactly, and `DST_SEEDS=<a>..<b>` explores others. Plain TCP and the
server side only.

`run.sh` uses a native `wstest` (`$WSTEST`, `~/.local/autobahn/pypy/bin/wstest`
or `PATH`), else the docker/podman image, which is amd64 only. Latest results,
permessage-deflate cases (12.\*, 13.\*) excluded:

| Mode   | OK  | Non-strict | Informational | Failed |
|--------|-----|------------|---------------|--------|
| Client | 298 | 0          | 3             | 0      |
| Server | 291 | 7          | 3             | 0      |

The server's non-strict cases come from `split`: on a protocol error right
after a valid message, the connection closes before the application's echo
goes out.

## Status

Experimental, like the runtime it builds on: Linux only, kernel 6.1 or later,
and `modprobe tls` for kTLS. Not supported yet: permessage-deflate, and a
configurable receive queue for TLS connections (fixed by slopio-tls).

## License

MIT
