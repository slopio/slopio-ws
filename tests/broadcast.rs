use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use rcgen::{CertificateParams, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use slopio::net::MultiAccept;
use slopio::runtime::time::{Sleep, timeout};
use slopio::spawn;
use slopio::streams::StreamExt;
use slopio_tls::{
    ServerName, ServerSettings, client_config_dangerous_no_verification, server_config,
};
use slopio_ws::{
    BroadcastSet, CloseFrame, Config, Message, Plain, SendError, Tls, Transport, Upgrade,
    WebSocket, WsReceiver, WsSender, connect, connect_tls,
};

slopio::define_buf_ring!(Ring, bgid = 1, buffer_size = 4096, ring_size = 256);

type Client = WebSocket<Plain<Ring>>;

struct Server {
    accept: MultiAccept,
    addr: SocketAddr,
}

impl Server {
    fn new() -> Self {
        let accept = MultiAccept::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = accept.local_addr().unwrap();
        Self { accept, addr }
    }

    /// A client, and the server's split side of its connection.
    async fn connection(&mut self, config: Config) -> (Client, WsSender, WsReceiver) {
        let addr = self.addr;
        let client = spawn(async move {
            let (ws, _) = connect::<Ring>(addr, "localhost", "/", roomy())
                .await
                .unwrap();
            ws
        });
        let socket = self.accept.next().await.unwrap().unwrap();
        let upgrade = Upgrade::read(Plain::<Ring>::new(socket), config).await;
        let (tx, rx) = upgrade.unwrap().accept().await.unwrap().split(8);
        (client.await, tx, rx)
    }
}

fn roomy() -> Config {
    Config {
        max_frame_size: 32 << 20,
        max_message_size: 32 << 20,
        ..Config::default()
    }
}

/// Around the size from which a frame is written from the shared buffer.
fn texts() -> Vec<String> {
    let sizes = [0, 5, 125, 126, 4096, 4097, 65_535, 65_536, 200_000];
    let letters = "abcdefghi".chars();
    letters
        .zip(sizes)
        .map(|(letter, size)| letter.to_string().repeat(size))
        .collect()
}

async fn next<T: Transport>(ws: &mut WebSocket<T>) -> Message {
    let next = timeout(Duration::from_secs(5), ws.next()).await;
    next.expect("nothing came").unwrap().unwrap()
}

fn is_too_slow(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::QuotaExceeded
}

#[test]
fn every_member_gets_every_message_in_order() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        assert_eq!(room.send_text("to nobody"), 0);

        let (mut a, a_tx, _a_rx) = server.connection(Config::default()).await;
        let (mut b, b_tx, _b_rx) = server.connection(Config::default()).await;
        let _a_in = room.join(&a_tx);
        let _b_in = room.join(&b_tx);
        assert_eq!(room.len(), 2);

        for text in texts() {
            assert_eq!(room.send_text(&text), 2);
            // In order with what only one of them is sent.
            a_tx.send(Message::text("only a")).unwrap();
            assert_eq!(room.send_binary(text.as_bytes()), 2);
        }
        for text in texts() {
            assert_eq!(next(&mut a).await, Message::text(text.clone()));
            assert_eq!(next(&mut a).await, Message::text("only a"));
            assert_eq!(next(&mut a).await, Message::Binary(text.clone().into()));
            assert_eq!(next(&mut b).await, Message::text(text.clone()));
            assert_eq!(next(&mut b).await, Message::Binary(text.into()));
        }
    });
}

#[test]
fn a_member_gets_what_is_sent_while_it_is_in() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let (mut a, a_tx, _a_rx) = server.connection(Config::default()).await;
        let (mut b, b_tx, _b_rx) = server.connection(Config::default()).await;

        let a_in = room.join(&a_tx);
        assert_eq!(room.send_text("one"), 1);
        let b_in = room.join(&b_tx);
        assert_eq!(room.send_text("two"), 2);
        drop(a_in);
        assert_eq!(room.clone().send_text("three"), 1);
        drop(b_in);
        assert!(room.is_empty());
        assert_eq!(room.send_text("four"), 0);

        // Out of the room, both are still connected.
        a_tx.send(Message::text("end")).unwrap();
        b_tx.send(Message::text("end")).unwrap();
        for want in ["one", "two", "end"] {
            assert_eq!(next(&mut a).await, Message::text(want));
        }
        for want in ["two", "three", "end"] {
            assert_eq!(next(&mut b).await, Message::text(want));
        }
    });
}

#[test]
fn a_closing_connection_is_skipped() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let (mut a, a_tx, _a_rx) = server.connection(Config::default()).await;
        let (mut b, b_tx, _b_rx) = server.connection(Config::default()).await;
        let _a_in = room.join(&a_tx);
        let _b_in = room.join(&b_tx);

        room.send_text("last");
        // One says goodbye; the other drops its sender, still in the room,
        // which does not keep the connection open.
        a_tx.send(Message::Close(None)).unwrap();
        drop(b_tx);
        assert_eq!(room.send_text("late"), 0);
        for ws in [&mut a, &mut b] {
            assert_eq!(next(ws).await, Message::text("last"));
            assert!(matches!(next(ws).await, Message::Close(_)));
            ws.flush().await.unwrap();
        }
    });
}

/// Whatever becomes of its `Membership`, a connection that is over does not
/// stay in the room past the next broadcast, and those that come and go leave
/// nothing behind.
#[test]
fn the_dead_do_not_pile_up() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let (mut stays, stays_tx, _stays_rx) = server.connection(Config::default()).await;
        let _stays_in = room.join(&stays_tx);
        let mut kept = Vec::new();
        for n in 0..50 {
            // The same client, back after it died: a new connection.
            let (dies, tx, rx) = server.connection(Config::default()).await;
            kept.push(room.join(&tx));
            assert_eq!(room.send_text("hello"), 2, "round {n}");
            drop(dies);
            while rx.recv().await.is_some() {}
            assert_eq!(room.len(), 2);
            assert_eq!(room.send_text("bye"), 1);
            assert_eq!(room.len(), 1);
            for want in ["hello", "bye"] {
                assert_eq!(next(&mut stays).await, Message::text(want));
            }
        }
        // Leaving once out already takes nobody else's place.
        drop(kept);
        assert_eq!(room.len(), 1);
        assert_eq!(room.send_text("still in"), 1);
    });
}

/// 64 KiB, numbered.
fn chunk(n: u32) -> Vec<u8> {
    n.to_be_bytes().repeat(16 << 10)
}

/// A member that stops reading is told at once, then closed with 1013 once it
/// reads again; the others miss nothing.
#[test]
fn a_member_too_slow_is_closed_with_1013() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let config = Config {
            max_outbound_bytes: 1 << 20,
            ..Config::default()
        };
        let (mut fast, fast_tx, _fast_rx) = server.connection(config).await;
        let (mut slow, slow_tx, slow_rx) = server.connection(config).await;
        let _fast_in = room.join(&fast_tx);
        let slow_in = room.join(&slow_tx);

        let mut sent = 0;
        while !slow_tx.is_closed() {
            let reached = room.send_binary(&chunk(sent));
            assert_eq!(reached, 1 + !slow_tx.is_closed() as usize);
            assert_eq!(next(&mut fast).await, Message::Binary(chunk(sent)));
            sent += 1;
            assert!(sent < 1000, "64 MB queued, and never too slow");
        }
        assert_eq!(slow_tx.queued_bytes().min(1 << 20), slow_tx.queued_bytes());
        let late = slow_tx.send(Message::text("late"));
        assert!(matches!(late, Err(SendError::Closed(_))));

        // Its write is still stuck, yet the handler knows already, and leaves.
        let told = timeout(Duration::from_millis(100), slow_rx.recv()).await;
        let error = told.expect("not told at once").unwrap().unwrap_err();
        assert!(is_too_slow(&error), "{error:?}");
        drop((slow_in, slow_tx, slow_rx));

        // It talks, then reads on: what it gets has no gap, then says why.
        slow.send(Message::text("hello?")).await.unwrap();
        let mut got = 0;
        loop {
            match next(&mut slow).await {
                Message::Binary(data) => assert!(data == chunk(got), "a gap at {got}"),
                Message::Close(Some(CloseFrame { code, .. })) => {
                    assert_eq!(code, 1013);
                    break;
                }
                other => panic!("{other:?}"),
            }
            got += 1;
        }
        assert!(got < sent);
        slow.flush().await.unwrap();

        assert_eq!(room.send_text("still here?"), 1);
        assert_eq!(next(&mut fast).await, Message::text("still here?"));
    });
}

/// With a write stuck, the 1013 cannot go out: `write_timeout` ends it.
#[test]
fn a_member_that_never_reads_is_dropped() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let jam = 16 << 20;
        let config = Config {
            max_outbound_bytes: jam,
            write_timeout: Duration::from_millis(400),
            ..Config::default()
        };
        let (_deaf, tx, rx) = server.connection(config).await;
        let _in = room.join(&tx);
        let start = Instant::now();
        tx.send(Message::Binary(vec![0; jam])).unwrap();
        Sleep::during(Duration::from_millis(100)).await;
        assert_eq!(tx.queued_bytes(), jam, "not stuck");
        assert_eq!(room.send_text("one too many"), 0);

        let told = timeout(Duration::from_millis(50), rx.recv()).await;
        let error = told.expect("not told at once").unwrap().unwrap_err();
        assert!(is_too_slow(&error), "{error:?}");
        // The error is its last word, the write's own timeout included.
        assert!(rx.recv().await.is_none());
        let over = start.elapsed();
        assert!(over > Duration::from_millis(300), "gave up after {over:?}");
        assert!(over < Duration::from_secs(2), "held for {over:?}");
    });
}

/// A handler that does not read `rx` must not hold up the goodbye.
#[test]
fn a_member_too_slow_is_closed_though_nobody_receives() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let config = Config {
            max_outbound_bytes: 1000,
            ..Config::default()
        };
        let (mut a, tx, rx) = server.connection(config).await;
        let _in = room.join(&tx);
        // More than `rx` holds: the connection waits for room in it.
        for _ in 0..20 {
            a.send(Message::text("unread")).await.unwrap();
        }
        Sleep::during(Duration::from_millis(50)).await;
        assert_eq!(room.send_binary(&[1; 1000]), 1);
        // Back to waiting, whatever that woke.
        Sleep::during(Duration::from_millis(50)).await;
        assert_eq!(room.send_binary(&[2; 1000]), 0);
        let Message::Close(Some(close)) = next(&mut a).await else {
            panic!("not closed");
        };
        assert_eq!(close.code, 1013);
        a.flush().await.unwrap();

        // What had come before the error is still there.
        for _ in 0..8 {
            assert_eq!(rx.recv().await.unwrap().unwrap(), Message::text("unread"));
        }
        assert!(is_too_slow(&rx.recv().await.unwrap().unwrap_err()));
        assert!(rx.recv().await.is_none());
    });
}

/// Larger than any queue may hold, a message still goes to whoever has
/// nothing waiting, rather than close the whole room.
#[test]
fn a_message_over_the_budget_passes_an_empty_queue() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let config = Config {
            max_outbound_bytes: 1000,
            ..Config::default()
        };
        let (mut a, a_tx, _a_rx) = server.connection(config).await;
        let (mut b, b_tx, b_rx) = server.connection(config).await;
        let _a_in = room.join(&a_tx);
        let _b_in = room.join(&b_tx);
        b_tx.send(Message::text("waiting")).unwrap();
        assert_eq!(room.send_binary(&chunk(1)), 1);
        assert_eq!(next(&mut a).await, Message::Binary(chunk(1)));
        assert!(is_too_slow(&b_rx.recv().await.unwrap().unwrap_err()));
        let Message::Close(Some(close)) = next(&mut b).await else {
            panic!("not closed");
        };
        assert_eq!(close.code, 1013);
    });
}

/// A client has to mask what it sends, each with a key of its own.
#[test]
fn clients_can_be_members() {
    slopio::main_thread_with::<Ring, _>(async {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let (a, _a_tx, a_rx) = server.connection(Config::default()).await;
        let (b, _b_tx, b_rx) = server.connection(Config::default()).await;
        let ((a_tx, _a), (b_tx, _b)) = (a.split(8), b.split(8));
        let _in = [room.join(&a_tx), room.join(&b_tx)];
        for text in texts() {
            assert_eq!(room.send_text(&text), 2);
        }
        for text in texts() {
            assert_eq!(a_rx.recv().await.unwrap().unwrap(), Message::text(&*text));
            assert_eq!(b_rx.recv().await.unwrap().unwrap(), Message::text(text));
        }
    });
}

#[test]
fn over_tls() {
    if !slopio_tls::ktls_available() {
        eprintln!("kTLS unavailable (modprobe tls); skipping");
        return;
    }
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    let server_tls = server_config(ServerSettings {
        certs: vec![CertificateDer::from(cert.der().to_vec())],
        key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        alpn_protocols: None,
    })
    .unwrap();
    let client_tls = client_config_dangerous_no_verification(None).unwrap();

    slopio::main_thread_with::<Ring, _>(async move {
        let mut server = Server::new();
        let room = BroadcastSet::new();
        let mut open = Vec::new();
        let mut clients = Vec::new();
        for _ in 0..2 {
            let (addr, tls) = (server.addr, client_tls.clone());
            clients.push(spawn(async move {
                let name = ServerName::try_from("localhost").unwrap();
                let (mut ws, _) = connect_tls::<Ring>(addr, name, tls, "/", roomy())
                    .await
                    .unwrap();
                for text in texts() {
                    assert_eq!(next(&mut ws).await, Message::text(text));
                }
            }));
            let socket = server.accept.next().await.unwrap().unwrap();
            let deadline = Duration::from_secs(5);
            let ktls = slopio_tls::handshake(socket, server_tls.clone(), deadline);
            let transport = Tls::new(ktls.await.unwrap().into_messages::<Ring>());
            let upgrade = Upgrade::read(transport, Config::default()).await.unwrap();
            let (tx, rx) = upgrade.accept().await.unwrap().split(8);
            open.push((room.join(&tx), tx, rx));
        }
        for text in texts() {
            assert_eq!(room.send_text(&text), 2);
        }
        for client in clients {
            client.await;
        }
    });
}
