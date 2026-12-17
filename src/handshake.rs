//! The HTTP/1.1 upgrade (RFC 6455 §4), run over the same transport the
//! WebSocket then uses: whatever arrives past the headers is handed on to the
//! frame decoder, not lost.

use std::io;
use std::time::Duration;

use slopio::runtime::time::{Sleep, timeout};

use crate::socket::{Config, InvalidConfig, Role, WebSocket};
use crate::transport::{Transport, TransportRead, TransportWrite};

const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Largest request or response head accepted.
const MAX_HEAD: usize = 16 << 10;

#[derive(Debug)]
pub enum HandshakeError {
    Io(io::Error),
    Tls(slopio_tls::HandshakeError),
    /// The peer's head is not a valid WebSocket upgrade.
    Invalid(&'static str),
    /// The server answered with a status other than 101.
    Status(u16),
    /// The upgrade did not complete within `Config::handshake_timeout`.
    Timeout,
    Config(InvalidConfig),
}

impl std::fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "websocket handshake I/O: {e}"),
            Self::Tls(e) => write!(f, "TLS handshake: {e}"),
            Self::Invalid(why) => write!(f, "invalid websocket handshake: {why}"),
            Self::Status(code) => write!(f, "server refused the upgrade with status {code}"),
            Self::Timeout => write!(f, "websocket handshake timed out"),
            Self::Config(e) => e.fmt(f),
        }
    }
}

impl From<InvalidConfig> for HandshakeError {
    fn from(e: InvalidConfig) -> Self {
        Self::Config(e)
    }
}

/// Run `f` under the config's handshake deadline, checked first so an
/// out-of-range duration is an error rather than a timer panic.
async fn within<F, X>(config: &Config, f: F) -> Result<X, HandshakeError>
where
    F: Future<Output = Result<X, HandshakeError>>,
{
    config.validate()?;
    timeout(config.handshake_timeout, f)
        .await
        .unwrap_or(Err(HandshakeError::Timeout))
}

/// Send an answer to the upgrade, for at most `handshake_timeout`: a peer that
/// does not take it would otherwise hold the connection forever.
async fn answer<W: TransportWrite>(
    writer: &mut W,
    config: &Config,
    response: String,
) -> Result<(), HandshakeError> {
    within(config, async {
        Ok(writer.send(response.into_bytes()).await.0?)
    })
    .await
}

impl std::error::Error for HandshakeError {}

impl From<io::Error> for HandshakeError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<slopio_tls::HandshakeError> for HandshakeError {
    fn from(e: slopio_tls::HandshakeError) -> Self {
        Self::Tls(e)
    }
}

/// A parsed request or response head. It keeps the text it was read into, and
/// hands out slices of it: however many headers, nothing else is allocated.
#[derive(Debug, Clone)]
pub struct Head {
    /// All of it, checked by `parse`: a start line, then `name: value` lines.
    text: String,
}

impl Head {
    fn parse(raw: Vec<u8>) -> Result<Self, HandshakeError> {
        let text = String::from_utf8(raw).map_err(|_| HandshakeError::Invalid("non UTF-8 head"))?;
        let mut lines = lines(&text);
        let start_line = lines.next().ok_or(HandshakeError::Invalid("empty head"))?;
        if !is_field_value(start_line) {
            return Err(HandshakeError::Invalid(
                "control character in the start line",
            ));
        }
        for line in lines {
            // Lines are split on CRLF only: a lone CR or LF left inside a
            // value would let it smuggle a header into anything echoing it.
            if !is_field_value(line) {
                return Err(HandshakeError::Invalid("control character in a header"));
            }
            // A token right up to the colon: no space before it (RFC 9112
            // §5.1), no folded continuation line.
            if !line.split_once(':').is_some_and(|(name, _)| is_token(name)) {
                return Err(HandshakeError::Invalid("malformed header line"));
            }
        }
        Ok(Self { text })
    }

    /// `GET /path HTTP/1.1` or `HTTP/1.1 101 Switching Protocols`.
    pub fn start_line(&self) -> &str {
        lines(&self.text).next().unwrap_or_default()
    }

    /// Every header in order, as name and value.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &str)> {
        lines(&self.text)
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name, value.trim()))
    }

    /// First value of a header, by case-insensitive name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v)
    }

    /// Whether a comma-separated header lists `token`, case-insensitively.
    fn has_token(&self, name: &str, token: &str) -> bool {
        self.headers()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .flat_map(|(_, v)| v.split(','))
            .any(|t| t.trim().eq_ignore_ascii_case(token))
    }
}

fn lines(text: &str) -> impl Iterator<Item = &str> {
    text.split("\r\n").filter(|line| !line.is_empty())
}

/// A WebSocket upgrade request, read and validated but not answered yet:
/// inspect the path and headers, then [`accept`](Self::accept) or
/// [`reject`](Self::reject).
pub struct Upgrade<T: Transport> {
    reader: T::Reader,
    writer: T::Writer,
    head: Head,
    leftover: Vec<u8>,
    config: Config,
}

impl<T: Transport> Upgrade<T> {
    /// Read the client's upgrade request, within `config.handshake_timeout`;
    /// on timeout the transport is dropped, which closes the connection. A
    /// request that is not a valid upgrade is answered (400, or 426 for an
    /// unsupported version) before the error is returned.
    pub async fn read(transport: T, config: Config) -> Result<Self, HandshakeError> {
        let (mut reader, mut writer) = transport.into_split();
        let (raw, leftover) = within(&config, read_head(&mut reader)).await?;
        let checked = match Head::parse(raw) {
            Ok(head) => validate_request(&head, &config).map(|()| head),
            Err(HandshakeError::Invalid(why)) => Err((400, why)),
            Err(_) => Err((400, "malformed head")),
        };
        match checked {
            Ok(head) => Ok(Self {
                reader,
                writer,
                head,
                leftover,
                config,
            }),
            Err((status, why)) => {
                let extra = if status == 426 {
                    "Sec-WebSocket-Version: 13\r\n"
                } else {
                    ""
                };
                let reason = match status {
                    403 => "Forbidden",
                    426 => "Upgrade Required",
                    _ => "Bad Request",
                };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = answer(&mut writer, &config, response).await;
                let _ = writer.shutdown().await;
                Err(HandshakeError::Invalid(why))
            }
        }
    }

    pub fn head(&self) -> &Head {
        &self.head
    }

    /// The `Origin` a browser sent, e.g. `https://example.com`. Non-browser
    /// clients usually send none. See `Config::allowed_origins`.
    pub fn origin(&self) -> Option<&str> {
        self.head.header("origin")
    }

    /// Request target, e.g. `/chat?room=1`.
    pub fn path(&self) -> &str {
        self.head.start_line().split(' ').nth(1).unwrap_or("/")
    }

    /// Subprotocols the client offered, in its order of preference.
    pub fn protocols(&self) -> impl Iterator<Item = &str> {
        self.head
            .headers()
            .filter(|(n, _)| n.eq_ignore_ascii_case("sec-websocket-protocol"))
            .flat_map(|(_, v)| v.split(','))
            .map(str::trim)
    }

    pub async fn accept(self) -> Result<WebSocket<T>, HandshakeError> {
        self.accept_with_protocol(None).await
    }

    /// Accept, naming the subprotocol picked from [`protocols`](Self::protocols).
    /// It must be one the client offered (§4.2.2), which also keeps anything
    /// but a token out of the response.
    pub async fn accept_with_protocol(
        mut self,
        protocol: Option<&str>,
    ) -> Result<WebSocket<T>, HandshakeError> {
        if let Some(p) = protocol
            && !(is_token(p) && self.protocols().any(|offered| offered == p))
        {
            return Err(HandshakeError::Invalid(
                "subprotocol not offered by the client",
            ));
        }
        let key = self.head.header("sec-websocket-key");
        let accept = accept_digest(key.expect("checked by `read`"));
        // The request is done with: the response is written over it.
        let mut response = self.head.text;
        response.clear();
        response.push_str(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Accept: ",
        );
        base64(accept.as_ref(), &mut response);
        if let Some(p) = protocol {
            response.push_str("\r\nSec-WebSocket-Protocol: ");
            response.push_str(p);
        }
        response.push_str("\r\n\r\n");
        answer(&mut self.writer, &self.config, response).await?;
        Ok(WebSocket::from_halves(
            self.reader,
            self.writer,
            Role::Server,
            self.leftover,
            self.config,
        ))
    }

    /// Refuse the upgrade with an HTTP status, e.g. 401 or 404. `reason` goes
    /// on the status line, so it may not hold CR, LF or other controls.
    pub async fn reject(mut self, status: u16, reason: &str) -> io::Result<()> {
        if !(200..=599).contains(&status) || !is_field_value(reason) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reject needs a 2xx-5xx status and a reason without control characters",
            ));
        }
        let response =
            format!("HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        match answer(&mut self.writer, &self.config, response).await {
            Ok(()) => self.writer.shutdown().await,
            Err(HandshakeError::Io(e)) => Err(e),
            Err(e) => Err(io::Error::new(io::ErrorKind::TimedOut, e)),
        }
    }
}

/// On failure, the status to answer with and why.
fn validate_request(head: &Head, config: &Config) -> Result<(), (u16, &'static str)> {
    let mut start = head.start_line().split(' ');
    if start.next() != Some("GET") {
        return Err((400, "method is not GET"));
    }
    if start.nth(1) != Some("HTTP/1.1") {
        return Err((400, "not HTTP/1.1"));
    }
    if !head.has_token("upgrade", "websocket") {
        return Err((400, "missing Upgrade: websocket"));
    }
    if !head.has_token("connection", "upgrade") {
        return Err((400, "missing Connection: Upgrade"));
    }
    if head.header("sec-websocket-version") != Some("13") {
        return Err((426, "unsupported Sec-WebSocket-Version"));
    }
    // Browsers always send `Origin`; checking it is what stops another site
    // from riding a user's cookies into this socket.
    if !config.allowed_origins.is_empty()
        && let Some(origin) = head.header("origin")
        && !config
            .allowed_origins
            .iter()
            .any(|a| a.eq_ignore_ascii_case(origin))
    {
        return Err((403, "origin not allowed"));
    }
    // 16 random bytes in base64.
    match head.header("sec-websocket-key") {
        Some(key) if key.len() == 24 => Ok(()),
        _ => Err((400, "missing or malformed Sec-WebSocket-Key")),
    }
}

/// Run the client side of the upgrade over a connected transport, within
/// `config.handshake_timeout`. `headers` are sent as is, e.g.
/// `[("Sec-WebSocket-Protocol", "chat")]`.
pub async fn client<T: Transport>(
    transport: T,
    host: &str,
    path: &str,
    headers: &[(&str, &str)],
    config: Config,
) -> Result<(WebSocket<T>, Head), HandshakeError> {
    let (mut reader, mut writer) = transport.into_split();
    let exchange = client_exchange(&mut reader, &mut writer, host, path, headers);
    let (head, leftover) = within(&config, exchange).await?;
    let ws = WebSocket::from_halves(reader, writer, Role::Client, leftover, config);
    Ok((ws, head))
}

/// Send the upgrade request and check the response; returns the response
/// head and what followed it.
async fn client_exchange<R: TransportRead, W: TransportWrite>(
    reader: &mut R,
    writer: &mut W,
    host: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<(Head, Vec<u8>), HandshakeError> {
    validate_client_request(host, path, headers)?;
    let mut nonce = [0; 16];
    aws_lc_rs::rand::fill(&mut nonce).map_err(|_| io::Error::other("system RNG"))?;
    let mut key = String::with_capacity(24);
    base64(&nonce, &mut key);
    let mut request = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    writer.send(request.into_bytes()).await.0?;

    let (raw, leftover) = read_head(reader).await?;
    let head = Head::parse(raw)?;
    check_response(&head, &key, headers)?;
    Ok((head, leftover))
}

/// Whether a response upgrades the request sent with `key` and `headers`.
fn check_response(head: &Head, key: &str, headers: &[(&str, &str)]) -> Result<(), HandshakeError> {
    let status = head
        .start_line()
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or(HandshakeError::Invalid("malformed status line"))?;
    if status != 101 {
        return Err(HandshakeError::Status(status));
    }
    if !head.has_token("upgrade", "websocket") || !head.has_token("connection", "upgrade") {
        return Err(HandshakeError::Invalid(
            "response does not upgrade to websocket",
        ));
    }
    if head.header("sec-websocket-accept") != Some(accept_key(key).as_str()) {
        return Err(HandshakeError::Invalid("wrong Sec-WebSocket-Accept"));
    }
    // We offer no extension, and only the subprotocols the caller listed
    // (§4.1): a server picking anything else is refused.
    if head.header("sec-websocket-extensions").is_some() {
        return Err(HandshakeError::Invalid(
            "server enabled an extension not offered",
        ));
    }
    if let Some(picked) = head.header("sec-websocket-protocol") {
        let offered = headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case("sec-websocket-protocol"))
            .flat_map(|(_, v)| v.split(','))
            .map(str::trim);
        if !offered.clone().any(|p| p == picked) {
            return Err(HandshakeError::Invalid(
                "server picked a subprotocol not offered",
            ));
        }
    }
    Ok(())
}

/// Refuse what would break out of the request line or a header: the caller
/// may build these from untrusted input.
fn validate_client_request(
    host: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<(), HandshakeError> {
    let visible = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic());
    if !visible(host) {
        return Err(HandshakeError::Invalid("host must be visible ASCII"));
    }
    if !path.starts_with('/') || !visible(path) {
        return Err(HandshakeError::Invalid(
            "path must start with / and be visible ASCII",
        ));
    }
    for (name, value) in headers {
        if !is_token(name) || !is_field_value(value) {
            return Err(HandshakeError::Invalid("malformed extra header"));
        }
        const OWN: [&str; 6] = [
            "host",
            "upgrade",
            "connection",
            "sec-websocket-key",
            "sec-websocket-version",
            "sec-websocket-extensions",
        ];
        if OWN.iter().any(|own| own.eq_ignore_ascii_case(name)) {
            return Err(HandshakeError::Invalid(
                "header set by the handshake itself",
            ));
        }
    }
    Ok(())
}

/// RFC 9110 token: header names, subprotocols.
fn is_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// A field value or reason phrase: no CR, LF, NUL or other control but tab.
fn is_field_value(s: &str) -> bool {
    s.bytes().all(|b| b == b'\t' || (b >= 0x20 && b != 0x7F))
}

/// Read up to the blank line ending an HTTP head. Returns the head and the
/// bytes that followed it.
async fn read_head<R: TransportRead>(reader: &mut R) -> Result<(Vec<u8>, Vec<u8>), HandshakeError> {
    let mut buf = Vec::new();
    loop {
        let chunk = match std::future::poll_fn(|cx| reader.poll_recv(cx)).await {
            Some(Ok(chunk)) => chunk,
            Some(Err(e)) if e.kind() == io::ErrorKind::WouldBlock => {
                Sleep::during(Duration::from_millis(1)).await;
                continue;
            }
            Some(Err(e)) => return Err(e.into()),
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed during the upgrade",
                )
                .into());
            }
        };
        // The terminator may straddle the previous chunk.
        let from = buf.len().saturating_sub(3);
        buf.extend_from_slice(chunk.as_ref());
        drop(chunk);
        if let Some(i) = buf[from..].windows(4).position(|w| w == b"\r\n\r\n") {
            let leftover = buf.split_off(from + i + 4);
            return Ok((buf, leftover));
        }
        if buf.len() > MAX_HEAD {
            return Err(HandshakeError::Invalid("head too large"));
        }
    }
}

/// Entry points for `fuzz/`, built only under `cargo fuzz`: the parts of the
/// upgrade that read untrusted bytes, with the invariants they must keep.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzz {
    use std::collections::VecDeque;
    use std::task::{Context, Poll, Waker};

    use super::*;

    /// Parse a head, then run on it every check requests and responses get.
    pub fn head(raw: &[u8]) {
        let Ok(head) = Head::parse(raw.to_vec()) else {
            return;
        };
        // What smuggles a header must never survive parsing.
        for (name, value) in head.headers() {
            assert!(is_token(name), "{name:?}");
            assert!(is_field_value(value), "{value:?}");
        }
        assert!(is_field_value(head.start_line()));
        let config = Config {
            allowed_origins: &["https://a.example"],
            ..Config::default()
        };
        let _ = validate_request(&head, &config);
        let offered = [("Sec-WebSocket-Protocol", "chat, superchat")];
        let _ = check_response(&head, "dGhlIHNhbXBsZSBub25jZQ==", &offered);
        let path = head.start_line().split(' ').nth(1).unwrap_or("/");
        let host = head.header("host").unwrap_or("h");
        let _ = validate_client_request(host, path, &[]);
    }

    /// Read a head out of `chunks` as the transport delivers them.
    pub fn read(chunks: Vec<Vec<u8>>) {
        let input: Vec<u8> = chunks.concat();
        let mut transport = Chunks(chunks.into());
        let mut read = std::pin::pin!(read_head(&mut transport));
        let Poll::Ready(result) = read.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            unreachable!("Chunks never waits");
        };
        if let Ok((head, leftover)) = result {
            // The head ends at the first blank line, and nothing is lost.
            let end = head.len();
            assert!(head.ends_with(b"\r\n\r\n"));
            assert!(!head[..end - 1].windows(4).any(|w| w == b"\r\n\r\n"));
            assert!(input.starts_with(&[head, leftover].concat()));
        }
    }

    /// Delivers its chunks, then ends.
    struct Chunks(VecDeque<Vec<u8>>);

    impl TransportRead for Chunks {
        type Chunk = Vec<u8>;

        fn poll_recv(&mut self, _: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
            Poll::Ready(self.0.pop_front().map(Ok))
        }
    }
}

/// `Sec-WebSocket-Accept` for a `Sec-WebSocket-Key` (§4.2.2).
pub fn accept_key(key: &str) -> String {
    let mut out = String::with_capacity(28);
    base64(accept_digest(key).as_ref(), &mut out);
    out
}

fn accept_digest(key: &str) -> aws_lc_rs::digest::Digest {
    let mut ctx = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY);
    ctx.update(key.as_bytes());
    ctx.update(GUID.as_bytes());
    ctx.finish()
}

/// Append `input` to `out`, in base64.
fn base64(input: &[u8], out: &mut String) {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for group in input.chunks(3) {
        let n = group
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | (*b as u32) << (16 - 8 * i));
        (0..4).for_each(|i| {
            out.push(if i <= group.len() {
                ALPHABET[(n >> (18 - 6 * i) & 0x3F) as usize] as char
            } else {
                '='
            })
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_accept_key() {
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn base64_padding() {
        let mut out = String::new();
        for (input, want) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foobar", "Zm9vYmFy"),
        ] {
            out.clear();
            base64(input.as_bytes(), &mut out);
            assert_eq!(out, want);
        }
    }

    #[test]
    fn refuses_what_could_smuggle_a_header() {
        let base = "GET / HTTP/1.1\r\nHost: x\r\n";
        for bad in [
            // A lone LF or CR inside a value: echoed, it would start a header.
            "Sec-WebSocket-Protocol: chat\nSet-Cookie: x=1\r\n",
            "Sec-WebSocket-Protocol: chat\rSet-Cookie: x=1\r\n",
            "X-Nul: a\0b\r\n",
            // Space before the colon (RFC 9112 §5.1), and a folded line.
            "Upgrade : websocket\r\n",
            " folded continuation\r\n",
        ] {
            let raw = format!("{base}{bad}\r\n");
            assert!(Head::parse(raw.into_bytes()).is_err(), "{bad:?}");
        }
        assert!(Head::parse(format!("{base}X-Tab: a\tb\r\n\r\n").into_bytes()).is_ok());
    }

    #[test]
    fn refuses_injection_in_the_client_request() {
        assert!(validate_client_request("h", "/a\r\nX: y", &[]).is_err());
        assert!(validate_client_request("h", "/a b", &[]).is_err());
        assert!(validate_client_request("h", "a", &[]).is_err());
        assert!(validate_client_request("h\r\nX: y", "/", &[]).is_err());
        assert!(validate_client_request("h", "/", &[("X", "a\r\nY: b")]).is_err());
        assert!(validate_client_request("h", "/", &[("X Y", "v")]).is_err());
        assert!(validate_client_request("h", "/", &[("Sec-WebSocket-Key", "k")]).is_err());
        assert!(
            validate_client_request("h:80", "/a?b=c", &[("Authorization", "Bearer t")]).is_ok()
        );
    }

    #[test]
    fn refuses_origins_not_allowed() {
        let config = Config {
            allowed_origins: &["https://good.example"],
            ..Config::default()
        };
        let request = |origin: &str| {
            Head::parse(
                format!(
                    "GET / HTTP/1.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                     Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                     {origin}\r\n"
                )
                .into_bytes(),
            )
            .unwrap()
        };
        let evil = request("Origin: https://evil.example\r\n");
        assert_eq!(validate_request(&evil, &config).unwrap_err().0, 403);
        let good = request("Origin: HTTPS://GOOD.example\r\n");
        assert!(validate_request(&good, &config).is_ok());
        // No Origin: not a browser, so not a cross-site request.
        assert!(validate_request(&request(""), &config).is_ok());
    }

    #[test]
    fn validates_request() {
        let head = Head::parse(
            b"GET /chat HTTP/1.1\r\nHost: x\r\nUpgrade: WebSocket\r\n\
              Connection: keep-alive, Upgrade\r\nSec-WebSocket-Version: 13\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
                .to_vec(),
        )
        .unwrap();
        assert_eq!(head.start_line(), "GET /chat HTTP/1.1");
        assert_eq!(head.headers().count(), 5);
        assert_eq!(head.headers().next(), Some(("Host", "x")));
        assert_eq!(head.header("UPGRADE"), Some("WebSocket"));
        assert_eq!(validate_request(&head, &Config::default()), Ok(()));

        let old = Head::parse(
            b"GET / HTTP/1.1\r\nUpgrade: websocket\r\nConnection: upgrade\r\n\
              Sec-WebSocket-Version: 8\r\n\r\n"
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            validate_request(&old, &Config::default()).unwrap_err().0,
            426
        );
    }
}
