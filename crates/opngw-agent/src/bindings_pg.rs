//! PostgreSQL bindings with transaction pooling (opngw ADR-0083), like Hyperdrive.
//!
//! The proxy ends the client's session itself: it checks the role's password with
//! SCRAM-SHA-256 and answers with the parameters of the database. Server connections (mutual
//! TLS to the gateways' bindings listener, then to the instance) are kept in a pool per
//! environment, binding and role, at most [`POOL_SIZE`] of them. A client holds one from the
//! first message of a transaction until the server reports idle again with nothing outstanding;
//! a client that prepares a named statement keeps its connection for the rest of its session
//! (which then closes it). Cancel requests reach the server connection the client holds.
//!
//! Messages are passed on as they come (the proxy looks only at their first bytes), so large
//! rows and `COPY` data are never held in memory.

use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ring::rand::SecureRandom as _;
use ring::{digest, hmac, pbkdf2};
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter,
    ReadHalf, WriteHalf,
};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::bindings::{Binding, Served, Startup};

/// Server connections per environment, binding and role.
pub const POOL_SIZE: usize = 10;
/// How long a client waits for a server connection before `53300`.
const WAIT: Duration = if cfg!(test) {
    Duration::from_millis(500)
} else {
    Duration::from_secs(10)
};
/// Idle server connections are closed after this.
const IDLE: Duration = Duration::from_mins(5);
/// Time to reach and authenticate at the server.
const CONNECT: Duration = Duration::from_secs(10);
/// Time for a client to authenticate.
const AUTHENTICATE: Duration = Duration::from_secs(30);
/// Messages read whole (startup and authentication); everything later is streamed.
const MAX_SMALL: usize = 64 << 10;
/// Bytes of a message the proxy looks at.
const PREFIX: usize = 256;
const PROTOCOL: u32 = 196_608;
const ITERATIONS: u32 = 4096;
const SCRAM: &str = "SCRAM-SHA-256";

type Upstream = tokio_rustls::client::TlsStream<TcpStream>;

/// A server connection, authenticated as the pool's role.
struct Server {
    reader: BufReader<ReadHalf<Upstream>>,
    writer: WriteHalf<Upstream>,
    /// The server's process id and secret key (for cancel requests).
    key: (u32, u32),
    used: Instant,
}

/// The client's verifier of a role's password (SCRAM-SHA-256): salt, stored key, server key.
struct Verifier {
    salt: [u8; 16],
    stored: [u8; 32],
    server: [u8; 32],
}

impl Verifier {
    fn new(password: &str) -> Self {
        let mut salt = [0u8; 16];
        let _ = ring::rand::SystemRandom::new().fill(&mut salt);
        let salted = salted_password(password, &salt, ITERATIONS);
        let client = hmac_sha256(&salted, b"Client Key");
        Self {
            salt,
            stored: sha256(&client),
            server: hmac_sha256(&salted, b"Server Key"),
        }
    }
}

/// The server connections of one environment, binding and role.
struct Pool {
    gateway: String,
    env: Arc<Served>,
    name: String,
    database: String,
    user: String,
    password: String,
    verifier: Verifier,
    permits: Arc<Semaphore>,
    wait: Duration,
    idle: Mutex<Vec<Server>>,
    /// `ParameterStatus` bodies of the server, sent to every client.
    parameters: Mutex<Vec<Vec<u8>>>,
}

static POOLS: LazyLock<Mutex<HashMap<String, Arc<Pool>>>> = LazyLock::new(Mutex::default);
/// Cancel keys handed to clients → the server connection the client holds, if any.
static CANCELS: LazyLock<Mutex<HashMap<(u32, u32), CancelTarget>>> = LazyLock::new(Mutex::default);

struct CancelTarget {
    pool: Arc<Pool>,
    holding: Arc<Mutex<Option<(u32, u32)>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn pool(gateway: &str, env: &Arc<Served>, binding: &Binding, user: &str) -> Option<Arc<Pool>> {
    let password = if user == binding.user {
        &binding.password
    } else if user == binding.owner_user && !binding.owner_user.is_empty() {
        &binding.owner_password
    } else {
        return None;
    };
    // A new password or gateway is a new pool; the old one empties as its clients leave.
    let key = format!(
        "{}\u{0}{}\u{0}{user}\u{0}{}\u{0}{gateway}",
        env.id,
        binding.name,
        hex(&sha256(password.as_bytes()))
    );
    let mut pools = lock(&POOLS);
    Some(Arc::clone(pools.entry(key).or_insert_with(|| {
        Arc::new(Pool {
            gateway: gateway.to_owned(),
            env: Arc::clone(env),
            name: binding.name.clone(),
            database: binding.database.clone(),
            user: user.to_owned(),
            password: password.clone(),
            verifier: Verifier::new(password),
            permits: Arc::new(Semaphore::new(POOL_SIZE)),
            wait: WAIT,
            idle: Mutex::default(),
            parameters: Mutex::default(),
        })
    })))
}

/// Serves one client connection of a PostgreSQL binding.
///
/// # Errors
///
/// The connection failed (the client was told where it could be).
pub async fn serve<S>(
    stream: S,
    gateway: &str,
    env: &Arc<Served>,
    binding: &Binding,
    start: &Startup,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let user = start.user.clone().unwrap_or_default();
    let (reader, writer) = tokio::io::split(stream);
    let mut client = Client {
        reader: BufReader::new(Box::new(reader) as ClientRead),
        writer: BufWriter::new(Box::new(writer) as ClientWrite),
    };
    if start
        .database
        .as_deref()
        .is_some_and(|d| d != binding.database)
    {
        return client
            .fatal(
                "3D000",
                &format!("database {:?} does not exist", start.database),
            )
            .await;
    }
    let Some(pool) = pool(gateway, env, binding, &user) else {
        return client
            .fatal(
                "28000",
                &format!("role {user:?} is not a role of this binding"),
            )
            .await;
    };
    run(client, pool).await
}

/// Forwards a cancel request to the server connection the client holds.
pub async fn cancel(key: (u32, u32)) {
    let target = lock(&CANCELS)
        .get(&key)
        .map(|t| (Arc::clone(&t.pool), *lock(&t.holding)));
    let Some((pool, Some((pid, secret)))) = target else {
        return;
    };
    let Ok(mut upstream) = crate::bindings::connect(&pool.gateway, &pool.env, &pool.name).await
    else {
        return;
    };
    let mut message = Vec::with_capacity(16);
    message.extend_from_slice(&16u32.to_be_bytes());
    message.extend_from_slice(&80_877_102u32.to_be_bytes());
    message.extend_from_slice(&pid.to_be_bytes());
    message.extend_from_slice(&secret.to_be_bytes());
    let _ = upstream.write_all(&message).await;
    let _ = upstream.shutdown().await;
}

/// A client's halves: a TCP connection in the environment's network, or an isolate's socket
/// (opngw ADR-0121 §11).
type ClientRead = Box<dyn tokio::io::AsyncRead + Unpin + Send>;
type ClientWrite = Box<dyn tokio::io::AsyncWrite + Unpin + Send>;

struct Client {
    reader: BufReader<ClientRead>,
    writer: BufWriter<ClientWrite>,
}

impl Client {
    async fn send(&mut self, tag: u8, body: &[u8]) -> Result<(), String> {
        write_message(&mut self.writer, tag, body).await
    }

    async fn flush(&mut self) -> Result<(), String> {
        self.writer.flush().await.map_err(|e| e.to_string())
    }

    /// Ends the session with an error.
    async fn fatal(&mut self, code: &str, message: &str) -> Result<(), String> {
        self.send(b'E', &error_body("FATAL", code, message)).await?;
        self.flush().await?;
        Err(message.to_owned())
    }
}

async fn run(mut client: Client, pool: Arc<Pool>) -> Result<(), String> {
    match tokio::time::timeout(AUTHENTICATE, authenticate(&mut client, &pool)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return Err(error),
        Err(_) => return client.fatal("08006", "authentication timed out").await,
    }
    // The server's parameters, learned from a connection (made now if there is none yet).
    if lock(&pool.parameters).is_empty() {
        match pool.acquire().await {
            Ok(held) => pool.release(held, true),
            Err((code, message)) => return client.fatal(code, &message).await,
        }
    }
    let parameters = lock(&pool.parameters).clone();
    client.send(b'R', &0u32.to_be_bytes()).await?;
    for parameter in &parameters {
        client.send(b'S', parameter).await?;
    }
    let key = cancel_key();
    let holding = Arc::new(Mutex::new(None));
    lock(&CANCELS).insert(
        key,
        CancelTarget {
            pool: Arc::clone(&pool),
            holding: Arc::clone(&holding),
        },
    );
    let mut backend = Vec::with_capacity(8);
    backend.extend_from_slice(&key.0.to_be_bytes());
    backend.extend_from_slice(&key.1.to_be_bytes());
    client.send(b'K', &backend).await?;
    client.send(b'Z', b"I").await?;
    let result = transactions(&mut client, &pool, &holding).await;
    lock(&CANCELS).remove(&key);
    result
}

/// Hands out server connections transaction by transaction until the client leaves.
async fn transactions(
    client: &mut Client,
    pool: &Arc<Pool>,
    holding: &Mutex<Option<(u32, u32)>>,
) -> Result<(), String> {
    loop {
        client.flush().await?;
        // Idle: wait for the client's next message.
        let Some((tag, length)) = read_header(&mut client.reader).await? else {
            return Ok(());
        };
        if tag == b'X' {
            return Ok(());
        }
        let mut held = match pool.acquire().await {
            Ok(held) => held,
            Err((code, message)) => return client.fatal(code, &message).await,
        };
        *lock(holding) = Some(held.server.key);
        let mut state = Transaction::default();
        let first = forward(
            &mut client.reader,
            &mut held.server.writer,
            tag,
            length,
            &mut state,
            Direction::ToServer,
        )
        .await;
        let outcome = match first {
            Ok(()) => exchange(client, &mut held.server, &mut state).await,
            Err(e) => Err(e),
        };
        *lock(holding) = None;
        match outcome {
            // Back to the pool: the server is idle and nothing is outstanding.
            Ok(End::Idle) => pool.release(held, true),
            // The client left or keeps its session: the connection is not reused.
            Ok(End::ClientLeft) => {
                pool.release(held, false);
                return Ok(());
            }
            Err(error) => {
                pool.release(held, false);
                return Err(error);
            }
        }
    }
}

#[derive(Debug, Default)]
struct Transaction {
    /// `Query` and `Sync` messages sent whose `ReadyForQuery` has not come back.
    outstanding: u32,
    /// A named prepared statement: the session keeps its connection.
    pinned: bool,
    /// The last `ReadyForQuery` status.
    status: u8,
}

enum End {
    Idle,
    ClientLeft,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    ToServer,
    ToClient,
}

/// Passes messages both ways until the server is idle with nothing outstanding (and the session
/// is not pinned), or the client leaves.
async fn exchange(
    client: &mut Client,
    server: &mut Server,
    state: &mut Transaction,
) -> Result<End, String> {
    loop {
        if state.outstanding == 0 && state.status == b'I' && !state.pinned {
            return Ok(End::Idle);
        }
        // Whatever the server sent so far reaches the client before the proxy waits again.
        if server.reader.buffer().is_empty() {
            client.flush().await?;
        }
        let from_client = tokio::select! {
            ready = client.reader.fill_buf() => {
                // At the end of the stream the next read tells.
                ready.map_err(|e| e.to_string())?;
                true
            }
            ready = server.reader.fill_buf() => {
                if ready.map_err(|e| e.to_string())?.is_empty() {
                    return Err("the server closed the connection".into());
                }
                false
            }
        };
        if from_client {
            let Some((tag, length)) = read_header(&mut client.reader).await? else {
                return Ok(End::ClientLeft);
            };
            if tag == b'X' {
                return Ok(End::ClientLeft);
            }
            forward(
                &mut client.reader,
                &mut server.writer,
                tag,
                length,
                state,
                Direction::ToServer,
            )
            .await?;
        } else {
            let Some((tag, length)) = read_header(&mut server.reader).await? else {
                return Err("the server closed the connection".into());
            };
            forward(
                &mut server.reader,
                &mut client.writer,
                tag,
                length,
                state,
                Direction::ToClient,
            )
            .await?;
        }
    }
}

/// Reads a message header: type and body length; `None` at the end of the stream.
async fn read_header<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<(u8, usize)>, String> {
    let mut header = [0u8; 5];
    match reader.read_exact(&mut header[..1]).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.to_string()),
    }
    reader
        .read_exact(&mut header[1..])
        .await
        .map_err(|e| e.to_string())?;
    let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if length < 4 {
        return Err("invalid message length".into());
    }
    Ok(Some((header[0], length - 4)))
}

/// Passes one message on, looking at its first bytes.
async fn forward<R, W>(
    reader: &mut R,
    writer: &mut W,
    tag: u8,
    length: usize,
    state: &mut Transaction,
    direction: Direction,
) -> Result<(), String>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut prefix = vec![0u8; length.min(PREFIX)];
    reader
        .read_exact(&mut prefix)
        .await
        .map_err(|e| e.to_string())?;
    match direction {
        Direction::ToServer => match tag {
            b'Q' | b'S' => state.outstanding += 1,
            // Parse: a named statement outlives the transaction.
            b'P' if prefix.first().is_some_and(|b| *b != 0) => state.pinned = true,
            _ => {}
        },
        Direction::ToClient => {
            if tag == b'Z' {
                state.outstanding = state.outstanding.saturating_sub(1);
                state.status = prefix.first().copied().unwrap_or(b'I');
            }
        }
    }
    let mut head = Vec::with_capacity(5 + prefix.len());
    head.push(tag);
    head.extend_from_slice(&u32::try_from(length + 4).unwrap_or(u32::MAX).to_be_bytes());
    head.extend_from_slice(&prefix);
    writer.write_all(&head).await.map_err(|e| e.to_string())?;
    let rest = (length - prefix.len()) as u64;
    if rest > 0 {
        let copied = tokio::io::copy(&mut reader.take(rest), writer)
            .await
            .map_err(|e| e.to_string())?;
        if copied != rest {
            return Err("the connection broke off inside a message".into());
        }
    }
    if direction == Direction::ToServer {
        writer.flush().await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

async fn read_small<R: AsyncRead + Unpin>(reader: &mut R) -> Result<(u8, Vec<u8>), String> {
    let (tag, length) = read_header(reader).await?.ok_or("the connection closed")?;
    if length > MAX_SMALL {
        return Err("message too large".into());
    }
    let mut body = vec![0u8; length];
    reader
        .read_exact(&mut body)
        .await
        .map_err(|e| e.to_string())?;
    Ok((tag, body))
}

async fn write_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    tag: u8,
    body: &[u8],
) -> Result<(), String> {
    let mut message = Vec::with_capacity(5 + body.len());
    message.push(tag);
    message.extend_from_slice(
        &u32::try_from(body.len() + 4)
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    message.extend_from_slice(body);
    writer.write_all(&message).await.map_err(|e| e.to_string())
}

fn error_body(severity: &str, code: &str, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for (field, value) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', code),
        (b'M', message),
    ] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    body
}

/// `C` and `M` of an `ErrorResponse`.
fn error_fields(body: &[u8]) -> (String, String) {
    let mut code = String::new();
    let mut message = String::new();
    for field in body.split(|b| *b == 0) {
        match field.split_first() {
            Some((b'C', value)) => code = String::from_utf8_lossy(value).into_owned(),
            Some((b'M', value)) => message = String::from_utf8_lossy(value).into_owned(),
            _ => {}
        }
    }
    (code, message)
}

/// Checks the client's password with SCRAM-SHA-256.
async fn authenticate(client: &mut Client, pool: &Pool) -> Result<(), String> {
    let mut mechanisms = 10u32.to_be_bytes().to_vec();
    mechanisms.extend_from_slice(SCRAM.as_bytes());
    mechanisms.extend_from_slice(&[0, 0]);
    client.send(b'R', &mechanisms).await?;
    client.flush().await?;
    let (tag, body) = read_small(&mut client.reader).await?;
    let first = (tag == b'p')
        .then(|| initial_response(&body))
        .flatten()
        .ok_or("expected a SCRAM-SHA-256 initial response")?;
    let Some(exchange) = ServerExchange::start(&first, &pool.verifier) else {
        return client
            .fatal("28000", "unsupported SCRAM message (no channel binding)")
            .await;
    };
    let mut continued = 11u32.to_be_bytes().to_vec();
    continued.extend_from_slice(exchange.server_first.as_bytes());
    client.send(b'R', &continued).await?;
    client.flush().await?;
    let (tag, body) = read_small(&mut client.reader).await?;
    let final_message = String::from_utf8(body).map_err(|_| "invalid SCRAM message")?;
    match (tag == b'p')
        .then(|| exchange.finish(&final_message, &pool.verifier))
        .flatten()
    {
        Some(signature) => {
            let mut done = 12u32.to_be_bytes().to_vec();
            done.extend_from_slice(format!("v={signature}").as_bytes());
            client.send(b'R', &done).await
        }
        None => {
            client
                .fatal(
                    "28P01",
                    &format!("password authentication failed for user \"{}\"", pool.user),
                )
                .await
        }
    }
}

/// The client-first message of a `SASLInitialResponse` for SCRAM-SHA-256.
fn initial_response(body: &[u8]) -> Option<String> {
    let end = body.iter().position(|b| *b == 0)?;
    if &body[..end] != SCRAM.as_bytes() {
        return None;
    }
    let rest = body.get(end + 5..)?;
    String::from_utf8(rest.to_vec()).ok()
}

/// The server's side of one SCRAM-SHA-256 exchange (RFC 5802, RFC 7677).
struct ServerExchange {
    client_first_bare: String,
    server_first: String,
    nonce: String,
}

impl ServerExchange {
    fn start(client_first: &str, verifier: &Verifier) -> Option<Self> {
        Self::start_with(client_first, verifier, &random_nonce())
    }

    fn start_with(client_first: &str, verifier: &Verifier, server_nonce: &str) -> Option<Self> {
        // GS2 header: no channel binding ("n") or supported but not used ("y").
        let rest = client_first
            .strip_prefix("n,")
            .or_else(|| client_first.strip_prefix("y,"))?;
        let (_, bare) = rest.split_once(',')?;
        let client_nonce = bare
            .split(',')
            .find_map(|a| a.strip_prefix("r="))
            .filter(|n| !n.is_empty())?;
        let nonce = format!("{client_nonce}{server_nonce}");
        let server_first = format!(
            "r={nonce},s={},i={ITERATIONS}",
            BASE64.encode(verifier.salt)
        );
        Some(Self {
            client_first_bare: bare.to_owned(),
            server_first,
            nonce,
        })
    }

    /// Checks the client's proof; returns the server signature (base64).
    fn finish(&self, client_final: &str, verifier: &Verifier) -> Option<String> {
        let (without_proof, proof) = client_final.rsplit_once(",p=")?;
        let nonce = without_proof
            .split(',')
            .find_map(|a| a.strip_prefix("r="))?;
        if nonce != self.nonce {
            return None;
        }
        let proof = BASE64.decode(proof).ok()?;
        let message = format!(
            "{},{},{without_proof}",
            self.client_first_bare, self.server_first
        );
        let signature = hmac_sha256(&verifier.stored, message.as_bytes());
        if proof.len() != 32 {
            return None;
        }
        let client_key: Vec<u8> = proof.iter().zip(signature).map(|(p, s)| p ^ s).collect();
        if !same(&sha256(&client_key), &verifier.stored) {
            return None;
        }
        Some(BASE64.encode(hmac_sha256(&verifier.server, message.as_bytes())))
    }
}

/// A server connection taken from the pool, with the permit it counts against.
struct Held {
    server: Server,
    _permit: OwnedSemaphorePermit,
}

impl Pool {
    /// A server connection: an idle one or a new one, waiting for a free slot.
    async fn acquire(self: &Arc<Self>) -> Result<Held, (&'static str, String)> {
        let permit = tokio::time::timeout(self.wait, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| {
                (
                    "53300",
                    format!(
                        "all {POOL_SIZE} connections of the binding {} are busy",
                        self.name
                    ),
                )
            })?
            .map_err(|_| ("08006", "the pool is closed".to_owned()))?;
        loop {
            let candidate = lock(&self.idle).pop();
            let Some(mut server) = candidate else { break };
            // Closed by the server meanwhile, or older than the idle limit.
            let stale = server.used.elapsed() > IDLE
                || !server.reader.buffer().is_empty()
                || tokio::time::timeout(Duration::ZERO, server.reader.fill_buf())
                    .await
                    .is_ok();
            if !stale {
                return Ok(Held {
                    server,
                    _permit: permit,
                });
            }
        }
        match tokio::time::timeout(CONNECT, self.connect()).await {
            Ok(Ok(server)) => Ok(Held {
                server,
                _permit: permit,
            }),
            Ok(Err(error)) => {
                tracing::warn!(
                    environment = self.env.id,
                    binding = self.name,
                    error,
                    "no server connection"
                );
                Err(("08006", format!("the database is not reachable: {error}")))
            }
            Err(_) => Err(("08006", "the database did not answer in time".to_owned())),
        }
    }

    fn release(&self, mut held: Held, reuse: bool) {
        if reuse {
            held.server.used = Instant::now();
            lock(&self.idle).push(held.server);
        }
    }

    /// A new server connection, authenticated as the pool's role.
    async fn connect(&self) -> Result<Server, String> {
        let tls = crate::bindings::connect(&self.gateway, &self.env, &self.name).await?;
        let (reader, mut writer) = tokio::io::split(tls);
        let mut reader = BufReader::new(reader);
        let mut startup = PROTOCOL.to_be_bytes().to_vec();
        for (key, value) in [
            ("user", self.user.as_str()),
            ("database", self.database.as_str()),
            ("application_name", "opngw-bindings"),
            ("client_encoding", "UTF8"),
        ] {
            startup.extend_from_slice(key.as_bytes());
            startup.push(0);
            startup.extend_from_slice(value.as_bytes());
            startup.push(0);
        }
        startup.push(0);
        let mut message = u32::try_from(startup.len() + 4)
            .unwrap_or(u32::MAX)
            .to_be_bytes()
            .to_vec();
        message.extend_from_slice(&startup);
        writer
            .write_all(&message)
            .await
            .map_err(|e| e.to_string())?;
        let mut scram: Option<ClientExchange> = None;
        let mut parameters = Vec::new();
        let mut key = (0, 0);
        loop {
            let (tag, body) = read_small(&mut reader).await?;
            match tag {
                b'R' => {
                    let code = body
                        .get(..4)
                        .map_or(u32::MAX, |c| u32::from_be_bytes([c[0], c[1], c[2], c[3]]));
                    match code {
                        0 => {}
                        3 => {
                            let mut password = self.password.as_bytes().to_vec();
                            password.push(0);
                            write_message(&mut writer, b'p', &password).await?;
                        }
                        10 => {
                            let exchange = ClientExchange::new(&random_nonce());
                            let first = exchange.client_first();
                            let mut response = SCRAM.as_bytes().to_vec();
                            response.push(0);
                            response.extend_from_slice(
                                &u32::try_from(first.len()).unwrap_or(0).to_be_bytes(),
                            );
                            response.extend_from_slice(first.as_bytes());
                            write_message(&mut writer, b'p', &response).await?;
                            scram = Some(exchange);
                        }
                        11 => {
                            let exchange = scram.as_mut().ok_or("unexpected SCRAM message")?;
                            let server_first = String::from_utf8_lossy(&body[4..]).into_owned();
                            let final_message = exchange
                                .client_final(&server_first, &self.password)
                                .ok_or("invalid SCRAM challenge")?;
                            write_message(&mut writer, b'p', final_message.as_bytes()).await?;
                        }
                        12 => {
                            let exchange = scram.as_ref().ok_or("unexpected SCRAM message")?;
                            let server_final = String::from_utf8_lossy(&body[4..]).into_owned();
                            if !exchange.verify(&server_final) {
                                return Err("the server's SCRAM signature is wrong".into());
                            }
                        }
                        other => return Err(format!("unsupported authentication {other}")),
                    }
                    writer.flush().await.map_err(|e| e.to_string())?;
                }
                b'S' => parameters.push(body),
                b'K' if body.len() >= 8 => {
                    key = (
                        u32::from_be_bytes([body[0], body[1], body[2], body[3]]),
                        u32::from_be_bytes([body[4], body[5], body[6], body[7]]),
                    );
                }
                b'Z' => break,
                b'E' => {
                    let (code, message) = error_fields(&body);
                    return Err(format!("{message} ({code})"));
                }
                // Notices and anything else before the server is ready.
                _ => {}
            }
        }
        if !parameters.is_empty() {
            *lock(&self.parameters) = parameters;
        }
        Ok(Server {
            reader,
            writer,
            key,
            used: Instant::now(),
        })
    }
}

/// The client's side of one SCRAM-SHA-256 exchange.
struct ClientExchange {
    nonce: String,
    auth_message: String,
    server_signature: [u8; 32],
}

impl ClientExchange {
    fn new(nonce: &str) -> Self {
        Self {
            nonce: nonce.to_owned(),
            auth_message: String::new(),
            server_signature: [0; 32],
        }
    }

    fn client_first_bare(&self) -> String {
        format!("n=,r={}", self.nonce)
    }

    fn client_first(&self) -> String {
        format!("n,,{}", self.client_first_bare())
    }

    fn client_final(&mut self, server_first: &str, password: &str) -> Option<String> {
        let mut nonce = None;
        let mut salt = None;
        let mut iterations = None;
        for attribute in server_first.split(',') {
            match attribute.split_at_checked(2) {
                Some(("r=", v)) => nonce = Some(v),
                Some(("s=", v)) => salt = BASE64.decode(v).ok(),
                Some(("i=", v)) => iterations = v.parse::<u32>().ok(),
                _ => {}
            }
        }
        let nonce = nonce.filter(|n| n.starts_with(&self.nonce))?;
        let salted = salted_password(password, &salt?, iterations.filter(|i| *i > 0)?);
        let without_proof = format!("c=biws,r={nonce}");
        self.auth_message = format!(
            "{},{server_first},{without_proof}",
            self.client_first_bare()
        );
        let client_key = hmac_sha256(&salted, b"Client Key");
        let signature = hmac_sha256(&sha256(&client_key), self.auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature)
            .map(|(k, s)| k ^ s)
            .collect();
        self.server_signature = hmac_sha256(
            &hmac_sha256(&salted, b"Server Key"),
            self.auth_message.as_bytes(),
        );
        Some(format!("{without_proof},p={}", BASE64.encode(proof)))
    }

    fn verify(&self, server_final: &str) -> bool {
        server_final
            .strip_prefix("v=")
            .and_then(|v| BASE64.decode(v.trim_end_matches('\0')).ok())
            .is_some_and(|v| same(&v, &self.server_signature))
    }
}

fn salted_password(password: &str, salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut out = [0u8; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(iterations).unwrap_or(NonZeroU32::MIN),
        salt,
        password.as_bytes(),
        &mut out,
    );
    out
}

/// Equal bytes, compared in constant time.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), message);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(digest::digest(&digest::SHA256, data).as_ref());
    out
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn random_nonce() -> String {
    let mut bytes = [0u8; 18];
    let _ = ring::rand::SystemRandom::new().fill(&mut bytes);
    BASE64.encode(bytes)
}

fn cancel_key() -> (u32, u32) {
    let mut bytes = [0u8; 8];
    let _ = ring::rand::SystemRandom::new().fill(&mut bytes);
    (
        u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
        u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
    )
}

#[cfg(test)]
mod e2e;

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677, section 3.
    #[test]
    fn scram_matches_the_rfc_example() {
        let mut client = ClientExchange::new("rOprNGfwEbeRWgbNEkqO");
        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        // The RFC's client-first carries the user name "user"; the proxy sends an empty one, as
        // libpq does, so only the shape and the server side are compared with the RFC here.
        assert_eq!(client.client_first(), "n,,n=,r=rOprNGfwEbeRWgbNEkqO");
        let salt = BASE64
            .decode("W22ZaJ0SNY7soEsUEjb6gQ==")
            .unwrap_or_default();
        let salted = salted_password("pencil", &salt, 4096);
        let verifier = Verifier {
            salt: salt.clone().try_into().unwrap_or([0; 16]),
            stored: sha256(&hmac_sha256(&salted, b"Client Key")),
            server: hmac_sha256(&salted, b"Server Key"),
        };
        let exchange = ServerExchange::start_with(
            "n,,n=user,r=rOprNGfwEbeRWgbNEkqO",
            &verifier,
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .unwrap_or_else(|| panic!());
        assert_eq!(exchange.server_first, server_first);
        let signature = exchange.finish(
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
            &verifier,
        );
        assert_eq!(
            signature.as_deref(),
            Some("6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
        );
        // A wrong proof fails.
        assert!(
            exchange
                .finish(
                    "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=AAAAZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
                    &verifier,
                )
                .is_none()
        );
        // Our client against our server, with the RFC's salt and iterations.
        let final_message = client
            .client_final(server_first, "pencil")
            .unwrap_or_default();
        let ours = ServerExchange::start_with(
            &client.client_first(),
            &verifier,
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .unwrap_or_else(|| panic!());
        let signature = ours.finish(&final_message, &verifier).unwrap_or_default();
        assert!(client.verify(&format!("v={signature}")));
        assert!(!client.verify("v=AAAA"));
        // Channel binding is not offered.
        assert!(ServerExchange::start("p=tls-server-end-point,,n=,r=x", &verifier).is_none());
    }

    #[test]
    fn errors_are_encoded_and_read() {
        let body = error_body("FATAL", "53300", "busy");
        assert_eq!(error_fields(&body), ("53300".to_owned(), "busy".to_owned()));
    }
}
