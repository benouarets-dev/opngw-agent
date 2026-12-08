//! Durable Objects through the bindings proxy (opngw ADR-0121): the client's routes
//! `/v1/objects/{namespace}/{id}/…`, one queue per object for the class hosts of container
//! components, the `WebSocket`s those objects hold (hibernation), and their alarms.
//!
//! - **Class hosts** (`runtime: container`): the proxy delivers one event at a time per object
//!   (`fetch`, RPC call, alarm, WebSocket message/close/error) to the component's class host in the
//!   environment's network, as `POST /.opngw/v1/objects/{class}/{id}/{event}` with the
//!   environment's invocation token. A call whose object chain already holds the object is
//!   delivered at once (re-entry, A → B → A). Every answer carries the object's alarm, which the
//!   proxy fires as an event of the same queue.
//! - **Isolate classes** (`runtime: isolate`): workerd keeps its own single instance; the proxy
//!   passes the call over its mutual-TLS connection through the gateways (like a service binding)
//!   to the isolate that defines the class, whose entry module calls the object.

use std::collections::{BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, UPGRADE};
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, frame::coding::CloseCode};

use super::{Body, BoxError, Caller, Failure, empty, full, json_response};
use crate::bindings::{Binding, Served};

/// Header of the object chain (`<unique key>/<id>`, comma-separated, outermost first).
const CHAIN: &str = "x-opngw-object-chain";
/// Header of the name an id was made from (percent-encoded UTF-8).
const NAME: &str = "x-opngw-object-name";
const NAMESPACE: &str = "x-opngw-object-namespace";
const URL: &str = "x-opngw-object-url";
const AUTHORIZATION_MOVED: &str = "x-opngw-object-authorization";
const BINDING: &str = "x-opngw-object-binding";
const ALARM: &str = "x-opngw-alarm";
const WEBSOCKET_ID: &str = "x-opngw-websocket-id";
const WEBSOCKET_ACCEPT: &str = "x-opngw-websocket-accept";
/// Events waiting for one object before new ones are refused (`503 overloaded`).
const MAX_WAITING: usize = 1000;
/// Sockets one object may hold (Cloudflare's limit).
const MAX_SOCKETS: usize = 32_768;
/// Largest WebSocket message, and largest serialized attachment.
const MAX_MESSAGE: usize = 1 << 20;
const MAX_ATTACHMENT: usize = 2048;
const MAX_TAGS: usize = 10;
const MAX_TAG: usize = 256;
const CONNECT: Duration = Duration::from_secs(5);
/// A throwing `alarm()` is tried again after 2, 4, 8, … seconds, at most this often.
const ALARM_RETRIES: u32 = 6;
/// An alarm whose host cannot be reached is tried again this often, this many times.
const ALARM_UNREACHABLE: Duration = Duration::from_secs(5);
const ALARM_UNREACHABLE_TRIES: u32 = 120;
/// A new class host's alarm list is asked for this often until it answers.
const ALARMS_RETRY: Duration = Duration::from_secs(2);
const ALARMS_TRIES: u32 = 60;
/// How long an event waits for a class host that starts, or sleeps and is asked for (the cold
/// start of its runtime, opngw ADR-0121 §2).
const HOST_WAIT: Duration = Duration::from_secs(30);
/// A sleeping class host is asked for again this often while an event waits.
const WAKE_AGAIN: Duration = Duration::from_secs(2);

/// Objects with queued events, held sockets or alarms, by `<environment>|<unique key>|<id>`.
static OBJECTS: LazyLock<Mutex<HashMap<String, Arc<Slot>>>> = LazyLock::new(Default::default);
/// Class hosts whose alarm list was loaded (`<environment>|<component>|<address>`), and the
/// environments as last loaded.
static HOSTS: LazyLock<Mutex<Hosts>> = LazyLock::new(Default::default);

/// Class hosts seen at their address, and the environments by id.
type Hosts = (BTreeSet<String>, HashMap<String, Arc<Served>>);

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One object's queue, sockets and alarm.
#[derive(Debug, Default)]
struct Slot {
    gate: Arc<tokio::sync::Mutex<()>>,
    waiting: AtomicUsize,
    sockets: Mutex<HashMap<String, Socket>>,
    /// `(request, response)` answered by the proxy without an event.
    auto_response: Mutex<Option<(String, String)>>,
    /// The scheduled alarm (unix ms) and the task that fires it.
    alarm: Mutex<Option<(i64, tokio::task::JoinHandle<()>)>>,
}

#[derive(Debug)]
struct Socket {
    tags: Vec<String>,
    attachment: Value,
    /// Unix ms of the last auto-response.
    auto_at: Option<i64>,
    send: mpsc::UnboundedSender<Message>,
}

impl Slot {
    fn idle(&self) -> bool {
        self.waiting.load(Ordering::SeqCst) == 0
            && lock(&self.sockets).is_empty()
            && lock(&self.alarm).is_none()
            && lock(&self.auto_response).is_none()
    }
}

fn slot(key: &str) -> Arc<Slot> {
    Arc::clone(lock(&OBJECTS).entry(key.to_owned()).or_default())
}

/// Drops an object's slot when nothing holds it any more.
fn forget(key: &str) {
    let mut objects = lock(&OBJECTS);
    if objects
        .get(key)
        .is_some_and(|s| Arc::strong_count(s) == 1 && s.idle())
    {
        objects.remove(key);
    }
}

/// Where one object lives and how events reach it.
#[derive(Debug, Clone)]
struct Target {
    env: String,
    binding: String,
    class: String,
    unique_key: String,
    id: String,
    /// The class host's address (`ip:port`) in the environment's network.
    address: String,
    token: String,
}

impl Target {
    fn key(&self) -> String {
        format!("{}|{}|{}", self.env, self.unique_key, self.id)
    }

    fn chain_entry(&self) -> String {
        format!("{}/{}", self.unique_key, self.id)
    }
}

/// Whether `id` is 64 lowercase hex digits whose second half is the namespace's mark of its first
/// half (ids made by name and unique ids alike, as workerd makes them).
pub(crate) fn valid_id(unique_key: &str, id: &str) -> bool {
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return false;
    }
    let Some(bytes) = (0..32)
        .map(|i| u8::from_str_radix(&id[i * 2..i * 2 + 2], 16).ok())
        .collect::<Option<Vec<u8>>>()
    else {
        return false;
    };
    let digest = ring::digest::digest(&ring::digest::SHA256, unique_key.as_bytes());
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, digest.as_ref());
    let mark = ring::hmac::sign(&key, &bytes[..16]);
    mark.as_ref()[..16]
        .iter()
        .zip(&bytes[16..])
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
}

/// `idFromName` as workerd computes it (opngw ADR-0121, Context).
#[cfg(test)]
pub(crate) fn id_from_name(unique_key: &str, name: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, unique_key.as_bytes());
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, digest.as_ref());
    let first = ring::hmac::sign(&key, name.as_bytes());
    let second = ring::hmac::sign(&key, &first.as_ref()[..16]);
    let mut out = String::with_capacity(64);
    for b in first.as_ref()[..16].iter().chain(&second.as_ref()[..16]) {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn overloaded() -> Failure {
    Failure::new(
        503,
        "overloaded",
        "too many requests are waiting for this object",
    )
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

/// `ANY /v1/objects/{namespace}/{rest}` of the binding `namespace`.
pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let (id, rest) = rest.split_once('/').unwrap_or((rest, ""));
    if binding.unique_key.is_empty() || binding.class_name.is_empty() {
        return Err(Failure::unavailable(
            "the namespace has no class; redeploy the environment",
        ));
    }
    if !valid_id(&binding.unique_key, id) {
        return Err(Failure::invalid(
            "the id is not an id of this namespace (64 hex digits)",
        ));
    }
    let (call, tail) = rest.split_once('/').unwrap_or((rest, ""));
    match (call, binding.runtime.as_str()) {
        ("fetch" | "rpc", "isolate") => isolate(request, caller, binding, id, call, tail).await,
        ("fetch" | "rpc", _) => {
            let target = container(caller, binding, id).await?;
            if call == "fetch" {
                fetch(request, &target, tail).await
            } else if request.method() == Method::POST && !tail.is_empty() && !tail.contains('/') {
                rpc(request, &target, tail).await
            } else if request.method() == Method::POST {
                Err(super::unknown())
            } else {
                Err(super::method_not_allowed("POST"))
            }
        }
        ("websockets", _) => websockets(request, caller, binding, id, tail).await,
        ("auto-response", _) => auto_response(request, caller, binding, id).await,
        _ => Err(super::unknown()),
    }
}

/// The class host of a container namespace.
async fn container(caller: &Caller, binding: &Binding, id: &str) -> Result<Target, Failure> {
    let address = awake_address(&caller.env, &binding.component)
        .await
        .map_err(Failure::unavailable)?;
    Ok(Target {
        env: caller.env.id.clone(),
        binding: binding.name.clone(),
        class: binding.class_name.clone(),
        unique_key: binding.unique_key.clone(),
        id: id.to_owned(),
        address,
        token: binding.token.clone(),
    })
}

/// The address of `component`'s class host in `env`, as last configured: at once when it runs;
/// when it starts or sleeps, once it runs (the runner is asked for a sleeping one), within
/// [`HOST_WAIT`]. Events for a running class host of a sleeping environment are its activity.
async fn awake_address(env: &Arc<Served>, component: &str) -> Result<String, String> {
    let deadline = tokio::time::Instant::now() + HOST_WAIT;
    let mut asked: Option<std::time::Instant> = None;
    loop {
        let host = {
            let hosts = lock(&HOSTS);
            let served = hosts.1.get(&env.id).unwrap_or(env);
            served
                .object_hosts
                .iter()
                .find(|h| h.component == component)
                .cloned()
        };
        let Some(host) = host else {
            return Err(format!("the class host of {component} is not running"));
        };
        if !host.address.is_empty() {
            if host.asleep {
                crate::classhosts::wake(&env.id, component, true);
            }
            return Ok(host.address);
        }
        if host.asleep && asked.is_none_or(|at| at.elapsed() >= WAKE_AGAIN) {
            crate::classhosts::wake(&env.id, component, false);
            asked = Some(std::time::Instant::now());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "the class host of {component} did not start within {} s",
                HOST_WAIT.as_secs()
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Connects to the target's class host. When nothing answers at its address (it stopped, or it
/// starts again or moved while the proxy's configuration lags behind the runner), follows the
/// configuration (asking for a sleeping one) until it answers, within [`HOST_WAIT`].
async fn connect(target: &Target) -> Result<(tokio::net::TcpStream, Target), Failure> {
    let deadline = tokio::time::Instant::now() + HOST_WAIT;
    let mut current = target.clone();
    loop {
        match tokio::time::timeout(CONNECT, tokio::net::TcpStream::connect(&current.address)).await
        {
            Ok(Ok(stream)) => return Ok((stream, current)),
            Ok(Err(_)) if tokio::time::Instant::now() < deadline => {}
            Ok(Err(_)) => return Err(Failure::unavailable("the class host is not reachable")),
            Err(_) => return Err(Failure::unavailable("the class host did not answer")),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        if let Some(next) = awake_target(&current).await {
            current = next;
        }
    }
}

/// The target with its class host awake (started for the event if it slept), as
/// [`awake_address`] finds it; `None` if the environment or its class host is gone.
async fn awake_target(target: &Target) -> Option<Target> {
    let (env, binding) = {
        let hosts = lock(&HOSTS);
        let env = Arc::clone(hosts.1.get(&target.env)?);
        let binding = env
            .bindings
            .iter()
            .find(|b| b.unique_key == target.unique_key)?
            .clone();
        (env, binding)
    };
    let address = awake_address(&env, &binding.component).await.ok()?;
    Some(Target {
        address,
        token: binding.token,
        ..target.clone()
    })
}

/// Holds an object's queue for one event, unless the chain already holds the object.
struct Turn {
    _slot: Arc<Slot>,
    key: String,
    _guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for Turn {
    fn drop(&mut self) {
        // The guard and the slot drop after this; the slot goes once idle.
        let key = std::mem::take(&mut self.key);
        tokio::spawn(async move { forget(&key) });
    }
}

async fn turn(target: &Target, chain: &str) -> Result<Turn, Failure> {
    let key = target.key();
    let slot = slot(&key);
    let entry = target.chain_entry();
    if chain.split(',').any(|c| c.trim() == entry) {
        return Ok(Turn {
            _slot: slot,
            key,
            _guard: None,
        });
    }
    if slot.waiting.fetch_add(1, Ordering::SeqCst) >= MAX_WAITING {
        slot.waiting.fetch_sub(1, Ordering::SeqCst);
        return Err(overloaded());
    }
    let guard = Arc::clone(&slot.gate).lock_owned().await;
    slot.waiting.fetch_sub(1, Ordering::SeqCst);
    Ok(Turn {
        _slot: slot,
        key,
        _guard: Some(guard),
    })
}

fn chain_with(chain: &str, target: &Target) -> String {
    let entry = target.chain_entry();
    if chain.trim().is_empty() {
        entry
    } else {
        format!("{chain},{entry}")
    }
}

/// Sends one event to the class host and returns its answer (the event ends with its head).
async fn deliver(
    target: &Target,
    event: &str,
    mut request: Request<Body>,
    name: Option<&str>,
    chain: &str,
) -> Result<Response<Incoming>, Failure> {
    let path = format!("/.opngw/v1/objects/{}/{}/{event}", target.class, target.id);
    *request.uri_mut() = path
        .parse()
        .map_err(|_| Failure::invalid("invalid event"))?;
    *request.version_mut() = hyper::Version::HTTP_11;
    let (stream, current) = connect(target).await?;
    let target = &current;
    let headers = request.headers_mut();
    let value = |text: &str| {
        hyper::header::HeaderValue::from_str(text)
            .map_err(|_| Failure::invalid("a header value is not valid"))
    };
    headers.insert(HOST, value(&target.address)?);
    headers.insert(AUTHORIZATION, value(&format!("Bearer {}", target.token))?);
    headers.insert(NAMESPACE, value(&target.unique_key)?);
    headers.insert(CHAIN, value(&chain_with(chain, target))?);
    headers.remove(NAME);
    if let Some(name) = name {
        headers.insert(NAME, value(name)?);
    }
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| Failure::unavailable(e.to_string()))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let response = sender
        .send_request(request)
        .await
        .map_err(|_| Failure::unavailable("the class host closed the connection"))?;
    if let Some(alarm) = header(response.headers(), ALARM) {
        set_alarm(target, &alarm);
    }
    Ok(response)
}

/// Headers of the caller that are not the object's.
fn clean(headers: &mut HeaderMap) {
    for name in [
        CHAIN,
        NAMESPACE,
        URL,
        AUTHORIZATION_MOVED,
        BINDING,
        WEBSOCKET_ID,
        WEBSOCKET_ACCEPT,
        ALARM,
    ] {
        headers.remove(name);
    }
}

fn answer(response: Response<Incoming>) -> Response<Body> {
    let (mut parts, body) = response.into_parts();
    parts.headers.remove(ALARM);
    parts.headers.remove(WEBSOCKET_ACCEPT);
    for name in ["connection", "keep-alive", "transfer-encoding", "upgrade"] {
        parts.headers.remove(name);
    }
    Response::from_parts(parts, body.map_err(BoxError::from).boxed())
}

/// The URL the object's `fetch` sees: `http://<binding>/<rest>?<query>`.
fn object_url(binding: &str, rest: &str, query: Option<&str>) -> String {
    let mut url = format!("http://{binding}/{rest}");
    if let Some(query) = query {
        url.push('?');
        url.push_str(query);
    }
    url
}

/// The URL the caller's request had (`x-opngw-object-url`, an absolute `http(s)` URL), which the
/// object sees as Workers' `stub.fetch(request)` passes it.
fn caller_url(headers: &HeaderMap) -> Option<String> {
    header(headers, URL)
        .filter(|u| url::Url::parse(u).is_ok_and(|p| matches!(p.scheme(), "http" | "https")))
}

fn is_upgrade(headers: &HeaderMap) -> bool {
    headers
        .get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// `ANY …/{id}/fetch/{rest}`: the object's `fetch`; a WebSocket upgrade the object accepts is
/// held here.
async fn fetch(
    mut request: Request<Incoming>,
    target: &Target,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let chain = header(request.headers(), CHAIN).unwrap_or_default();
    let name = header(request.headers(), NAME);
    let url = caller_url(request.headers())
        .unwrap_or_else(|| object_url(&target.binding, rest, request.uri().query()));
    let upgrade = is_upgrade(request.headers()).then(|| hyper::upgrade::on(&mut request));
    let (mut parts, body) = request.into_parts();
    clean(&mut parts.headers);
    if let Some(authorization) = parts.headers.remove(AUTHORIZATION) {
        parts.headers.insert(AUTHORIZATION_MOVED, authorization);
    }
    for name in [
        "connection",
        "keep-alive",
        "te",
        "trailer",
        "proxy-connection",
    ] {
        parts.headers.remove(name);
    }
    parts.headers.insert(
        URL,
        url.parse()
            .map_err(|_| Failure::invalid("the path is not valid"))?,
    );
    let socket = if upgrade.is_some() {
        let id = random_hex();
        parts.headers.insert(
            WEBSOCKET_ID,
            id.parse().map_err(|_| Failure::invalid("socket id"))?,
        );
        let outgoing = reserve(target, &id)?;
        Some((id, outgoing))
    } else {
        None
    };
    let key = header(&parts.headers, "sec-websocket-key");
    let body: Body = if upgrade.is_some() {
        empty()
    } else {
        body.map_err(BoxError::from).boxed()
    };
    let request = Request::from_parts(parts, body);
    let turn = turn(target, &chain).await;
    let delivered = match turn {
        Ok(turn) => {
            let response = deliver(target, "fetch", request, name.as_deref(), &chain).await;
            drop(turn);
            response
        }
        Err(failure) => Err(failure),
    };
    let response = match delivered {
        Ok(response) => response,
        Err(failure) => {
            if let Some((id, _)) = &socket {
                release(target, id);
            }
            return Err(failure);
        }
    };
    let accepted = header(response.headers(), WEBSOCKET_ACCEPT);
    match (upgrade, socket, accepted, key) {
        (Some(upgrade), Some((id, outgoing)), Some(accepted), Some(key))
            if response.status() == StatusCode::OK =>
        {
            let accepted: Value = serde_json::from_str(&accepted).unwrap_or_else(|_| json!({}));
            hold(target.clone(), id, &accepted, upgrade, outgoing);
            Response::builder()
                .status(StatusCode::SWITCHING_PROTOCOLS)
                .header(CONNECTION, "upgrade")
                .header(UPGRADE, "websocket")
                .header(
                    "sec-websocket-accept",
                    tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes()),
                )
                .body(empty())
                .map_err(|e| Failure::unavailable(e.to_string()))
        }
        (_, socket, ..) => {
            if let Some((id, _)) = socket {
                release(target, &id);
            }
            Ok(answer(response))
        }
    }
}

/// `POST …/{id}/rpc/{method}`: `{"args"}` → `{"result"}` or `{"exception"}`.
async fn rpc(
    request: Request<Incoming>,
    target: &Target,
    method: &str,
) -> Result<Response<Body>, Failure> {
    if !method
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_' || b == b'$')
        || !method
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
    {
        return Err(Failure::invalid("not a method name"));
    }
    let chain = header(request.headers(), CHAIN).unwrap_or_default();
    let name = header(request.headers(), NAME);
    let (parts, body) = request.into_parts();
    let mut forwarded = Request::post("/")
        .body(body.map_err(BoxError::from).boxed())
        .map_err(|e| Failure::invalid(e.to_string()))?;
    if let Some(kind) = parts.headers.get(CONTENT_TYPE) {
        forwarded.headers_mut().insert(CONTENT_TYPE, kind.clone());
    }
    let turn = turn(target, &chain).await?;
    let response = deliver(
        target,
        &format!("rpc/{method}"),
        forwarded,
        name.as_deref(),
        &chain,
    )
    .await?;
    // The answer is small; reading it keeps the call inside the object's turn.
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .map_err(|_| Failure::unavailable("the class host's answer was cut off"))?
        .to_bytes();
    drop(turn);
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(full(bytes))
        .map_err(|e| Failure::unavailable(e.to_string()))
}

fn random_hex() -> String {
    let bytes: [u8; 16] = rand_bytes();
    let mut out = String::with_capacity(32);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn rand_bytes<const N: usize>() -> [u8; N] {
    use ring::rand::SecureRandom;
    let mut bytes = [0u8; N];
    let _ = ring::rand::SystemRandom::new().fill(&mut bytes);
    bytes
}

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(i64::MAX)
}

fn tags_of(value: &Value) -> Vec<String> {
    value
        .get("tags")
        .and_then(Value::as_array)
        .map_or_else(Vec::new, |tags| {
            tags.iter()
                .filter_map(Value::as_str)
                .filter(|t| !t.is_empty() && t.len() <= MAX_TAG)
                .take(MAX_TAGS)
                .map(str::to_owned)
                .collect()
        })
}

/// Registers a socket before its object decides about it: sends of the accepting event wait in
/// its queue until the upgrade is done (opngw ADR-0121 §7).
fn reserve(target: &Target, id: &str) -> Result<mpsc::UnboundedReceiver<Message>, Failure> {
    let key = target.key();
    let slot = slot(&key);
    let (send, outgoing) = mpsc::unbounded_channel::<Message>();
    let mut sockets = lock(&slot.sockets);
    if sockets.len() >= MAX_SOCKETS {
        return Err(Failure::new(
            429,
            "too_many_websockets",
            "the object holds 32,768 WebSockets",
        ));
    }
    sockets.insert(
        id.to_owned(),
        Socket {
            tags: Vec::new(),
            attachment: Value::Null,
            auto_at: None,
            send,
        },
    );
    Ok(outgoing)
}

/// Drops a socket the object did not accept.
fn release(target: &Target, id: &str) {
    let key = target.key();
    lock(&slot(&key).sockets).remove(id);
    forget(&key);
}

/// Takes over an accepted socket: messages become events of the object, sends come from the
/// class host's calls.
fn hold(
    target: Target,
    id: String,
    accepted: &Value,
    upgrade: hyper::upgrade::OnUpgrade,
    mut outgoing: mpsc::UnboundedReceiver<Message>,
) {
    let key = target.key();
    let slot = slot(&key);
    if let Some(socket) = lock(&slot.sockets).get_mut(&id) {
        socket.tags = tags_of(accepted);
        socket.attachment = accepted.get("attachment").cloned().unwrap_or(Value::Null);
    }
    tokio::spawn(async move {
        let Ok(upgraded) = upgrade.await else {
            lock(&slot.sockets).remove(&id);
            forget(&key);
            return;
        };
        let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE))
            .max_frame_size(Some(MAX_MESSAGE));
        let socket = tokio_tungstenite::WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            Role::Server,
            Some(config),
        )
        .await;
        let (mut sink, mut stream) = socket.split();
        let writer = tokio::spawn(async move {
            while let Some(message) = outgoing.recv().await {
                let close = matches!(message, Message::Close(_));
                if sink.send(message).await.is_err() || close {
                    break;
                }
            }
            let _ = sink.close().await;
        });
        let mut closed = None;
        while let Some(message) = stream.next().await {
            match message {
                Ok(Message::Text(text)) => {
                    if auto_answer(&slot, &id, text.as_str()) {
                        continue;
                    }
                    socket_event(&target, &id, "message", json!({ "message": text.as_str() }))
                        .await;
                }
                Ok(Message::Binary(bytes)) => {
                    use base64::Engine as _;
                    let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
                    let message = json!({ "$opngw": "bytes", "v": encoded });
                    socket_event(&target, &id, "message", json!({ "message": message })).await;
                }
                Ok(Message::Close(frame)) => {
                    closed = Some(frame.map_or((1005, String::new()), |f| {
                        (u16::from(f.code), f.reason.to_string())
                    }));
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    socket_event(&target, &id, "error", json!({ "error": error.to_string() }))
                        .await;
                    break;
                }
            }
        }
        let (code, reason, clean) =
            closed.map_or((1006, String::new(), false), |(c, r)| (c, r, true));
        socket_event(
            &target,
            &id,
            "close",
            json!({ "code": code, "reason": reason, "was_clean": clean }),
        )
        .await;
        lock(&slot.sockets).remove(&id);
        writer.abort();
        drop(slot);
        forget(&key);
    });
}

/// Answers a message the object's auto-response names, without waking it.
fn auto_answer(slot: &Slot, id: &str, text: &str) -> bool {
    let Some((request, response)) = lock(&slot.auto_response).clone() else {
        return false;
    };
    if request != text {
        return false;
    }
    if let Some(socket) = lock(&slot.sockets).get_mut(id) {
        socket.auto_at = Some(now_ms());
        let _ = socket.send.send(Message::text(response));
    }
    true
}

/// A socket's message, close or error as an event of its object (in its queue).
async fn socket_event(target: &Target, id: &str, kind: &str, mut body: Value) {
    let slot = slot(&target.key());
    let (tags, attachment) = lock(&slot.sockets)
        .get(id)
        .map_or((Vec::new(), Value::Null), |s| {
            (s.tags.clone(), s.attachment.clone())
        });
    body["websocket"] = json!({ "id": id, "tags": tags, "attachment": attachment });
    drop(slot);
    // The class host may have moved, or slept, since the socket was accepted.
    let current = awake_target(target).await;
    let target = current.as_ref().unwrap_or(target);
    let Ok(turn) = turn(target, "").await else {
        return;
    };
    let request = Request::post("/")
        .header(CONTENT_TYPE, "application/json")
        .body(full(body.to_string()));
    if let Ok(request) = request
        && let Err(failure) = deliver(target, &format!("websocket/{kind}"), request, None, "").await
    {
        tracing::debug!(
            object = target.chain_entry(),
            kind,
            message = failure.message(),
            "WebSocket event not delivered"
        );
    }
    drop(turn);
}

/// The class host's calls for an object's sockets (opngw ADR-0121 §7).
async fn websockets(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    id: &str,
    tail: &str,
) -> Result<Response<Body>, Failure> {
    let key = format!("{}|{}|{id}", caller.env.id, binding.unique_key);
    let slot = slot(&key);
    let result = socket_call(request, &slot, tail).await;
    drop(slot);
    forget(&key);
    result
}

async fn socket_call(
    request: Request<Incoming>,
    slot: &Slot,
    tail: &str,
) -> Result<Response<Body>, Failure> {
    let method = request.method().clone();
    if tail.is_empty() {
        if method != Method::GET {
            return Err(super::method_not_allowed("GET"));
        }
        let tag = request.uri().query().and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "tag")
                .map(|(_, v)| v.into_owned())
        });
        let list: Vec<Value> = lock(&slot.sockets)
            .iter()
            .filter(|(_, s)| tag.as_ref().is_none_or(|t| s.tags.contains(t)))
            .map(|(id, s)| json!({ "id": id, "tags": s.tags, "attachment": s.attachment }))
            .collect();
        return Ok(json_response(200, &json!({ "websockets": list })));
    }
    let (socket, call) = tail.split_once('/').ok_or_else(super::unknown)?;
    let missing = || Failure::new(404, "websocket_not_found", "no such WebSocket");
    match (call, &method) {
        ("send", &Method::POST) => {
            let text = request
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with("text/"));
            let bytes = read(request).await?;
            let message = if text {
                Message::text(
                    String::from_utf8(bytes.to_vec())
                        .map_err(|_| Failure::invalid("the text is not UTF-8"))?,
                )
            } else {
                Message::binary(bytes)
            };
            let sockets = lock(&slot.sockets);
            let socket = sockets.get(socket).ok_or_else(missing)?;
            let _ = socket.send.send(message);
            Ok(no_content())
        }
        ("close", &Method::POST) => {
            let bytes = read(request).await?;
            let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let code = value
                .get("code")
                .and_then(Value::as_u64)
                .and_then(|c| u16::try_from(c).ok())
                .unwrap_or(1000);
            let reason = value
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .chars()
                .take(123)
                .collect::<String>();
            let sockets = lock(&slot.sockets);
            let socket = sockets.get(socket).ok_or_else(missing)?;
            let _ = socket.send.send(Message::Close(Some(CloseFrame {
                code: CloseCode::from(code),
                reason: reason.into(),
            })));
            Ok(no_content())
        }
        ("attachment", &Method::PUT) => {
            let bytes = read(request).await?;
            if bytes.len() > MAX_ATTACHMENT {
                return Err(Failure::new(
                    413,
                    "too_large",
                    "an attachment is at most 2 KiB",
                ));
            }
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| Failure::invalid("the attachment is not JSON"))?;
            let mut sockets = lock(&slot.sockets);
            sockets.get_mut(socket).ok_or_else(missing)?.attachment = value;
            Ok(no_content())
        }
        ("auto-response-timestamp", &Method::GET) => {
            let sockets = lock(&slot.sockets);
            let at = sockets.get(socket).ok_or_else(missing)?.auto_at;
            Ok(json_response(200, &json!({ "time": at })))
        }
        _ => Err(super::unknown()),
    }
}

/// `PUT|DELETE …/{id}/auto-response`.
async fn auto_response(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    id: &str,
) -> Result<Response<Body>, Failure> {
    let key = format!("{}|{}|{id}", caller.env.id, binding.unique_key);
    let value = match *request.method() {
        Method::DELETE => None,
        Method::PUT => {
            let bytes = read(request).await?;
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| Failure::invalid("{\"request\", \"response\"}"))?;
            let text = |k: &str| value.get(k).and_then(Value::as_str).map(str::to_owned);
            Some(
                text("request")
                    .zip(text("response"))
                    .ok_or_else(|| Failure::invalid("{\"request\", \"response\"}"))?,
            )
        }
        _ => return Err(super::method_not_allowed("PUT, DELETE")),
    };
    let slot = slot(&key);
    *lock(&slot.auto_response) = value;
    drop(slot);
    forget(&key);
    Ok(no_content())
}

fn no_content() -> Response<Body> {
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(empty())
        .unwrap_or_else(|_| Response::new(empty()))
}

async fn read(request: Request<Incoming>) -> Result<Bytes, Failure> {
    super::read_limited(request.into_body(), MAX_MESSAGE + 1024)
        .await
        .map_err(|_| Failure::new(413, "too_large", "at most 1 MiB"))
}

// --- alarms -------------------------------------------------------------------------------------

/// Takes an answer's `x-opngw-alarm` (unix ms or `none`) as the object's alarm.
fn set_alarm(target: &Target, value: &str) {
    let at = value.trim().parse::<i64>().ok();
    let key = target.key();
    let slot = slot(&key);
    {
        let mut alarm = lock(&slot.alarm);
        if alarm.as_ref().map(|(t, _)| *t) == at {
            return;
        }
        if let Some((_, task)) = alarm.take() {
            task.abort();
        }
        if let Some(at) = at {
            let target = target.clone();
            let task = tokio::spawn(async move {
                let wait = u64::try_from(at.saturating_sub(now_ms())).unwrap_or(0);
                tokio::time::sleep(Duration::from_millis(wait)).await;
                fire(&target, at).await;
            });
            *alarm = Some((at, task));
        }
    }
    drop(slot);
    forget(&key);
}

/// Fires an object's alarm: an `alarm` event in its queue, tried again while it throws.
async fn fire(target: &Target, at: i64) {
    let key = target.key();
    let mut retry = 0;
    let mut unreachable = 0;
    while let Some(current) = current_target(target) {
        let Ok(turn) = turn(&current, "").await else {
            tokio::time::sleep(ALARM_UNREACHABLE).await;
            continue;
        };
        // The event's answer sets the next alarm; clear this one first so it is not kept.
        {
            let slot = slot(&key);
            let mut alarm = lock(&slot.alarm);
            if alarm.as_ref().is_some_and(|(t, _)| *t == at) {
                *alarm = None;
            }
        }
        let request = Request::post("/")
            .header(CONTENT_TYPE, "application/json")
            .body(full(
                json!({ "retry_count": retry, "is_retry": retry > 0 }).to_string(),
            ));
        let Ok(request) = request else { break };
        let outcome = deliver(&current, "alarm", request, None, "").await;
        drop(turn);
        match outcome {
            Ok(response) if response.status().is_success() => break,
            Ok(_) if retry < ALARM_RETRIES => {
                retry += 1;
                tokio::time::sleep(Duration::from_secs(1 << retry)).await;
            }
            Ok(response) => {
                tracing::warn!(object = target.chain_entry(), status = %response.status(), "alarm failed for good");
                break;
            }
            Err(_) if unreachable < ALARM_UNREACHABLE_TRIES => {
                unreachable += 1;
                tokio::time::sleep(ALARM_UNREACHABLE).await;
            }
            Err(failure) => {
                tracing::warn!(
                    object = target.chain_entry(),
                    message = failure.message(),
                    "alarm not delivered"
                );
                break;
            }
        }
    }
    forget(&key);
}

/// The target with the class host as last configured (it may have moved since).
fn current_target(target: &Target) -> Option<Target> {
    let hosts = lock(&HOSTS);
    let env = hosts.1.get(&target.env)?;
    let binding = env
        .bindings
        .iter()
        .find(|b| b.unique_key == target.unique_key)?;
    let address = env
        .object_hosts
        .iter()
        .find(|h| h.component == binding.component && !h.address.is_empty())?
        .address
        .clone();
    Some(Target {
        address,
        token: binding.token.clone(),
        ..target.clone()
    })
}

/// After a reload: loads the alarms of class hosts the proxy has not seen at their address yet.
pub(crate) fn hosts_changed(environments: &[Arc<Served>]) {
    let mut fresh = Vec::new();
    {
        let mut hosts = lock(&HOSTS);
        hosts.1 = environments
            .iter()
            .map(|e| (e.id.clone(), Arc::clone(e)))
            .collect();
        let mut seen = BTreeSet::new();
        for env in environments {
            // Not those that start or sleep: their alarms load once they run.
            for host in env.object_hosts.iter().filter(|h| !h.address.is_empty()) {
                let key = format!("{}|{}|{}", env.id, host.component, host.address);
                if !hosts.0.contains(&key) {
                    fresh.push((Arc::clone(env), host.clone()));
                }
                seen.insert(key);
            }
        }
        hosts.0 = seen;
    }
    for (env, host) in fresh {
        tokio::spawn(load_alarms(env, host));
    }
}

/// Asks a class host for its alarms and schedules them.
async fn load_alarms(env: Arc<Served>, host: crate::bindings::ObjectHost) {
    let namespaces: Vec<&Binding> = env
        .bindings
        .iter()
        .filter(|b| b.kind == super::OBJECT_KIND && b.component == host.component)
        .collect();
    let Some(first) = namespaces.first() else {
        return;
    };
    for _ in 0..ALARMS_TRIES {
        match alarm_list(&host.address, &first.token).await {
            Ok(alarms) => {
                for alarm in alarms {
                    let field = |k: &str| alarm.get(k).and_then(Value::as_str).unwrap_or_default();
                    let Some(binding) = namespaces
                        .iter()
                        .find(|b| b.unique_key == field("namespace"))
                    else {
                        continue;
                    };
                    let Some(time) = alarm.get("time").and_then(Value::as_i64) else {
                        continue;
                    };
                    let target = Target {
                        env: env.id.clone(),
                        binding: binding.name.clone(),
                        class: binding.class_name.clone(),
                        unique_key: binding.unique_key.clone(),
                        id: field("id").to_owned(),
                        address: host.address.clone(),
                        token: binding.token.clone(),
                    };
                    if valid_id(&target.unique_key, &target.id) {
                        set_alarm(&target, &time.to_string());
                    }
                }
                return;
            }
            Err(error) => tracing::debug!(host = host.address, error, "alarms not loaded yet"),
        }
        tokio::time::sleep(ALARMS_RETRY).await;
    }
}

async fn alarm_list(address: &str, token: &str) -> Result<Vec<Value>, String> {
    let stream = tokio::time::timeout(CONNECT, tokio::net::TcpStream::connect(address))
        .await
        .map_err(|_| "timeout".to_owned())?
        .map_err(|e| e.to_string())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = Request::get("/.opngw/v1/objects/alarms")
        .header(HOST, address)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .body(empty())
        .map_err(|e| e.to_string())?;
    let response = sender
        .send_request(request)
        .await
        .map_err(|e| e.to_string())?;
    if !response.status().is_success() {
        return Err(format!("status {}", response.status()));
    }
    let bytes = response
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    Ok(value
        .get("alarms")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default())
}

// --- isolate classes ------------------------------------------------------------------------------

/// A call to a class in workerd: through the gateways to the isolate that defines it, whose entry
/// module calls the object (opngw ADR-0121 §3).
async fn isolate(
    mut request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    id: &str,
    call: &str,
    tail: &str,
) -> Result<Response<Body>, Failure> {
    if call == "rpc" && request.method() != Method::POST {
        return Err(super::method_not_allowed("POST"));
    }
    let upgrade = (call == "fetch" && is_upgrade(request.headers()))
        .then(|| hyper::upgrade::on(&mut request));
    let url = caller_url(request.headers())
        .unwrap_or_else(|| object_url(&binding.name, tail, request.uri().query()));
    let headers = request.headers_mut();
    headers.remove(CHAIN);
    headers.remove(URL);
    headers.remove(BINDING);
    headers.remove(AUTHORIZATION_MOVED);
    if let Some(authorization) = headers.remove(AUTHORIZATION) {
        headers.insert(AUTHORIZATION_MOVED, authorization);
    }
    let value = |text: &str| {
        hyper::header::HeaderValue::from_str(text)
            .map_err(|_| Failure::invalid("a header value is not valid"))
    };
    headers.insert(AUTHORIZATION, value(&format!("Bearer {}", binding.token))?);
    headers.insert(BINDING, value(&binding.name)?);
    headers.insert(NAMESPACE, value(&binding.unique_key)?);
    headers.insert(URL, value(&url)?);
    let path = if call == "fetch" {
        format!("/.opngw/v1/objects/{}/{id}/fetch", binding.class_name)
    } else {
        format!("/.opngw/v1/objects/{}/{id}/rpc/{tail}", binding.class_name)
    };
    if let Some(upgrade) = upgrade {
        return isolate_websocket(request, upgrade, caller, binding, &path).await;
    }
    let response = super::service::forward(request, caller, binding, &path, false).await?;
    Ok(response)
}

/// A WebSocket to a class in workerd: the upgrade goes through the gateways like any call, and
/// both upgraded connections are joined (workerd holds the socket and hibernates the object).
async fn isolate_websocket(
    request: Request<Incoming>,
    upgrade: hyper::upgrade::OnUpgrade,
    caller: &Caller,
    binding: &Binding,
    path: &str,
) -> Result<Response<Body>, Failure> {
    let unavailable = |_| Failure::unavailable("the class's isolate is not reachable");
    let (mut parts, _) = request.into_parts();
    parts.uri = path.parse().map_err(|_| Failure::invalid("invalid path"))?;
    parts.version = hyper::Version::HTTP_11;
    let value = |text: &str| {
        hyper::header::HeaderValue::from_str(text)
            .map_err(|_| Failure::invalid("a header value is not valid"))
    };
    parts.headers.insert(HOST, value(&binding.component)?);
    parts
        .headers
        .insert("x-opngw-caller", value(&binding.caller)?);
    parts.headers.insert(CONNECTION, value("upgrade")?);
    let outgoing = Request::from_parts(parts, empty());
    let tls = crate::bindings::connect(&caller.gateway, &caller.env, &binding.name)
        .await
        .map_err(|_| Failure::unavailable("the gateways are not reachable"))?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(unavailable)?;
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    let mut response = sender.send_request(outgoing).await.map_err(unavailable)?;
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        return Ok(answer(response));
    }
    let upstream = hyper::upgrade::on(&mut response);
    tokio::spawn(async move {
        if let (Ok(client), Ok(server)) = (upgrade.await, upstream.await) {
            let (mut client, mut server) = (TokioIo::new(client), TokioIo::new(server));
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
        }
    });
    let mut out = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
    for name in [
        "upgrade",
        "connection",
        "sec-websocket-accept",
        "sec-websocket-protocol",
        "sec-websocket-extensions",
    ] {
        if let Some(v) = response.headers().get(name) {
            out = out.header(name, v);
        }
    }
    out.body(empty())
        .map_err(|e| Failure::unavailable(e.to_string()))
}

#[cfg(test)]
mod tests;
