//! The SDK endpoint of the bindings proxy, `http://opngw-bindings` (opngw ADR-0083, bindings RPC
//! version 1): discovery, SQLite queries (D1-like), bucket objects (R2-like), the PostgreSQL
//! accessor (Hyperdrive-like), service bindings (opngw ADR-0087), KV namespaces and queues
//! (opngw ADR-0090) and workflows (opngw ADR-0091), over HTTP/1.1 or HTTP/2 with prior knowledge.
//!
//! The proxy holds the environment's credentials; the SDK sends none. Every call that reaches a
//! data service goes over mutual TLS to the gateways' bindings listener, like the native
//! protocols.

mod analytics_engine;
pub(crate) mod browser;
pub(crate) mod containers;
#[cfg(test)]
mod e2e;
mod email;
pub(crate) mod h2pool;
mod images;
mod kv;
mod media;
pub(crate) mod objects;
mod queue;
mod realtime;
mod s3;
mod service;
mod stream;
mod vectorize;
mod workflow;

pub use service::serve as serve_service;

use std::convert::Infallible;
use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HOST};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::bindings::{Binding, Served};

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type Body = BoxBody<Bytes, BoxError>;

/// Largest SQLite request the proxy takes (the database node allows 4 MiB, ADR-0064).
const SQLITE_REQUEST: usize = (4 << 20) + (64 << 10);
/// Largest SQLite answer (the node sends at most 32 MiB of values).
const SQLITE_RESPONSE: usize = 48 << 20;
/// The node stops a request after 30 s; this covers the way there and back.
const QUERY_TIMEOUT: Duration = Duration::from_secs(40);
/// Integers beyond this are sent as strings (JavaScript numbers are exact up to 2^53 - 1).
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;
/// The binding kind of Durable Object namespaces (opngw ADR-0121).
pub(crate) const OBJECT_KIND: &str = "durable_object";
/// Header that carries the error code of a `HEAD` answer (which has no body).
pub(crate) const ERROR_HEADER: &str = "x-opngw-error";

/// Who calls: the environment (by the network the connection arrived on) and where the
/// gateways' bindings listener is.
#[derive(Debug)]
pub struct Caller {
    pub gateway: String,
    pub env: Arc<Served>,
}

/// Serves the SDK's requests on one connection; `head` holds the bytes already read.
///
/// # Errors
///
/// The connection failed.
pub async fn serve<S>(stream: S, head: Vec<u8>, caller: Arc<Caller>) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = Prefixed {
        head,
        read: 0,
        inner: stream,
    };
    let service = hyper::service::service_fn(move |request| {
        let caller = Arc::clone(&caller);
        async move { Ok::<_, Infallible>(handle(request, &caller).await) }
    });
    // Upgrades: WebSockets of Durable Objects (opngw ADR-0121 §7).
    hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
        .serve_connection_with_upgrades(TokioIo::new(io), service)
        .await
        .map_err(|e| e.to_string())
}

/// An error answer: `{"error": {"code", "message"}}`, or for `HEAD` the code in
/// [`ERROR_HEADER`].
#[derive(Debug)]
pub(crate) struct Failure {
    status: StatusCode,
    code: &'static str,
    message: String,
    headers: Vec<(&'static str, String)>,
}

impl Failure {
    pub(crate) fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
            code,
            message: message.into(),
            headers: Vec::new(),
        }
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::new(400, "invalid", message)
    }

    pub(crate) fn unavailable(message: impl Into<String>) -> Self {
        Self::new(502, "unavailable", message)
    }

    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    pub(crate) fn with_header(mut self, name: &'static str, value: String) -> Self {
        self.headers.push((name, value));
        self
    }

    fn response(self, head: bool) -> Response<Body> {
        let body = json!({ "error": { "code": self.code, "message": self.message } });
        let mut builder = Response::builder()
            .status(self.status)
            .header(ERROR_HEADER, self.code);
        for (name, value) in self.headers {
            builder = builder.header(name, value);
        }
        if head {
            builder.body(empty())
        } else {
            builder
                .header(CONTENT_TYPE, "application/json")
                .body(full(body.to_string()))
        }
        .unwrap_or_else(|_| Response::new(empty()))
    }
}

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

fn method_not_allowed(allowed: &str) -> Failure {
    Failure::new(405, "method_not_allowed", format!("use {allowed}"))
        .with_header("allow", allowed.to_owned())
}

pub(crate) fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed()
}

pub(crate) fn empty() -> Body {
    Empty::new().map_err(|never| match never {}).boxed()
}

pub(crate) fn json_response(status: u16, value: &Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(full(value.to_string()))
        .unwrap_or_else(|_| Response::new(empty()))
}

async fn handle(request: Request<Incoming>, caller: &Caller) -> Response<Body> {
    let head = request.method() == Method::HEAD;
    // HTTP/2 with prior knowledge to a service binding's name (`http://payments`, a gRPC
    // channel): forwarded as HTTP/2 (opngw ADR-0162 §4).
    if let Some(binding) = service::native_http2(&request, &caller.env.bindings) {
        let target = request
            .uri()
            .path_and_query()
            .map_or_else(|| "/".to_owned(), |p| p.as_str().to_owned());
        return service::forward(request, caller, binding, &target, true)
            .await
            .unwrap_or_else(|failure| failure.response(head));
    }
    let (method, path) = (request.method().clone(), request.uri().path().to_owned());
    match route(request, caller).await {
        Ok(response) => {
            tracing::debug!(environment = caller.env.id, %method, path, status = response.status().as_u16(), "bindings RPC");
            response
        }
        Err(failure) => {
            tracing::debug!(environment = caller.env.id, %method, path, status = failure.status.as_u16(), code = failure.code, "bindings RPC");
            failure.response(head)
        }
    }
}

async fn route(request: Request<Incoming>, caller: &Caller) -> Result<Response<Body>, Failure> {
    let path = request.uri().path().to_owned();
    let rest = path.strip_prefix("/v1/").ok_or_else(unknown)?;
    if rest == "bindings" {
        if request.method() != Method::GET {
            return Err(method_not_allowed("GET"));
        }
        return Ok(json_response(200, &discovery(&caller.env.bindings)));
    }
    let (kind, rest) = rest.split_once('/').ok_or_else(unknown)?;
    // `ctx.container` of Durable Objects with a container (ADR-0136 §2): no binding of its own.
    if kind == "containers" {
        return containers::serve(request, caller, rest).await;
    }
    let wanted = match kind {
        "sqlite" => "sqlite",
        "buckets" => "bucket",
        "postgres" => "postgres",
        "service" => "service",
        "kv" => "kv",
        "queue" => "queue",
        "workflow" => "workflow",
        "email" => "email",
        "vectorize" => "vectorize",
        "browser" => "browser",
        "images" => "images",
        "stream" => "stream",
        "media" => "media",
        "realtime" => "realtime",
        "analytics_engine" => "analytics_engine",
        "objects" => OBJECT_KIND,
        _ => return Err(unknown()),
    };
    let (name, rest) = rest
        .split_once('/')
        .map_or((rest, None), |(n, r)| (n, Some(r)));
    let binding = caller
        .env
        .bindings
        .iter()
        .find(|b| b.name == name)
        .ok_or_else(|| Failure::new(404, "binding_not_found", format!("no binding {name}")))?;
    if binding.kind != wanted {
        return Err(Failure::new(
            409,
            "wrong_kind",
            format!("{name} is a {} binding", binding.kind),
        ));
    }
    match wanted {
        // `ANY /v1/service/{name}/{rest}`: the request with path `/{rest}` and its query.
        "service" => {
            let mut target = format!("/{}", rest.unwrap_or(""));
            if let Some(query) = request.uri().query() {
                target.push('?');
                target.push_str(query);
            }
            // Isolates and the SDK endpoint call over HTTP/1.1 to the target.
            service::forward(request, caller, binding, &target, false).await
        }
        "postgres" => {
            if rest.is_some() {
                return Err(unknown());
            }
            if request.method() != Method::GET {
                return Err(method_not_allowed("GET"));
            }
            postgres(binding, request.uri().query().unwrap_or(""))
        }
        "sqlite" => {
            if rest != Some("query") {
                return Err(unknown());
            }
            if request.method() != Method::POST {
                return Err(method_not_allowed("POST"));
            }
            sqlite(request, caller, binding).await
        }
        "kv" => kv::serve(request, caller, binding, rest.unwrap_or("")).await,
        "queue" => queue::serve(request, caller, binding, rest.unwrap_or("")).await,
        "workflow" => workflow::serve(request, caller, binding, rest.unwrap_or("")).await,
        "email" => email::serve(request, caller, binding, rest.unwrap_or("")).await,
        "vectorize" => vectorize::serve(request, caller, binding, rest.unwrap_or("")).await,
        "browser" => browser::serve(request, caller, binding, rest.unwrap_or("")).await,
        "images" => images::serve(request, caller, binding, rest.unwrap_or("")).await,
        "stream" => stream::serve(request, caller, binding, rest.unwrap_or("")).await,
        "media" => media::serve(request, caller, binding, rest.unwrap_or("")).await,
        "realtime" => realtime::serve(request, caller, binding, rest.unwrap_or("")).await,
        "analytics_engine" => {
            analytics_engine::serve(request, caller, binding, rest.unwrap_or("")).await
        }
        OBJECT_KIND => objects::serve(request, caller, binding, rest.unwrap_or("")).await,
        _ => s3::serve(request, caller, binding, rest.unwrap_or("")).await,
    }
}

/// `GET /v1/bindings`: the environment's bindings; PostgreSQL with the application role's
/// connection values except the password.
fn discovery(bindings: &[Binding]) -> Value {
    let map: serde_json::Map<String, Value> = bindings
        .iter()
        .map(|b| {
            let value = if b.kind == "postgres" {
                json!({
                    "kind": "postgres",
                    "host": b.name,
                    "port": 5432,
                    "database": b.database,
                    "user": b.user,
                })
            } else if b.kind == "workflow" {
                json!({ "kind": "workflow", "workflow": b.component })
            } else if b.kind == "vectorize" {
                // Dimensions and metric of the index (opngw ADR-0126), as in OPNGW_BINDINGS.
                let settings: Value = serde_json::from_str(&b.settings).unwrap_or_default();
                json!({
                    "kind": "vectorize",
                    "dimensions": settings.get("dimensions").cloned().unwrap_or(Value::Null),
                    "metric": settings.get("metric").cloned().unwrap_or_else(|| json!("cosine")),
                })
            } else if b.kind == "analytics_engine" {
                // The dataset (opngw ADR-0140), as in OPNGW_BINDINGS.
                let settings: Value = serde_json::from_str(&b.settings).unwrap_or_default();
                json!({
                    "kind": "analytics_engine",
                    "dataset": settings.get("dataset").cloned().unwrap_or(Value::Null),
                })
            } else {
                json!({ "kind": b.kind })
            };
            (b.name.clone(), value)
        })
        .collect();
    json!({ "version": 1, "bindings": map })
}

/// `GET /v1/postgres/{name}?role=app|owner`.
fn postgres(binding: &Binding, query: &str) -> Result<Response<Body>, Failure> {
    let role = url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, _)| k == "role")
        .map_or_else(|| "app".to_owned(), |(_, v)| v.into_owned());
    let (user, password) = match role.as_str() {
        "app" => (&binding.user, &binding.password),
        "owner" => (&binding.owner_user, &binding.owner_password),
        _ => return Err(Failure::invalid("role is app or owner")),
    };
    Ok(json_response(
        200,
        &json!({
            "connection_string": connection_string(&binding.name, &binding.database, user, password),
            "host": binding.name,
            "port": 5432,
            "database": binding.database,
            "user": user,
            "password": password,
        }),
    ))
}

/// A `postgres://` URL whose user, password and database are percent-encoded (everything but
/// RFC 3986's unreserved characters), so it reads back to the same values whatever they hold.
fn connection_string(host: &str, database: &str, user: &str, password: &str) -> String {
    let escape = |text: &str| {
        let mut out = String::with_capacity(text.len());
        for byte in text.bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                out.push(char::from(byte));
            } else {
                let _ = write!(out, "%{byte:02X}");
            }
        }
        out
    };
    format!(
        "postgres://{}:{}@{host}:5432/{}?sslmode=disable",
        escape(user),
        escape(password),
        escape(database)
    )
}

/// `POST /v1/sqlite/{name}/query`: passed to the database node's query API (ADR-0064) with the
/// environment's token and the session of `x-opngw-session` (read replicas, opngw ADR-0125);
/// integers beyond 2^53 - 1 come back as strings.
async fn sqlite(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
) -> Result<Response<Body>, Failure> {
    let session = request
        .headers()
        .get(opngw_database::replica::SESSION_HEADER)
        .map(|v| {
            v.to_str()
                .map(str::to_owned)
                .map_err(|_| Failure::invalid("x-opngw-session is not text"))
        })
        .transpose()?;
    opngw_database::Session::parse(session.as_deref()).map_err(Failure::invalid)?;
    let body = read_limited(request.into_body(), SQLITE_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "too_large", "the request is larger than 4 MiB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    if !serde_json::from_slice::<Value>(&body).is_ok_and(|v| v.is_object()) {
        return Err(Failure::invalid(
            "the body is {\"sql\", \"params\"} or {\"batch\": […]}",
        ));
    }
    let mut upstream_request =
        Request::post(format!("/v1/databases/{}/query", binding.database_id))
            .header(HOST, &binding.name)
            .header(AUTHORIZATION, format!("Bearer {}", binding.token))
            .header(CONTENT_TYPE, "application/json");
    if let Some(session) = &session {
        upstream_request =
            upstream_request.header(opngw_database::replica::SESSION_HEADER, session.as_str());
    }
    let upstream_request = upstream_request
        .body(full(body))
        .map_err(|e| Failure::invalid(e.to_string()))?;
    let mut sender = upstream(caller, &binding.name).await?;
    let response = send(&mut sender, upstream_request, QUERY_TIMEOUT).await?;
    let status = response.status();
    let bytes = read_limited(response.into_body(), SQLITE_RESPONSE)
        .await
        .map_err(|_| Failure::unavailable("the database's answer was cut off"))?;
    if status.is_success() {
        let mut value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| Failure::unavailable("the database answered no JSON"))?;
        exact_integers(&mut value);
        return Ok(json_response(200, &value));
    }
    let code = serde_json::from_slice::<Value>(&bytes)
        .ok()
        .and_then(|v| v["error"]["code"].as_str().map(str::to_owned))
        .unwrap_or_default();
    // The binding's own token or database is gone: not the caller's fault.
    if matches!(status.as_u16(), 401 | 404) || code == "forbidden" {
        tracing::warn!(environment = caller.env.id, binding = binding.name, %status, "the database node refused the binding");
        return Err(Failure::unavailable(
            "the database refused the binding; redeploy the environment",
        ));
    }
    if status.is_server_error() && code.is_empty() {
        return Err(Failure::unavailable("the database is not reachable"));
    }
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .header(ERROR_HEADER, code)
        .body(full(bytes))
        .map_err(|e| Failure::unavailable(e.to_string()))
}

/// Integers outside JavaScript's exact range, in rows and `last_row_id`, as decimal strings.
fn exact_integers(value: &mut Value) {
    let exact = |v: &mut Value| {
        if let Some(i) = v.as_i64()
            && !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&i)
        {
            *v = Value::String(i.to_string());
        }
    };
    let Some(results) = value.get_mut("results").and_then(Value::as_array_mut) else {
        return;
    };
    for result in results {
        if let Some(rows) = result.get_mut("rows").and_then(Value::as_array_mut) {
            for cell in rows.iter_mut().filter_map(Value::as_array_mut).flatten() {
                exact(cell);
            }
        }
        if let Some(id) = result
            .get_mut("meta")
            .and_then(|m| m.get_mut("last_row_id"))
        {
            exact(id);
        }
    }
}

/// Database ids whose KV or queue schema this process created (or found).
static SCHEMAS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

/// Runs `statements` (`{"sql", "params"}`) as one transaction on the database behind a KV or queue
/// binding (opngw ADR-0090) and returns their results. The first call per database and process
/// puts `schema` in front; a database that lost its tables (restored, recreated) gets it again.
pub(crate) async fn transaction(
    caller: &Caller,
    binding: &Binding,
    schema: &[&str],
    statements: Vec<Value>,
) -> Result<Vec<Value>, Failure> {
    let lock = || {
        SCHEMAS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    };
    for attempt in 0..2 {
        let known = attempt == 0 && lock().contains(&binding.database_id);
        let skip = if known { 0 } else { schema.len() };
        let batch: Vec<Value> = schema
            .iter()
            .take(skip)
            .map(|sql| json!({ "sql": sql, "params": [] }))
            .chain(statements.iter().cloned())
            .collect();
        match database(caller, binding, &json!({ "batch": batch })).await {
            Ok(mut results) => {
                lock().insert(binding.database_id.clone());
                return Ok(results.split_off(skip.min(results.len())));
            }
            Err(Statement::Sql(message)) if known && message.contains("no such table") => {
                lock().remove(&binding.database_id);
            }
            Err(Statement::Sql(message)) => {
                tracing::warn!(
                    environment = caller.env.id,
                    binding = binding.name,
                    message,
                    "a statement of the proxy failed"
                );
                return Err(Failure::unavailable(format!(
                    "the database refused a statement: {message}"
                )));
            }
            Err(Statement::Failed(failure)) => return Err(failure),
        }
    }
    Err(Failure::unavailable("the database has no schema"))
}

/// Why statements did not run.
pub(crate) enum Statement {
    /// The database refused a statement (`sql`, `denied`).
    Sql(String),
    Failed(Failure),
}

/// One request to the query API of the binding's database (ADR-0064) with the environment's
/// token: the `results`, or the database node's error as the RPC's.
pub(crate) async fn database(
    caller: &Caller,
    binding: &Binding,
    body: &Value,
) -> Result<Vec<Value>, Statement> {
    let request = Request::post(format!("/v1/databases/{}/query", binding.database_id))
        .header(HOST, &binding.name)
        .header(AUTHORIZATION, format!("Bearer {}", binding.token))
        .header(CONTENT_TYPE, "application/json")
        .body(full(body.to_string()))
        .map_err(|e| Statement::Failed(Failure::invalid(e.to_string())))?;
    let mut sender = upstream(caller, &binding.name)
        .await
        .map_err(Statement::Failed)?;
    let response = send(&mut sender, request, QUERY_TIMEOUT)
        .await
        .map_err(Statement::Failed)?;
    let status = response.status();
    let bytes = read_limited(response.into_body(), SQLITE_RESPONSE)
        .await
        .map_err(|_| {
            Statement::Failed(Failure::unavailable("the database's answer was cut off"))
        })?;
    let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    if status.is_success() {
        return match value.get("results").and_then(Value::as_array) {
            Some(results) => Ok(results.clone()),
            None => Err(Statement::Failed(Failure::unavailable(
                "the database answered no results",
            ))),
        };
    }
    let code = value["error"]["code"].as_str().unwrap_or_default();
    let message = value["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    Err(match (status.as_u16(), code) {
        (_, "sql" | "denied") => Statement::Sql(message),
        (401 | 404, _) | (_, "forbidden") => {
            tracing::warn!(environment = caller.env.id, binding = binding.name, %status, "the database node refused the binding");
            Statement::Failed(Failure::unavailable(
                "the database refused the binding; redeploy the environment",
            ))
        }
        (_, "full") => Statement::Failed(Failure::new(507, "full", message)),
        (_, "too_large") => Statement::Failed(Failure::new(413, "too_large", message)),
        (_, "timeout") => Statement::Failed(Failure::new(504, "timeout", message)),
        _ => Statement::Failed(Failure::unavailable("the database is not reachable")),
    })
}

/// A blob of a result row (`{"blob": "<base64>"}`); text is taken as its bytes.
pub(crate) fn blob(value: &Value) -> Option<Vec<u8>> {
    use base64::Engine as _;
    match value {
        Value::Object(map) => base64::engine::general_purpose::STANDARD
            .decode(map.get("blob")?.as_str()?)
            .ok(),
        Value::String(text) => Some(text.clone().into_bytes()),
        _ => None,
    }
}

/// Milliseconds since the epoch.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// An HTTP/1.1 connection to the binding's data service through the gateways.
pub(crate) async fn upstream(caller: &Caller, name: &str) -> Result<SendRequest<Body>, Failure> {
    let tls = crate::bindings::connect(&caller.gateway, &caller.env, name)
        .await
        .map_err(|error| {
            tracing::warn!(
                environment = caller.env.id,
                binding = name,
                error,
                "gateway not reached"
            );
            Failure::unavailable("the data service is not reachable")
        })?;
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(|e| Failure::unavailable(e.to_string()))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(sender)
}

/// Sends a request and waits up to `limit` for the answer's head.
pub(crate) async fn send(
    sender: &mut SendRequest<Body>,
    request: Request<Body>,
    limit: Duration,
) -> Result<Response<Incoming>, Failure> {
    sender
        .ready()
        .await
        .map_err(|_| Failure::unavailable("the data service closed the connection"))?;
    tokio::time::timeout(limit, sender.send_request(request))
        .await
        .map_err(|_| Failure::new(504, "timeout", "the data service did not answer in time"))?
        .map_err(|e| Failure::unavailable(e.to_string()))
}

pub(crate) enum Read {
    TooLarge,
    Failed(String),
}

/// Reads a whole body of at most `limit` bytes.
pub(crate) async fn read_limited<B>(body: B, limit: usize) -> Result<Bytes, Read>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<BoxError>,
{
    match http_body_util::Limited::new(body, limit).collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(error) if error.is::<http_body_util::LengthLimitError>() => Err(Read::TooLarge),
        Err(error) => Err(Read::Failed(error.to_string())),
    }
}

/// The client connection with the bytes the proxy already read to route it put back in front.
pub(crate) struct Prefixed<S> {
    head: Vec<u8>,
    read: usize,
    inner: S,
}

impl<S> Prefixed<S> {
    /// `inner` with `head` (bytes already read from it) in front.
    pub(crate) const fn new(head: Vec<u8>, inner: S) -> Self {
        Self {
            head,
            read: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Prefixed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.read < self.head.len() {
            let n = buf.remaining().min(self.head.len() - self.read);
            let start = self.read;
            buf.put_slice(&self.head[start..start + n]);
            self.read += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Prefixed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_integers_become_strings() {
        let mut value = json!({
            "results": [{
                "columns": ["a", "b", "c"],
                "rows": [[9_007_199_254_740_991_i64, 9_007_199_254_740_992_i64, 1.5], [-9_007_199_254_740_992_i64, "x", null]],
                "meta": { "changes": 1, "last_row_id": 9_223_372_036_854_775_807_i64, "duration_ms": 0.1 },
            }],
        });
        exact_integers(&mut value);
        assert_eq!(
            value["results"][0]["rows"],
            json!([
                [9_007_199_254_740_991_i64, "9007199254740992", 1.5],
                ["-9007199254740992", "x", null]
            ])
        );
        assert_eq!(
            value["results"][0]["meta"]["last_row_id"],
            "9223372036854775807"
        );
    }

    #[test]
    fn discovery_describes_postgres_without_password() {
        let bindings = vec![
            Binding {
                name: "files".into(),
                kind: "bucket".into(),
                secret_access_key: "s".into(),
                ..Binding::default()
            },
            Binding {
                name: "db".into(),
                kind: "postgres".into(),
                database: "shop".into(),
                user: "shop_app".into(),
                password: "p".into(),
                ..Binding::default()
            },
        ];
        let value = discovery(&bindings);
        assert_eq!(
            value,
            json!({
                "version": 1,
                "bindings": {
                    "files": { "kind": "bucket" },
                    "db": { "kind": "postgres", "host": "db", "port": 5432, "database": "shop", "user": "shop_app" },
                },
            })
        );
        let response = postgres(&bindings[1], "role=owner&x=1");
        assert!(response.is_ok());
        // Found by the SDKs' contract tests: the userinfo was not escaped.
        assert_eq!(
            connection_string("db", "shop", "shop_app", "a b@c/d:e?f%"),
            "postgres://shop_app:a%20b%40c%2Fd%3Ae%3Ff%25@db:5432/shop?sslmode=disable"
        );
        assert_eq!(
            connection_string("db", "shop", "u", "Abc-1.2_3~"),
            "postgres://u:Abc-1.2_3~@db:5432/shop?sslmode=disable"
        );
        assert!(postgres(&bindings[1], "role=root").is_err());
    }
}
