//! The SDK endpoint of the bindings proxy, `http://opngw-bindings` (opngw ADR-0083, bindings RPC
//! version 1): discovery, SQLite queries (D1-like), bucket objects (R2-like), the PostgreSQL
//! accessor (Hyperdrive-like) and service bindings (opngw ADR-0087), over HTTP/1.1 or HTTP/2 with
//! prior knowledge.
//!
//! The proxy holds the environment's credentials; the SDK sends none. Every call that reaches a
//! data service goes over mutual TLS to the gateways' bindings listener, like the native
//! protocols.

#[cfg(test)]
mod e2e;
mod s3;
mod service;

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
    hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
        .serve_connection(TokioIo::new(io), service)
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
    let wanted = match kind {
        "sqlite" => "sqlite",
        "buckets" => "bucket",
        "postgres" => "postgres",
        "service" => "service",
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
            service::forward(request, caller, binding, &target).await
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
/// environment's token; integers beyond 2^53 - 1 come back as strings.
async fn sqlite(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
) -> Result<Response<Body>, Failure> {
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
    let upstream_request = Request::post(format!("/v1/databases/{}/query", binding.database_id))
        .header(HOST, &binding.name)
        .header(AUTHORIZATION, format!("Bearer {}", binding.token))
        .header(CONTENT_TYPE, "application/json")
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
struct Prefixed<S> {
    head: Vec<u8>,
    read: usize,
    inner: S,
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
