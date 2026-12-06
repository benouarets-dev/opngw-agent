//! Containers of Durable Objects (opngw ADR-0136 §2): `ctx.container` of an isolate's object
//! calls `POST /v1/containers/{class}/{id}/{start|monitor|destroy|signal}`, which goes on to the
//! runner over the Unix socket in the directory both share, with the environment; and
//! `ANY /v1/containers/{class}/{id}/ports/{port}/{rest}`, which this process carries to the
//! container's address (the runner's answer) in the environment's network, where it is too.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HOST, HeaderValue};
use hyper::{Method, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::Value;

use super::{Body, Caller, Failure};
use crate::containers::{ENVIRONMENT_HEADER, SETTINGS_HEADER, SOCKET};

/// The proxy's shared directory, set once when it starts.
static DIR: OnceLock<PathBuf> = OnceLock::new();

/// Remembers the proxy's shared directory (the configuration file's).
pub(crate) fn set_dir(dir: &Path) {
    let _ = DIR.set(dir.to_path_buf());
}

/// Header of an answer that did not come from the container.
const ERROR: &str = "x-opngw-container-error";
/// How long a container may take to accept a connection.
const CONNECT: Duration = Duration::from_secs(3);

/// A request to the runner's containers.
async fn runner(
    path: &str,
    caller: &Caller,
    settings: Option<HeaderValue>,
    body: Body,
) -> Result<Response<Incoming>, Failure> {
    let socket = DIR
        .get()
        .map(|d| d.join(SOCKET))
        .ok_or_else(|| Failure::unavailable("containers are not available on this host"))?;
    let mut request = Request::post(path)
        .header(HOST, "containers")
        .header(
            ENVIRONMENT_HEADER,
            HeaderValue::from_str(&caller.env.id).map_err(|_| Failure::invalid("environment"))?,
        )
        .header("content-type", "application/json");
    if let Some(settings) = settings {
        request = request.header(SETTINGS_HEADER, settings);
    }
    let request = request
        .body(body)
        .map_err(|_| Failure::invalid("invalid request"))?;
    let unavailable = || Failure::unavailable("the runner's containers are not reachable");
    let stream = tokio::net::UnixStream::connect(&socket)
        .await
        .map_err(|_| unavailable())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|_| unavailable())?;
    tokio::spawn(connection);
    sender
        .send_request(request)
        .await
        .map_err(|_| unavailable())
}

/// `/v1/containers/{class}/{id}/…` (`rest` is after `containers/`).
pub(crate) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let mut parts = rest.splitn(3, '/');
    let (Some(class), Some(id), Some(op)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(Failure::new(404, "not_found", "no such path"));
    };
    let ok = |s: &str| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b == b'-')
    };
    if !ok(class) || !ok(id) {
        return Err(Failure::invalid("a class and an object id"));
    }
    let settings = request.headers().get(SETTINGS_HEADER).cloned();
    if let Some(port_rest) = op.strip_prefix("ports/") {
        let (port, path) = port_rest.split_once('/').unwrap_or((port_rest, ""));
        let port: u16 = port
            .parse()
            .ok()
            .filter(|p| *p > 0)
            .ok_or_else(|| Failure::invalid("a port is 1 to 65535"))?;
        let mut target = format!("/{path}");
        if let Some(query) = request.uri().query() {
            target.push('?');
            target.push_str(query);
        }
        return forward(request, caller, (class, id, port), &target).await;
    }
    if !matches!(op, "start" | "monitor" | "destroy" | "signal") {
        return Err(Failure::new(404, "not_found", "no such path"));
    }
    if request.method() != Method::POST {
        return Err(Failure::new(405, "method_not_allowed", "POST only"));
    }
    let body: Body = request.into_body().map_err(Into::into).boxed();
    let answer = runner(&format!("/{class}/{id}/{op}"), caller, settings, body).await?;
    Ok(answer.map(|b| b.map_err(Into::into).boxed()))
}

/// The request to the container's port, at its address in the environment's network.
async fn forward(
    request: Request<Incoming>,
    caller: &Caller,
    (class, id, port): (&str, &str, u16),
    target: &str,
) -> Result<Response<Body>, Failure> {
    let not_listening = |message: String| {
        Response::builder()
            .status(502)
            .header(ERROR, "not_listening")
            .body(super::full(message))
            .map_err(|_| Failure::unavailable("container"))
    };
    let answer = runner(
        &format!("/{class}/{id}/address"),
        caller,
        None,
        super::empty(),
    )
    .await?;
    if !answer.status().is_success() {
        return not_listening("the container is not running".into());
    }
    let bytes = answer
        .into_body()
        .collect()
        .await
        .map_err(|_| Failure::unavailable("the runner's containers are not reachable"))?
        .to_bytes();
    let address: std::net::IpAddr = serde_json::from_slice::<Value>(&bytes)
        .ok()
        .and_then(|v| v["address"].as_str().and_then(|a| a.parse().ok()))
        .ok_or_else(|| Failure::unavailable("the runner gave no address"))?;
    let stream = match tokio::time::timeout(
        CONNECT,
        tokio::net::TcpStream::connect((address, port)),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => return not_listening(format!("{error}")),
        Err(_) => return not_listening("connect timed out".into()),
    };
    let (mut sender, connection) =
        match hyper::client::conn::http1::handshake::<_, Body>(TokioIo::new(stream)).await {
            Ok(pair) => pair,
            Err(error) => return not_listening(format!("{error}")),
        };
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    let (mut parts, body) = request.into_parts();
    parts.uri = target
        .parse()
        .map_err(|_| Failure::invalid("invalid path"))?;
    parts.version = hyper::Version::HTTP_11;
    let names: Vec<_> = parts
        .headers
        .keys()
        .filter(|n| n.as_str().starts_with("x-opngw-"))
        .cloned()
        .collect();
    for name in names {
        parts.headers.remove(name);
    }
    parts.headers.remove(CONNECTION);
    if let Ok(host) = HeaderValue::from_str(&format!("{address}:{port}")) {
        parts.headers.insert(HOST, host);
    }
    let outgoing: Request<Body> = Request::from_parts(parts, body.map_err(Into::into).boxed());
    match sender.send_request(outgoing).await {
        Ok(response) => Ok(response.map(|b| b.map_err(Into::into).boxed())),
        Err(error) => not_listening(format!("{error}")),
    }
}
