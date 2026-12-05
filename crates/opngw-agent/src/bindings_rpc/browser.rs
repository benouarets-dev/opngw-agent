//! Browser bindings (opngw ADR-0130 §3): every `/v1/browser/{name}/…` request goes on to the
//! runner of this host over the Unix socket in the directory both share, with the environment,
//! and the binding's settings (tenant and limits); WebSocket upgrades (the sessions' CDP) are
//! joined. The runner starts and stops the browsers; this process has no Docker.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HOST, HeaderValue};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;

use super::{Body, Caller, Failure, empty};
use crate::bindings::Binding;

/// The proxy's shared directory, set once when it starts.
static DIR: OnceLock<PathBuf> = OnceLock::new();

/// Remembers the proxy's shared directory (the configuration file's).
pub(crate) fn set_dir(dir: &Path) {
    let _ = DIR.set(dir.to_path_buf());
}

/// Headers the runner reads (and that a caller cannot set: they are replaced).
pub(crate) const ENVIRONMENT_HEADER: &str = "x-opngw-environment";
pub(crate) const SETTINGS_HEADER: &str = "x-opngw-browser-settings";

/// `ANY /v1/browser/{name}/{rest}`: on to the runner as `/{rest}` with the query.
pub(crate) async fn serve(
    mut request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let socket = DIR
        .get()
        .map(|d| d.join(crate::browser::SOCKET))
        .ok_or_else(|| Failure::unavailable("browsers are not available on this host"))?;
    let upgrade = is_upgrade(request.headers()).then(|| hyper::upgrade::on(&mut request));
    let (mut parts, body) = request.into_parts();
    let mut target = format!("/{rest}");
    if let Some(query) = parts.uri.query() {
        target.push('?');
        target.push_str(query);
    }
    parts.uri = target
        .parse()
        .map_err(|_| Failure::invalid("invalid path"))?;
    parts.version = hyper::Version::HTTP_11;
    let value = |text: &str| {
        HeaderValue::from_str(text).map_err(|_| Failure::invalid("a header value is not valid"))
    };
    parts.headers.insert(HOST, value("browser")?);
    parts
        .headers
        .insert(ENVIRONMENT_HEADER, value(&caller.env.id)?);
    parts
        .headers
        .insert(SETTINGS_HEADER, value(&binding.settings)?);
    if upgrade.is_some() {
        parts.headers.insert(CONNECTION, value("upgrade")?);
    }
    let body: Body = if upgrade.is_some() {
        empty()
    } else {
        body.map_err(Into::into).boxed()
    };
    let outgoing = Request::from_parts(parts, body);
    let unavailable = || Failure::unavailable("the runner's browsers are not reachable");
    let stream = tokio::net::UnixStream::connect(&socket)
        .await
        .map_err(|_| unavailable())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|_| unavailable())?;
    tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    let mut response = sender
        .send_request(outgoing)
        .await
        .map_err(|_| unavailable())?;
    let Some(upgrade) = upgrade else {
        return Ok(response.map(|b| b.map_err(Into::into).boxed()));
    };
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        return Ok(response.map(|b| b.map_err(Into::into).boxed()));
    }
    let upstream = hyper::upgrade::on(&mut response);
    tokio::spawn(async move {
        if let (Ok(client), Ok(server)) = (upgrade.await, upstream.await) {
            let (mut client, mut server) = (TokioIo::new(client), TokioIo::new(server));
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
        }
    });
    let mut out = Response::builder().status(StatusCode::SWITCHING_PROTOCOLS);
    for (name, value) in response.headers() {
        out = out.header(name, value);
    }
    out.body(empty())
        .map_err(|e| Failure::unavailable(e.to_string()))
}

/// Whether a request asks for a WebSocket.
pub(crate) fn is_upgrade(headers: &hyper::HeaderMap) -> bool {
    headers
        .get(hyper::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}
