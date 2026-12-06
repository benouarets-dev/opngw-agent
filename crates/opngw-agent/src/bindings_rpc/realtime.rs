//! Realtime bindings (opngw ADR-0156 §4): TURN credentials, SFU calls and meetings of the
//! environment. The call goes over the binding's mutual-TLS connection to the gateways' bindings
//! listener, which passes it to the control plane's bindings API; the proxy names the environment
//! in the path and proves it with the environment's realtime token, which only it holds. The
//! answer (status, JSON body, `x-opngw-error`) comes back unchanged.
//!
//! - `POST /v1/realtime/{name}/turn/ice-servers {ttl?}` → `{iceServers}`
//! - `POST /v1/realtime/{name}/sfu/sessions/new`, `POST …/sfu/sessions/{id}/tracks/new`,
//!   `PUT …/renegotiate`, `PUT …/tracks/close`, `PUT …/tracks/update`, `GET …/sfu/sessions/{id}`
//! - `POST /v1/realtime/{name}/meetings`, `GET …/meetings/{id}`,
//!   `POST …/meetings/{id}/participants`, `POST …/meetings/{id}/participants/{pid}/token`

use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST};
use hyper::{Method, Request, Response};

use super::{Body, Caller, ERROR_HEADER, Failure, Read, full, read_limited};
use crate::bindings::Binding;

/// Largest request (SDP and JSON).
const MAX_REQUEST: usize = 256 << 10;
/// Largest answer.
const MAX_RESPONSE: usize = 256 << 10;
/// Time for the control plane's answer (SFU calls wait for the media node).
const TIMEOUT: Duration = Duration::from_secs(30);

/// The method a call needs, after checking the path below the binding.
fn call(rest: &str) -> Option<Method> {
    let parts: Vec<&str> = rest.split('/').collect();
    let id = |s: &str| {
        !s.is_empty() && s.len() <= 80 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    match parts.as_slice() {
        ["turn", "ice-servers"] | ["sfu", "sessions", "new"] | ["meetings"] => Some(Method::POST),
        ["sfu", "sessions", s] if id(s) => Some(Method::GET),
        ["sfu", "sessions", s, "tracks", "new"] if id(s) => Some(Method::POST),
        ["sfu", "sessions", s, "tracks", "close" | "update"] if id(s) => Some(Method::PUT),
        ["sfu", "sessions", s, "renegotiate"] if id(s) => Some(Method::PUT),
        ["meetings", m] if id(m) => Some(Method::GET),
        ["meetings", m, "participants"] if id(m) => Some(Method::POST),
        ["meetings", m, "participants", p, "token"] if id(m) && id(p) => Some(Method::POST),
        _ => None,
    }
}

pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let method = call(rest)
        .ok_or_else(|| Failure::new(404, "unknown_call", "no such call in bindings RPC v1"))?;
    if request.method() != method {
        return Err(
            Failure::new(405, "method_not_allowed", format!("use {method}"))
                .with_header("allow", method.to_string()),
        );
    }
    if binding.caller.is_empty() || binding.token.is_empty() {
        return Err(Failure::unavailable(
            "the realtime binding has no credential; redeploy the environment",
        ));
    }
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "too_large", "the request is larger than 256 KiB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let path = format!(
        "/v1/environments/{}/realtime/{}/{rest}",
        binding.caller, binding.name
    );
    let upstream = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, "control")
        .header(AUTHORIZATION, format!("Bearer {}", binding.token))
        .header(CONTENT_TYPE, "application/json")
        .header(CONTENT_LENGTH, body.len())
        .body(full(body))
        .map_err(|e| Failure::invalid(e.to_string()))?;
    let mut sender = super::upstream(caller, &binding.name).await?;
    let response = super::send(&mut sender, upstream, TIMEOUT).await?;
    let (parts, incoming) = response.into_parts();
    let bytes = read_limited(incoming, MAX_RESPONSE)
        .await
        .map_err(|_| Failure::unavailable("the control plane's answer could not be read"))?;
    let mut answer = Response::builder().status(parts.status);
    for name in [CONTENT_TYPE.as_str(), ERROR_HEADER] {
        if let Some(value) = parts.headers.get(name) {
            answer = answer.header(name, value);
        }
    }
    answer
        .body(full(bytes))
        .map_err(|e| Failure::unavailable(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calls_and_their_methods() {
        assert_eq!(call("turn/ice-servers"), Some(Method::POST));
        assert_eq!(call("sfu/sessions/new"), Some(Method::POST));
        assert_eq!(call("sfu/sessions/abc123"), Some(Method::GET));
        assert_eq!(call("sfu/sessions/abc123/tracks/new"), Some(Method::POST));
        assert_eq!(call("sfu/sessions/abc123/tracks/close"), Some(Method::PUT));
        assert_eq!(call("sfu/sessions/abc123/renegotiate"), Some(Method::PUT));
        assert_eq!(call("meetings"), Some(Method::POST));
        assert_eq!(call("meetings/0194-ab"), Some(Method::GET));
        assert_eq!(
            call("meetings/m1/participants/p1/token"),
            Some(Method::POST)
        );
        for bad in [
            "",
            "turn",
            "sfu/sessions/../x",
            "meetings/a/b",
            "sfu/sessions/a%2F/tracks/new",
        ] {
            assert_eq!(call(bad), None, "{bad}");
        }
    }
}
