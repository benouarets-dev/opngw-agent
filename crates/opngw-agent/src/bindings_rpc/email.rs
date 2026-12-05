//! Email bindings (opngw ADR-0108 §8): mail sent through the tenant's verified domains, like
//! Cloudflare's `send_email` binding. The call goes over the binding's mutual-TLS connection to
//! the gateways' bindings listener, which passes it to the control plane's bindings API; the proxy
//! names the environment in the path and proves it with the environment's email token, which only
//! it holds. The control plane checks the binding's allowed senders and destinations, the
//! suppression list and the limits; its answer (status, JSON body, `x-opngw-error`,
//! `Retry-After`, `Idempotent-Replayed`) comes back unchanged.
//!
//! - `POST /v1/email/{name}/send` with Cloudflare's builder message (`from`, `to`, `subject`,
//!   `text`, `html`, `attachments`, …) and `POST /v1/email/{name}/send_raw` with
//!   `{from, recipients, mime_message}` (opngw ADR-0117), optional `Idempotency-Key` → `200`
//!   with `{message_id, queued, suppressed_recipients}`; errors carry Cloudflare's `E_…` codes
//! - deprecated (removed in opngw 0.3.0): `POST /v1/email/{name}/messages` with a message (`from`, `to`, `subject`, `text`, `html`,
//!   …) or a raw one (`from`, `to`, `raw` as base64), optional `Idempotency-Key` → `202` (`200`
//!   on a replay) with the message
//! - `GET /v1/email/{name}/messages/{id}` → the message and its delivery events

use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST, RETRY_AFTER};
use hyper::{Method, Request, Response};

use super::{Body, Caller, ERROR_HEADER, Failure, Read, full, read_limited};
use crate::bindings::Binding;

/// Largest request: a message of 25 MiB (Cloudflare's limit), base64 in JSON.
const MAX_REQUEST: usize = 50 << 20;
/// Largest answer (a message view with its events).
const MAX_RESPONSE: usize = 256 << 10;
/// Time for the control plane's answer.
const TIMEOUT: Duration = Duration::from_secs(30);

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

fn method_not_allowed(allowed: &'static str) -> Failure {
    Failure::new(405, "method_not_allowed", format!("use {allowed}"))
        .with_header("allow", allowed.to_owned())
}

/// The method a call needs, after checking the path below the binding.
fn call(rest: &str) -> Result<Method, Failure> {
    let mut parts = rest.split('/');
    match parts.next() {
        Some("send" | "send_raw") if parts.next().is_none() => return Ok(Method::POST),
        Some("messages") => {}
        _ => return Err(unknown()),
    }
    match (parts.next(), parts.next()) {
        (None, _) => Ok(Method::POST),
        (Some(id), None)
            if !id.is_empty()
                && id.len() <= 64
                && id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') =>
        {
            Ok(Method::GET)
        }
        (Some(id), None) => Err(Failure::new(
            404,
            "message_not_found",
            format!("no message {id}"),
        )),
        _ => Err(unknown()),
    }
}

pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let method = call(rest)?;
    if request.method() != method {
        return Err(method_not_allowed(if method == Method::GET {
            "GET"
        } else {
            "POST"
        }));
    }
    if binding.caller.is_empty() || binding.token.is_empty() {
        return Err(Failure::unavailable(
            "the email binding has no credential; redeploy the environment",
        ));
    }
    let idempotency = request.headers().get("idempotency-key").cloned();
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "too_large", "the request is larger than 50 MiB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let path = format!(
        "/v1/environments/{}/email/{}/{rest}",
        binding.caller, binding.name
    );
    let mut upstream = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, "control")
        .header(AUTHORIZATION, format!("Bearer {}", binding.token))
        .header(CONTENT_TYPE, "application/json")
        .header(CONTENT_LENGTH, body.len());
    if let Some(key) = idempotency {
        upstream = upstream.header("idempotency-key", key);
    }
    let upstream = upstream
        .body(full(body))
        .map_err(|e| Failure::invalid(e.to_string()))?;
    let mut sender = super::upstream(caller, &binding.name).await?;
    let response = super::send(&mut sender, upstream, TIMEOUT).await?;
    let (parts, incoming) = response.into_parts();
    let bytes = read_limited(incoming, MAX_RESPONSE)
        .await
        .map_err(|_| Failure::unavailable("the control plane's answer could not be read"))?;
    let mut answer = Response::builder().status(parts.status);
    for name in [
        CONTENT_TYPE.as_str(),
        ERROR_HEADER,
        RETRY_AFTER.as_str(),
        "idempotent-replayed",
    ] {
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
        assert_eq!(call("messages").unwrap(), Method::POST);
        assert_eq!(call("send").unwrap(), Method::POST);
        assert_eq!(call("send_raw").unwrap(), Method::POST);
        assert_eq!(
            call("messages/0194f2c1-7b6e-7a1d-9f00-1c2d3e4f5a6b").unwrap(),
            Method::GET
        );
        for unknown in [
            "",
            "message",
            "messages/a/b",
            "other",
            "send/x",
            "send_raw/",
            "sendraw",
        ] {
            assert_eq!(call(unknown).unwrap_err().code, "unknown_call", "{unknown}");
        }
        for bad in ["messages/..", "messages/a%2Fb", "messages/xyz"] {
            assert_eq!(call(bad).unwrap_err().code, "message_not_found", "{bad}");
        }
    }

    #[test]
    fn a_message_of_25_mib_fits_base64_encoded() {
        let message = 25usize << 20;
        let base64 = message.div_ceil(3) * 4;
        assert!(base64 + (1 << 20) <= MAX_REQUEST);
    }
}
