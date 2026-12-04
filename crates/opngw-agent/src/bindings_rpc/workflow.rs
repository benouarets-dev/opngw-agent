//! Workflow bindings (opngw ADR-0091): instances of a workflow of the environment's application,
//! started and steered from code. The call goes over the binding's mutual-TLS connection to the
//! gateways' bindings listener, which passes it to the control plane's bindings API; the proxy
//! names the environment in the path and proves it with the environment's workflows token, which
//! only it holds. The control plane's answer (status, JSON body, `x-opngw-error`) comes back
//! unchanged.
//!
//! - `POST /v1/workflow/{name}/instances` `{"id"?, "params"?}` → `201 {"id", "status"}`
//! - `GET /v1/workflow/{name}/instances/{id}` → `{"id", "status", "output"?, "error"?}`
//! - `POST /v1/workflow/{name}/instances/{id}/{pause|resume|terminate|restart}` → `{"id", "status"}`
//! - `POST /v1/workflow/{name}/instances/{id}/events` `{"type", "payload"?}` → `204`

use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST};
use hyper::{Method, Request, Response};

use super::{Body, Caller, ERROR_HEADER, Failure, Read, full, read_limited};
use crate::bindings::Binding;

/// Largest request (params or a payload of 1 MiB, with room for the JSON around them).
const MAX_REQUEST: usize = (1 << 20) + (16 << 10);
/// Largest answer (an output of 1 MiB with the rest of the status).
const MAX_RESPONSE: usize = (1 << 20) + (64 << 10);
/// Time for the control plane's answer.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Longest instance id (Cloudflare's limit).
const MAX_ID: usize = 100;

/// Whether `id` can be an instance's id: 1–100 characters of `[A-Za-z0-9_-]`, not starting with
/// `-`.
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_ID
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

fn not_found(id: &str) -> Failure {
    Failure::new(404, "instance_not_found", format!("no instance {id}"))
}

fn method_not_allowed(allowed: &'static str) -> Failure {
    Failure::new(405, "method_not_allowed", format!("use {allowed}"))
        .with_header("allow", allowed.to_owned())
}

/// The method a call needs, after checking the path below the binding.
fn call(rest: &str) -> Result<Method, Failure> {
    let mut parts = rest.split('/');
    if parts.next() != Some("instances") {
        return Err(unknown());
    }
    match (parts.next(), parts.next(), parts.next()) {
        (None, ..) => Ok(Method::POST),
        (Some(id), None, _) => {
            if valid_id(id) {
                Ok(Method::GET)
            } else {
                Err(not_found(id))
            }
        }
        (Some(id), Some("pause" | "resume" | "terminate" | "restart" | "events"), None) => {
            if valid_id(id) {
                Ok(Method::POST)
            } else {
                Err(not_found(id))
            }
        }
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
            "the workflow binding has no credential; redeploy the environment",
        ));
    }
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "too_large", "the request is larger than 1 MiB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let path = format!(
        "/v1/environments/{}/workflows/{}/{rest}",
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
        assert_eq!(call("instances").unwrap(), Method::POST);
        assert_eq!(call("instances/order-7").unwrap(), Method::GET);
        for action in ["pause", "resume", "terminate", "restart", "events"] {
            assert_eq!(
                call(&format!("instances/order_7/{action}")).unwrap(),
                Method::POST
            );
        }
        for unknown in [
            "",
            "instance",
            "instances/a/b/c",
            "instances/a/stop",
            "other/a",
        ] {
            assert_eq!(call(unknown).unwrap_err().code, "unknown_call", "{unknown}");
        }
        for bad in [
            "instances/-a",
            "instances/a%2Fb",
            "instances/..",
            &format!("instances/{}", "a".repeat(101)),
        ] {
            assert_eq!(call(bad).unwrap_err().code, "instance_not_found", "{bad}");
        }
    }
}
