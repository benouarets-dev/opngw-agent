//! Stream bindings (opngw ADR-0131 §5, §7): videos like Cloudflare's Workers `stream` binding.
//! The call goes over the binding's mutual-TLS connection to the gateways' bindings listener,
//! which passes it to the control plane's bindings API; the proxy names the environment in the
//! path and proves it with the environment's Stream token (`opngw-stream-token`), which only it
//! holds. The answer (status, body, content type, `x-opngw-error`) comes back unchanged.
//!
//! Below `/v1/stream/{name}/`, the query string kept:
//! - `POST upload`, `POST direct_upload`, `POST clip`, `GET videos`
//! - `GET|POST|DELETE videos/{id}`, `POST videos/{id}/token`, `GET|POST|DELETE
//!   videos/{id}/downloads`, `GET videos/{id}/captions`, `PUT|GET|DELETE
//!   videos/{id}/captions/{language}`, `GET videos/{id}/captions/{language}/vtt`, `POST
//!   videos/{id}/captions/{language}/generate`
//! - `GET|POST watermarks` (the POST as `multipart/form-data`), `GET|DELETE watermarks/{id}`

use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HOST, RETRY_AFTER};
use hyper::{Method, Request, Response};

use super::{Body, Caller, ERROR_HEADER, Failure, Read, full, read_limited};
use crate::bindings::Binding;

/// Largest request: JSON of 4 MiB, or a watermark image of 2 MiB with the form's overhead.
const MAX_REQUEST: usize = 4 << 20;
/// Largest answer (a video list, a caption file).
const MAX_RESPONSE: usize = 16 << 20;
/// Time for the control plane's answer.
const TIMEOUT: Duration = Duration::from_secs(30);

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

fn method_not_allowed(allowed: &'static str) -> Failure {
    Failure::new(405, "method_not_allowed", format!("use {allowed}"))
        .with_header("allow", allowed.to_owned())
}

/// One path segment the control plane takes as an id or a language: no dots alone, no
/// separators, nothing that needs escaping.
fn segment(part: &str) -> bool {
    !part.is_empty()
        && part.len() <= 128
        && part != "."
        && part != ".."
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// The methods a call allows, after checking the path below the binding.
fn allowed(rest: &str) -> Result<&'static str, Failure> {
    let parts: Vec<&str> = rest.split('/').collect();
    let methods = match parts.as_slice() {
        ["upload" | "direct_upload" | "clip"] => "POST",
        ["videos"] => "GET",
        ["watermarks"] => "GET, POST",
        ["videos", id] if segment(id) => "GET, POST, DELETE",
        ["videos", id, "token"] if segment(id) => "POST",
        ["videos", id, "downloads"] if segment(id) => "GET, POST, DELETE",
        ["videos", id, "captions"] if segment(id) => "GET",
        ["videos", id, "captions", language] if segment(id) && segment(language) => {
            "GET, PUT, DELETE"
        }
        ["videos", id, "captions", language, "vtt"] if segment(id) && segment(language) => "GET",
        ["videos", id, "captions", language, "generate"] if segment(id) && segment(language) => {
            "POST"
        }
        ["watermarks", id] if segment(id) => "GET, DELETE",
        _ => return Err(unknown()),
    };
    Ok(methods)
}

/// Checks the path and the method of a call.
fn call(method: &Method, rest: &str) -> Result<(), Failure> {
    let methods = allowed(rest)?;
    if methods.split(", ").any(|m| m == method.as_str()) {
        Ok(())
    } else {
        Err(method_not_allowed(methods))
    }
}

pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let method = request.method().clone();
    call(&method, rest)?;
    if binding.caller.is_empty() || binding.token.is_empty() {
        return Err(Failure::unavailable(
            "the stream binding has no credential; redeploy the environment",
        ));
    }
    let content_type = request.headers().get(CONTENT_TYPE).cloned();
    let query = request.uri().query().map(str::to_owned);
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "too_large", "the request is larger than 4 MiB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let mut path = format!(
        "/v1/environments/{}/stream/{}/{rest}",
        binding.caller, binding.name
    );
    if let Some(query) = query {
        path.push('?');
        path.push_str(&query);
    }
    let mut upstream = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, "control")
        .header(AUTHORIZATION, format!("Bearer {}", binding.token))
        .header(CONTENT_LENGTH, body.len());
    if let Some(value) = content_type {
        upstream = upstream.header(CONTENT_TYPE, value);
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
    for name in [CONTENT_TYPE.as_str(), ERROR_HEADER, RETRY_AFTER.as_str()] {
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
        let ok = [
            (Method::POST, "upload"),
            (Method::POST, "direct_upload"),
            (Method::POST, "clip"),
            (Method::GET, "videos"),
            (Method::GET, "videos/ea95132c15732412d22c1476fa83f27a"),
            (Method::POST, "videos/ea95132c15732412d22c1476fa83f27a"),
            (Method::DELETE, "videos/ea95132c15732412d22c1476fa83f27a"),
            (Method::POST, "videos/abc/token"),
            (Method::GET, "videos/abc/downloads"),
            (Method::POST, "videos/abc/downloads"),
            (Method::DELETE, "videos/abc/downloads"),
            (Method::GET, "videos/abc/captions"),
            (Method::PUT, "videos/abc/captions/en-US"),
            (Method::GET, "videos/abc/captions/en-US"),
            (Method::DELETE, "videos/abc/captions/de"),
            (Method::GET, "videos/abc/captions/de/vtt"),
            (Method::POST, "videos/abc/captions/de/generate"),
            (Method::GET, "watermarks"),
            (Method::POST, "watermarks"),
            (Method::GET, "watermarks/w1"),
            (Method::DELETE, "watermarks/w1"),
        ];
        for (method, rest) in ok {
            assert!(call(&method, rest).is_ok(), "{method} {rest}");
        }
        for unknown in [
            "",
            "uploads",
            "upload/x",
            "videos/",
            "videos/..",
            "videos/.",
            "videos/a%2Fb",
            "videos/a/b",
            "videos/a/captions/",
            "videos/a/captions/en/other",
            "watermarks/",
            "watermarks/a/b",
            "other",
        ] {
            assert_eq!(
                call(&Method::GET, unknown).unwrap_err().code,
                "unknown_call",
                "{unknown}"
            );
        }
        for (method, rest) in [
            (Method::GET, "upload"),
            (Method::POST, "videos"),
            (Method::PUT, "videos/abc"),
            (Method::GET, "videos/abc/token"),
            (Method::POST, "videos/abc/captions"),
            (Method::POST, "videos/abc/captions/en"),
            (Method::PUT, "watermarks"),
            (Method::POST, "watermarks/w1"),
        ] {
            assert_eq!(
                call(&method, rest).unwrap_err().code,
                "method_not_allowed",
                "{method} {rest}"
            );
        }
    }

    #[test]
    fn a_watermark_form_fits_the_request_limit() {
        const { assert!((2 << 20) + (64 << 10) <= MAX_REQUEST) };
    }
}
