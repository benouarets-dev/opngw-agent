//! Media bindings (opngw ADR-0131 §7): video transformations like Cloudflare's Workers `media`
//! binding (resize, a frame, a spritesheet, the audio track). The call goes over the binding's
//! mutual-TLS connection to the gateways' bindings listener, which passes it to the control
//! plane's bindings API, where a transcoder job runs it; the proxy names the environment in the
//! path. No token: the calls reach no stored data, and the control plane checks that the
//! environment's live deployment has the binding.
//!
//! - `POST /v1/media/{name}/transform`, `multipart/form-data` (`options` as JSON
//!   `{"transform", "output"}`, `input` the media) → the output with `content-type`; errors carry
//!   `media_<Cloudflare's code>`

use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE, HOST};
use hyper::{Method, Request, Response};

use super::{Body, Caller, ERROR_HEADER, Failure, Read, full, read_limited};
use crate::bindings::Binding;

/// Largest request: an input of 100 MB (Cloudflare's limit) with the options and the form.
const MAX_REQUEST: usize = 100_000_000 + (4 << 20);
/// Largest answer: a transformed video.
const MAX_RESPONSE: usize = 200 << 20;
/// Time for the control plane's answer (a transcoder job may take 90 s).
const TIMEOUT: Duration = Duration::from_secs(120);

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

/// Checks the path and the method of a call.
fn call(method: &Method, rest: &str) -> Result<(), Failure> {
    if rest != "transform" {
        return Err(unknown());
    }
    if method != Method::POST {
        return Err(Failure::new(405, "method_not_allowed", "use POST")
            .with_header("allow", "POST".to_owned()));
    }
    Ok(())
}

pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    call(request.method(), rest)?;
    let content_type = request.headers().get(CONTENT_TYPE).cloned();
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "media_9402", "the input is larger than 100 MB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let path = format!(
        "/v1/environments/{}/media/{}/{rest}",
        caller.env.id, binding.name
    );
    let mut upstream = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(HOST, "control")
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
        assert!(call(&Method::POST, "transform").is_ok());
        for unknown in ["", "info", "transform/x", "transforms", "output"] {
            assert_eq!(
                call(&Method::POST, unknown).unwrap_err().code,
                "unknown_call",
                "{unknown}"
            );
        }
        for method in [Method::GET, Method::PUT, Method::DELETE] {
            assert_eq!(
                call(&method, "transform").unwrap_err().code,
                "method_not_allowed",
                "{method}"
            );
        }
    }

    #[test]
    fn a_full_size_input_fits_the_limits() {
        const { assert!(MAX_REQUEST > 100_000_000) };
        const { assert!(MAX_RESPONSE >= 200 << 20) };
    }
}
