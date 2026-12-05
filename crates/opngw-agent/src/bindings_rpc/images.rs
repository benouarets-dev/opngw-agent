//! Image bindings (opngw ADR-0131 §2): transformations like Cloudflare's `images` binding. The
//! call goes over the binding's mutual-TLS connection to the gateways' bindings listener, which
//! passes it to the control plane's bindings API, where `opngw-images` runs it; the proxy names
//! the environment in the path. No token: the calls reach no tenant data, and the control plane
//! checks that the environment's live deployment has the binding.
//!
//! - `POST /v1/images/{name}/info`, body: the image → `{format, fileSize, width, height}`
//! - `POST /v1/images/{name}/transform`, `multipart/form-data` (`options`, `image`, `draw-<n>`)
//!   → the image with `content-type`, `x-opngw-images-width` and `x-opngw-images-height`;
//!   errors carry `images_<Cloudflare's code>`

use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{ACCEPT, CONTENT_LENGTH, CONTENT_TYPE, HOST, WARNING};
use hyper::{Method, Request, Response};

use super::{Body, Caller, ERROR_HEADER, Failure, Read, full, read_limited};
use crate::bindings::Binding;

/// Largest request: an image of 100 MB (Cloudflare's limit) with overlays and options.
const MAX_REQUEST: usize = 100_000_000 + (16 << 20);
/// Largest answer: a transformed image.
const MAX_RESPONSE: usize = 128 << 20;
/// Time for the control plane's answer (a transformation may take 30 s).
const TIMEOUT: Duration = Duration::from_secs(45);

// A full-size (100 MB) image must fit both limits.
const _: () = assert!(MAX_REQUEST > 100_000_000 && MAX_RESPONSE > 100_000_000);

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    if !matches!(rest, "info" | "transform") {
        return Err(unknown());
    }
    if request.method() != Method::POST {
        return Err(Failure::new(405, "method_not_allowed", "use POST")
            .with_header("allow", "POST".to_owned()));
    }
    let content_type = request.headers().get(CONTENT_TYPE).cloned();
    let accept = request.headers().get(ACCEPT).cloned();
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "images_9402", "the image is larger than 100 MB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let path = format!(
        "/v1/environments/{}/images/{}/{rest}",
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
    if let Some(value) = accept {
        upstream = upstream.header(ACCEPT, value);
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
        "x-opngw-images-width",
        "x-opngw-images-height",
    ] {
        if let Some(value) = parts.headers.get(name) {
            answer = answer.header(name, value);
        }
    }
    for value in parts.headers.get_all(WARNING) {
        answer = answer.header(WARNING, value);
    }
    answer
        .body(full(bytes))
        .map_err(|e| Failure::unavailable(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_calls_have_their_code() {
        assert_eq!(unknown().code, "unknown_call");
    }
}
