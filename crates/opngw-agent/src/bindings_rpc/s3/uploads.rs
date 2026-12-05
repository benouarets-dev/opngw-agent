//! R2 multipart uploads of the bindings RPC (opngw ADR-0122 §9): Cloudflare's
//! `createMultipartUpload`, `resumeMultipartUpload`, `uploadPart`, `complete` and `abort`, as the
//! storage node's S3 multipart calls on the binding's bucket.
//!
//! - `POST …/uploads/{key}` with the object's headers (as a `PUT` takes them) → `{"upload_id"}`;
//! - `PUT …/uploads/{key}?upload_id=&part=N` with the part (streamed when it has a
//!   `content-length`, else read up to [`UNSIZED_PART`]) → `{"part", "etag"}`;
//! - `POST …/uploads/{key}?upload_id=` with `{"parts": [{"part", "etag"}]}` → the object as a
//!   `PUT` answers it (`{"key", "size", "etag", "version_id"}`);
//! - `DELETE …/uploads/{key}?upload_id=` → `204`.
//!
//! Part numbers are 1 to 10 000 and a part has at most 5 GiB, as R2's; the storage node checks
//! the rest (parts other than the last at least 5 MiB, the entity tags), as S3 does.

use std::fmt::Write as _;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};
use hyper::{Method, Request, Response};
use serde_json::{Value, json};

use super::{
    ANSWER, DOCUMENT, MAX_OBJECT, VERSION_SDK, failure, object_headers, object_path, query,
    refused, signed, tag, version_of, version_with_etag,
};
use crate::bindings::Binding;
use crate::bindings_rpc::{
    Body, Caller, Failure, Read, empty, full, json_response, read_limited, send, upstream,
};

/// Largest part without a `content-length` (it is read into memory first).
const UNSIZED_PART: usize = 128 << 20;
/// Highest part number (R2 and S3).
const MAX_PART: u32 = 10_000;
/// Largest completion document.
const COMPLETION: usize = 2 << 20;

/// The `upload_id` and `part` of a query (the last of each if repeated).
fn params(query: Option<&str>) -> (Option<String>, Option<String>) {
    let (mut upload, mut part) = (None, None);
    for (k, v) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        match &*k {
            "upload_id" => upload = Some(v.into_owned()),
            "part" => part = Some(v.into_owned()),
            _ => {}
        }
    }
    (upload.filter(|u| !u.is_empty() && u.len() <= 1024), part)
}

fn part_number(text: &str) -> Result<u32, Failure> {
    text.parse::<u32>()
        .ok()
        .filter(|n| (1..=MAX_PART).contains(n))
        .ok_or_else(|| Failure::invalid("a part number is 1 to 10000"))
}

/// `…/uploads/{key}`.
pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    key: &str,
) -> Result<Response<Body>, Failure> {
    let (upload, part) = params(request.uri().query());
    let path = object_path(binding, key);
    match (request.method().clone(), upload, part) {
        (Method::POST, None, None) => create(request, caller, binding, key, &path).await,
        (Method::PUT, Some(upload), Some(part)) => {
            let number = part_number(&part)?;
            upload_part(request, caller, binding, &path, &upload, number).await
        }
        (Method::POST, Some(upload), None) => {
            complete(request, caller, binding, key, &path, &upload).await
        }
        (Method::DELETE, Some(upload), None) => abort(caller, binding, &path, &upload).await,
        (Method::POST | Method::PUT | Method::DELETE, _, _) => Err(Failure::invalid(
            "upload calls: POST (create), PUT ?upload_id=&part=, POST ?upload_id= (complete), DELETE ?upload_id=",
        )),
        _ => Err(crate::bindings_rpc::method_not_allowed("POST, PUT, DELETE")),
    }
}

async fn create(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    key: &str,
    path: &str,
) -> Result<Response<Body>, Failure> {
    let headers = object_headers(request.headers())?;
    let mut sender = upstream(caller, &binding.name).await?;
    let request = signed(
        binding,
        Method::POST,
        path,
        &query(&[("uploads", "")]),
        &headers,
        empty(),
    )?;
    let response = send(&mut sender, request, ANSWER).await?;
    if !response.status().is_success() {
        return Err(refused(response).await);
    }
    let document = read_limited(response.into_body(), DOCUMENT)
        .await
        .unwrap_or_else(|_| Bytes::new());
    let upload = tag(&String::from_utf8_lossy(&document), "UploadId")
        .ok_or_else(|| Failure::unavailable("the storage started no upload"))?;
    Ok(json_response(
        200,
        &json!({ "key": key, "upload_id": upload }),
    ))
}

async fn upload_part(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    path: &str,
    upload: &str,
    number: u32,
) -> Result<Response<Body>, Failure> {
    let (parts, body) = request.into_parts();
    let length = match parts.headers.get(CONTENT_LENGTH) {
        Some(value) => Some(
            value
                .to_str()
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| Failure::invalid("invalid content-length"))?,
        ),
        None => None,
    };
    let (body, length) = match length {
        Some(length) if length > MAX_OBJECT => {
            return Err(Failure::new(413, "too_large", "a part has at most 5 GiB"));
        }
        Some(length) => (body.map_err(Into::into).boxed(), length),
        None => {
            let bytes = read_limited(body, UNSIZED_PART)
                .await
                .map_err(|e| match e {
                    Read::TooLarge => Failure::new(
                        413,
                        "too_large",
                        "a part without content-length has at most 128 MiB",
                    ),
                    Read::Failed(e) => Failure::invalid(format!("the body broke off: {e}")),
                })?;
            let length = bytes.len() as u64;
            (full(bytes), length)
        }
    };
    let number = number.to_string();
    let mut sender = upstream(caller, &binding.name).await?;
    let request = signed(
        binding,
        Method::PUT,
        path,
        &query(&[("partNumber", &number), ("uploadId", upload)]),
        &[(CONTENT_LENGTH, HeaderValue::from(length))],
        body,
    )?;
    let response = send(&mut sender, request, ANSWER).await?;
    if !response.status().is_success() {
        return Err(refused(response).await);
    }
    let etag = super::etag_of(&response);
    Ok(json_response(
        200,
        &json!({ "part": number.parse::<u32>().unwrap_or_default(), "etag": etag.trim_matches('"') }),
    ))
}

/// The parts of a completion, sorted by number; each number once.
fn completion_parts(body: &[u8]) -> Result<Vec<(u32, String)>, Failure> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|_| Failure::invalid("the body is {\"parts\": [{\"part\", \"etag\"}]}"))?;
    let mut parts = Vec::new();
    for p in value
        .get("parts")
        .and_then(Value::as_array)
        .ok_or_else(|| Failure::invalid("parts is a list"))?
    {
        let number = p
            .get("part")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| (1..=MAX_PART).contains(n))
            .ok_or_else(|| Failure::invalid("a part number is 1 to 10000"))?;
        let etag = p
            .get("etag")
            .and_then(Value::as_str)
            .filter(|e| !e.is_empty() && e.len() <= 256)
            .ok_or_else(|| Failure::invalid("a part needs its etag"))?;
        parts.push((number, etag.trim_matches('"').to_owned()));
    }
    if parts.is_empty() {
        return Err(Failure::invalid("a completion needs at least one part"));
    }
    parts.sort_by_key(|(n, _)| *n);
    if parts.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(Failure::invalid("a part number is listed twice"));
    }
    Ok(parts)
}

fn completion_document(parts: &[(u32, String)]) -> String {
    let mut document = String::from("<CompleteMultipartUpload>");
    for (number, etag) in parts {
        let _ = write!(
            document,
            "<Part><PartNumber>{number}</PartNumber><ETag>\"{}\"</ETag></Part>",
            etag.replace('&', "&amp;").replace('<', "&lt;")
        );
    }
    document.push_str("</CompleteMultipartUpload>");
    document
}

async fn complete(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    key: &str,
    path: &str,
    upload: &str,
) -> Result<Response<Body>, Failure> {
    let body = read_limited(request.into_body(), COMPLETION)
        .await
        .map_err(|_| Failure::invalid("the completion is at most 2 MiB of JSON"))?;
    let parts = completion_parts(&body)?;
    let document = completion_document(&parts);
    let mut sender = upstream(caller, &binding.name).await?;
    let request = signed(
        binding,
        Method::POST,
        path,
        &query(&[("uploadId", upload)]),
        &[
            (CONTENT_LENGTH, HeaderValue::from(document.len() as u64)),
            (CONTENT_TYPE, HeaderValue::from_static("application/xml")),
        ],
        full(document),
    )?;
    let response = send(&mut sender, request, ANSWER).await?;
    let status = response.status();
    let version = version_of(&response);
    let answer = read_limited(response.into_body(), DOCUMENT)
        .await
        .unwrap_or_else(|_| Bytes::new());
    let text = String::from_utf8_lossy(&answer);
    // S3 can report a failed completion inside a 200 answer.
    if !status.is_success() || text.contains("<Error>") {
        return Err(failure(
            if status.is_success() {
                hyper::StatusCode::BAD_GATEWAY
            } else {
                status
            },
            &answer,
        ));
    }
    let etag = tag(&text, "ETag").unwrap_or_default();
    let version = match version {
        Some(version) => Some(version),
        None => version_with_etag(&mut sender, binding, path, &etag).await,
    };
    // The size of the object the parts made.
    let head = signed(binding, Method::HEAD, path, "", &[], empty())?;
    let size = match send(&mut sender, head, ANSWER).await {
        Ok(r) if r.status().is_success() => r
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok()),
        _ => None,
    };
    let mut response = json_response(
        200,
        &json!({
            "key": key,
            "size": size,
            "etag": etag.trim_matches('"'),
            "version_id": version,
        }),
    );
    if let Some(version) = version.and_then(|v| HeaderValue::from_str(&v).ok()) {
        response.headers_mut().insert(VERSION_SDK, version);
    }
    Ok(response)
}

async fn abort(
    caller: &Caller,
    binding: &Binding,
    path: &str,
    upload: &str,
) -> Result<Response<Body>, Failure> {
    let mut sender = upstream(caller, &binding.name).await?;
    let request = signed(
        binding,
        Method::DELETE,
        path,
        &query(&[("uploadId", upload)]),
        &[],
        empty(),
    )?;
    let response = send(&mut sender, request, ANSWER).await?;
    // An upload that is gone already is aborted (R2 answers abort() of a finished upload too).
    if response.status().is_success() || response.status() == hyper::StatusCode::NOT_FOUND {
        return Ok(Response::builder()
            .status(204)
            .body(empty())
            .unwrap_or_else(|_| Response::new(empty())));
    }
    Err(refused(response).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_queries_are_read() {
        assert_eq!(
            params(Some("upload_id=a%2Fb&part=3")),
            (Some("a/b".to_owned()), Some("3".to_owned()))
        );
        assert_eq!(params(Some("upload_id=")), (None, None));
        assert!(part_number("0").is_err());
        assert!(part_number("10001").is_err());
        assert_eq!(part_number("10000").ok(), Some(10_000));
    }

    #[test]
    fn completions_are_sorted_and_checked() {
        let parts = completion_parts(
            br#"{"parts": [{"part": 2, "etag": "\"b\""}, {"part": 1, "etag": "a"}]}"#,
        )
        .unwrap();
        assert_eq!(parts, vec![(1, "a".to_owned()), (2, "b".to_owned())]);
        assert_eq!(
            completion_document(&parts),
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"a\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>\"b\"</ETag></Part></CompleteMultipartUpload>"
        );
        assert!(completion_parts(br#"{"parts": []}"#).is_err());
        assert!(
            completion_parts(br#"{"parts": [{"part": 1, "etag": "a"}, {"part": 1, "etag": "b"}]}"#)
                .is_err()
        );
        assert!(completion_parts(br#"{"parts": [{"part": 1}]}"#).is_err());
    }
}
