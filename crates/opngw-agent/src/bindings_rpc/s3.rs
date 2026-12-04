//! Bucket calls of the SDK endpoint (R2-like), as S3 requests to the storage node signed with the
//! environment's access key for the bucket (ADR-0062/0063).
//!
//! Keys are the rest of the path, percent-decoded; `/` stays a separator. Custom metadata
//! travels as `x-opngw-meta-<name>` (S3's `x-amz-meta-<name>`). A `PUT` without
//! `content-length` (a streamed body) is stored in parts of 8 MiB (a multipart upload); a
//! shorter one in a single request.
//!
//! Conditions (R2's `onlyIf`): `if-match`, `if-none-match`, `if-unmodified-since` and
//! `if-modified-since` (IMF-fixdate, to the second). On `GET`/`HEAD` the storage node evaluates
//! them (`412`, or `304` for the last two). On `PUT` the proxy reads the current object,
//! evaluates them (RFC 9110's order; a date condition needs an existing object) and pins what it
//! read with the storage node's atomic `If-Match: "<etag>"` / `If-None-Match: *`, so an object
//! that changes in between fails with `412` too.

use std::fmt::Write as _;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper::header::{
    ACCEPT_RANGES, AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING,
    CONTENT_LANGUAGE, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, HOST, HeaderMap,
    HeaderName, HeaderValue, IF_MATCH, IF_MODIFIED_SINCE, IF_NONE_MATCH, IF_UNMODIFIED_SINCE,
    LAST_MODIFIED, RANGE,
};
use hyper::{Method, Request, Response, StatusCode};
use opngw_storage::sigv4;
use serde_json::json;

use super::{Body, Caller, Failure, empty, full, json_response, read_limited, send, upstream};
use crate::bindings::Binding;

/// Largest object (as S3 and the storage node).
const MAX_OBJECT: u64 = 5 << 30;
/// Size of the parts of a streamed upload.
const PART: usize = 8 << 20;
/// Longest key (as S3).
const MAX_KEY: usize = 1024;
/// Time for the storage node to start answering.
const ANSWER: Duration = Duration::from_secs(60);
/// Largest listing or error document read.
const DOCUMENT: usize = 8 << 20;
/// Region of the opngw buckets (ADR-0063).
const REGION: &str = "auto";
const META_SDK: &str = "x-opngw-meta-";
const META_S3: &str = "x-amz-meta-";
/// Headers of an object passed to the SDK as they are.
const OBJECT_HEADERS: [HeaderName; 10] = [
    CONTENT_TYPE,
    CONTENT_LENGTH,
    ETAG,
    LAST_MODIFIED,
    CONTENT_RANGE,
    ACCEPT_RANGES,
    CACHE_CONTROL,
    CONTENT_ENCODING,
    CONTENT_DISPOSITION,
    CONTENT_LANGUAGE,
];

/// `…/buckets/{name}/{rest}`.
pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    if rest == "objects" {
        if request.method() != Method::GET {
            return Err(super::method_not_allowed("GET"));
        }
        return list(caller, binding, request.uri().query().unwrap_or("")).await;
    }
    let Some(raw) = rest.strip_prefix("objects/") else {
        return Err(super::unknown());
    };
    let key = String::from_utf8(sigv4::percent_decode(raw))
        .map_err(|_| Failure::invalid("the key is not UTF-8"))?;
    if key.is_empty() || key.len() > MAX_KEY {
        return Err(Failure::invalid("a key has 1 to 1024 bytes"));
    }
    match *request.method() {
        Method::GET | Method::HEAD => get(request, caller, binding, &key).await,
        Method::PUT => put(request, caller, binding, &key).await,
        Method::DELETE => delete(caller, binding, &key).await,
        _ => Err(super::method_not_allowed("GET, HEAD, PUT, DELETE")),
    }
}

fn object_path(binding: &Binding, key: &str) -> String {
    format!(
        "/{}/{}",
        binding.bucket,
        sigv4::uri_encode(key.as_bytes(), false)
    )
}

/// `name=value&…` with S3's encoding.
fn query(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| {
            if v.is_empty() {
                (*k).to_owned()
            } else {
                format!("{k}={}", sigv4::uri_encode(v.as_bytes(), true))
            }
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// A request signed with the binding's key; the payload is not signed (the gateway connection
/// is authenticated and encrypted).
fn signed(
    binding: &Binding,
    method: Method,
    path: &str,
    query: &str,
    extra: &[(HeaderName, HeaderValue)],
    body: Body,
) -> Result<Request<Body>, Failure> {
    let now = sigv4::format_datetime(time::OffsetDateTime::now_utc());
    let value = |v: &str| HeaderValue::from_str(v).map_err(|e| Failure::invalid(e.to_string()));
    let mut headers = HeaderMap::new();
    headers.insert(HOST, value(&binding.name)?);
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_static(sigv4::UNSIGNED),
    );
    headers.insert("x-amz-date", value(&now)?);
    let authorization = sigv4::Signer::new(&binding.secret_access_key, &now, REGION).authorization(
        &binding.access_key_id,
        &sigv4::Request {
            method: &method,
            path,
            query,
            headers: &headers,
        },
        "host;x-amz-content-sha256;x-amz-date",
    );
    let uri = if query.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{query}")
    };
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers.iter().chain(extra.iter().map(|(n, v)| (n, v))) {
        builder = builder.header(name, value);
    }
    builder
        .header(AUTHORIZATION, authorization)
        .body(body)
        .map_err(|e| Failure::invalid(e.to_string()))
}

/// The text of the first `<tag>…</tag>`, unescaped.
fn tag(xml: &str, name: &str) -> Option<String> {
    tags(xml, name).into_iter().next().map(unescape)
}

/// The raw contents of every `<tag>…</tag>` (not nested in itself).
fn tags<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(&after[..end]);
        rest = &after[end + close.len()..];
    }
    out
}

fn unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        let Some(end) = after.find(';') else {
            out.push_str(&rest[i..]);
            return out;
        };
        let entity = &after[..end];
        let decoded = match entity {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => entity
                .strip_prefix("#x")
                .and_then(|h| u32::from_str_radix(h, 16).ok())
                .or_else(|| entity.strip_prefix('#').and_then(|d| d.parse().ok()))
                .and_then(char::from_u32),
        };
        if let Some(c) = decoded {
            out.push(c);
            rest = &after[end + 1..];
        } else {
            out.push('&');
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

/// What an S3 error means for the SDK.
fn failure(status: StatusCode, body: &[u8]) -> Failure {
    let text = String::from_utf8_lossy(body);
    let code = tag(&text, "Code").unwrap_or_default();
    let message = tag(&text, "Message").unwrap_or_else(|| status.to_string());
    match (status.as_u16(), code.as_str()) {
        (404, "NoSuchKey" | "") => Failure::new(404, "object_not_found", "no such object"),
        (404, "NoSuchUpload") => Failure::unavailable("the upload was cancelled"),
        (413, _) | (400, "EntityTooLarge") => {
            Failure::new(413, "too_large", "an object has at most 5 GiB")
        }
        (416, _) => Failure::new(416, "range_not_satisfiable", message),
        (412, _) => Failure::new(412, "precondition_failed", message),
        (400, "MetadataTooLarge") => Failure::new(413, "too_large", message),
        (400, _) => Failure::invalid(message),
        (403 | 404, _) => {
            tracing::warn!(%status, code, "the storage node refused the binding");
            Failure::unavailable("the storage refused the binding; redeploy the environment")
        }
        _ => Failure::unavailable(format!("the storage answered {status}")),
    }
}

/// Reads the error document of an answer and turns it into a failure.
async fn refused(response: Response<Incoming>) -> Failure {
    let status = response.status();
    let range = response.headers().get(CONTENT_RANGE).cloned();
    let body = read_limited(response.into_body(), DOCUMENT)
        .await
        .unwrap_or_else(|_| Bytes::new());
    let failure = failure(status, &body);
    match range.and_then(|r| r.to_str().ok().map(str::to_owned)) {
        Some(range) if status == StatusCode::RANGE_NOT_SATISFIABLE => {
            failure.with_header("content-range", range)
        }
        _ => failure,
    }
}

/// `GET`/`HEAD …/objects/{key}`: the object streamed with its headers; `Range` → `206`.
async fn get(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    key: &str,
) -> Result<Response<Body>, Failure> {
    let head = request.method() == Method::HEAD;
    // The storage node ignores a date it cannot read; the SDK hears about it instead.
    Conditions::read(request.headers())?;
    let extra: Vec<(HeaderName, HeaderValue)> = [
        RANGE,
        IF_MATCH,
        IF_NONE_MATCH,
        IF_UNMODIFIED_SINCE,
        IF_MODIFIED_SINCE,
    ]
    .into_iter()
    .filter_map(|name| {
        let value = request.headers().get(&name)?.clone();
        Some((name, value))
    })
    .collect();
    let method = if head { Method::HEAD } else { Method::GET };
    let upstream_request = signed(
        binding,
        method,
        &object_path(binding, key),
        "",
        &extra,
        empty(),
    )?;
    let mut sender = upstream(caller, &binding.name).await?;
    let response = send(&mut sender, upstream_request, ANSWER).await?;
    let status = response.status();
    if !matches!(status.as_u16(), 200 | 206 | 304) {
        return Err(refused(response).await);
    }
    let mut builder = Response::builder().status(status);
    for name in &OBJECT_HEADERS {
        if let Some(value) = response.headers().get(name) {
            builder = builder.header(name, value);
        }
    }
    for (name, value) in response.headers() {
        if let Some(rest) = name.as_str().strip_prefix(META_S3) {
            builder = builder.header(format!("{META_SDK}{rest}"), value);
        }
    }
    let body = if head || status == StatusCode::NOT_MODIFIED {
        empty()
    } else {
        response.into_body().map_err(Into::into).boxed()
    };
    builder
        .body(body)
        .map_err(|e| Failure::unavailable(e.to_string()))
}

/// The object headers a `PUT` passes on: content type and custom metadata.
fn object_headers(headers: &HeaderMap) -> Result<Vec<(HeaderName, HeaderValue)>, Failure> {
    let mut out = Vec::new();
    for (name, value) in headers {
        if *name == CONTENT_TYPE
            || *name == CACHE_CONTROL
            || *name == CONTENT_DISPOSITION
            || *name == CONTENT_ENCODING
            || *name == CONTENT_LANGUAGE
        {
            out.push((name.clone(), value.clone()));
        } else if let Some(rest) = name.as_str().strip_prefix(META_SDK) {
            let name = HeaderName::from_bytes(format!("{META_S3}{rest}").as_bytes())
                .map_err(|_| Failure::invalid("invalid metadata name"))?;
            out.push((name, value.clone()));
        }
    }
    Ok(out)
}

/// `PUT …/objects/{key}` → `{"key", "size", "etag"}`.
async fn put(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    key: &str,
) -> Result<Response<Body>, Failure> {
    let (parts, mut body) = request.into_parts();
    let mut headers = object_headers(&parts.headers)?;
    let conditions = Conditions::read(&parts.headers)?;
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
    let path = object_path(binding, key);
    let mut sender = upstream(caller, &binding.name).await?;
    let mut pin = None;
    if !conditions.is_empty() {
        let current = current(&mut sender, binding, &path).await?;
        if !conditions.hold(current.as_ref()) {
            return Err(Failure::new(
                412,
                "precondition_failed",
                "a condition of the upload does not hold",
            ));
        }
        pin = Some(match current {
            Some(object) => (IF_MATCH, header_value(&format!("\"{}\"", object.etag))?),
            None => (IF_NONE_MATCH, HeaderValue::from_static("*")),
        });
    }
    let (size, etag) = if let Some(length) = length {
        if length > MAX_OBJECT {
            return Err(Failure::new(
                413,
                "too_large",
                "an object has at most 5 GiB",
            ));
        }
        let stream = body.map_err(Into::into).boxed();
        headers.extend(pin);
        (
            length,
            put_once(&mut sender, binding, &path, headers, stream, length).await?,
        )
    } else {
        let (first, ended) = fill(&mut body).await?;
        if ended {
            let size = first.len() as u64;
            headers.extend(pin);
            (
                size,
                put_once(&mut sender, binding, &path, headers, full(first), size).await?,
            )
        } else {
            // The pin goes with the completion, where the storage node decides.
            multipart(&mut sender, binding, &path, headers, pin, first, &mut body).await?
        }
    };
    Ok(json_response(
        200,
        &json!({ "key": key, "size": size, "etag": etag.trim_matches('"') }),
    ))
}

fn header_value(value: &str) -> Result<HeaderValue, Failure> {
    HeaderValue::from_str(value).map_err(|e| Failure::unavailable(e.to_string()))
}

/// The conditions of a request: entity tag lists and dates (seconds since the epoch).
#[derive(Debug, Default)]
struct Conditions {
    if_match: Option<String>,
    if_none_match: Option<String>,
    unmodified_since: Option<i64>,
    modified_since: Option<i64>,
}

/// The current object as a conditional upload sees it.
#[derive(Debug)]
struct Current {
    etag: String,
    /// Upload time, seconds since the epoch.
    modified: i64,
}

/// An IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`) in seconds since the epoch.
fn http_date(text: &str) -> Option<i64> {
    let format = time::format_description::parse_borrowed::<1>(
        "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT",
    )
    .ok()?;
    time::PrimitiveDateTime::parse(text.trim(), &format)
        .ok()
        .map(|t| t.assume_utc().unix_timestamp())
}

/// Whether an `If-Match` / `If-None-Match` list (`*`, `"a", W/"b"`) names this entity tag.
fn etag_listed(list: &str, etag: &str) -> bool {
    list.split(',').any(|candidate| {
        let candidate = candidate.trim();
        let candidate = candidate.strip_prefix("W/").unwrap_or(candidate);
        candidate == "*" || candidate.trim_matches('"') == etag
    })
}

impl Conditions {
    fn read(headers: &HeaderMap) -> Result<Self, Failure> {
        let text = |name: &HeaderName| -> Result<Option<String>, Failure> {
            headers
                .get(name)
                .map(|v| {
                    v.to_str()
                        .map(str::to_owned)
                        .map_err(|_| Failure::invalid(format!("{name} is not ASCII")))
                })
                .transpose()
        };
        let date = |name: &HeaderName| -> Result<Option<i64>, Failure> {
            text(name)?
                .map(|v| {
                    http_date(&v).ok_or_else(|| {
                        Failure::invalid(format!(
                            "{name} is an HTTP date (Sun, 06 Nov 1994 08:49:37 GMT)"
                        ))
                    })
                })
                .transpose()
        };
        Ok(Self {
            if_match: text(&IF_MATCH)?,
            if_none_match: text(&IF_NONE_MATCH)?,
            unmodified_since: date(&IF_UNMODIFIED_SINCE)?,
            modified_since: date(&IF_MODIFIED_SINCE)?,
        })
    }

    fn is_empty(&self) -> bool {
        self.if_match.is_none()
            && self.if_none_match.is_none()
            && self.unmodified_since.is_none()
            && self.modified_since.is_none()
    }

    /// Whether an upload may replace `current` (`None`: no object), in RFC 9110's order: a date
    /// condition yields to the entity tag condition of its side; a date condition does not hold
    /// without an object.
    fn hold(&self, current: Option<&Current>) -> bool {
        if let Some(list) = &self.if_match {
            if !current.is_some_and(|c| etag_listed(list, &c.etag)) {
                return false;
            }
        } else if let Some(since) = self.unmodified_since
            && current.is_none_or(|c| c.modified > since)
        {
            return false;
        }
        if let Some(list) = &self.if_none_match {
            if current.is_some_and(|c| etag_listed(list, &c.etag)) {
                return false;
            }
        } else if let Some(since) = self.modified_since
            && current.is_none_or(|c| c.modified <= since)
        {
            return false;
        }
        true
    }
}

/// The object as it is now (`HEAD`), `None` when there is none.
async fn current(
    sender: &mut SendRequest<Body>,
    binding: &Binding,
    path: &str,
) -> Result<Option<Current>, Failure> {
    let request = signed(binding, Method::HEAD, path, "", &[], empty())?;
    let response = send(sender, request, ANSWER).await?;
    match response.status() {
        StatusCode::NOT_FOUND => Ok(None),
        status if status.is_success() => {
            let header = |name| {
                response
                    .headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned()
            };
            let modified = http_date(&header(LAST_MODIFIED))
                .ok_or_else(|| Failure::unavailable("the storage sent no last-modified"))?;
            Ok(Some(Current {
                etag: header(ETAG).trim_matches('"').to_owned(),
                modified,
            }))
        }
        _ => Err(refused(response).await),
    }
}

async fn put_once(
    sender: &mut SendRequest<Body>,
    binding: &Binding,
    path: &str,
    mut headers: Vec<(HeaderName, HeaderValue)>,
    body: Body,
    length: u64,
) -> Result<String, Failure> {
    headers.push((CONTENT_LENGTH, HeaderValue::from(length)));
    let request = signed(binding, Method::PUT, path, "", &headers, body)?;
    let response = send(sender, request, ANSWER).await?;
    if !response.status().is_success() {
        return Err(refused(response).await);
    }
    Ok(etag_of(&response))
}

fn etag_of(response: &Response<Incoming>) -> String {
    response
        .headers()
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

/// Reads the next part of a streamed body: at least [`PART`] bytes unless it ends first; and
/// whether it ended.
async fn fill(body: &mut Incoming) -> Result<(Bytes, bool), Failure> {
    let mut part = Vec::new();
    while part.len() < PART {
        match body.frame().await {
            None => return Ok((part.into(), true)),
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    part.extend_from_slice(&data);
                }
            }
            Some(Err(e)) => return Err(Failure::invalid(format!("the body broke off: {e}"))),
        }
    }
    Ok((part.into(), false))
}

/// A streamed body of unknown length, in parts; the upload is aborted on any failure.
async fn multipart(
    sender: &mut SendRequest<Body>,
    binding: &Binding,
    path: &str,
    headers: Vec<(HeaderName, HeaderValue)>,
    pin: Option<(HeaderName, HeaderValue)>,
    first: Bytes,
    body: &mut Incoming,
) -> Result<(u64, String), Failure> {
    let request = signed(
        binding,
        Method::POST,
        path,
        &query(&[("uploads", "")]),
        &headers,
        empty(),
    )?;
    let response = send(sender, request, ANSWER).await?;
    if !response.status().is_success() {
        return Err(refused(response).await);
    }
    let document = read_limited(response.into_body(), DOCUMENT)
        .await
        .unwrap_or_else(|_| Bytes::new());
    let upload = tag(&String::from_utf8_lossy(&document), "UploadId")
        .ok_or_else(|| Failure::unavailable("the storage started no upload"))?;
    let result = upload_parts(sender, binding, path, &upload, pin, first, body).await;
    if result.is_err() {
        let abort = signed(
            binding,
            Method::DELETE,
            path,
            &query(&[("uploadId", &upload)]),
            &[],
            empty(),
        );
        if let Ok(abort) = abort {
            let _ = send(sender, abort, ANSWER).await;
        }
    }
    result
}

async fn upload_parts(
    sender: &mut SendRequest<Body>,
    binding: &Binding,
    path: &str,
    upload: &str,
    pin: Option<(HeaderName, HeaderValue)>,
    first: Bytes,
    body: &mut Incoming,
) -> Result<(u64, String), Failure> {
    let mut parts = Vec::new();
    let mut total = 0u64;
    let (mut chunk, mut ended) = (first, false);
    loop {
        if !chunk.is_empty() {
            total += chunk.len() as u64;
            if total > MAX_OBJECT {
                return Err(Failure::new(
                    413,
                    "too_large",
                    "an object has at most 5 GiB",
                ));
            }
            let number = (parts.len() + 1).to_string();
            let length = chunk.len() as u64;
            let request = signed(
                binding,
                Method::PUT,
                path,
                &query(&[("partNumber", &number), ("uploadId", upload)]),
                &[(CONTENT_LENGTH, HeaderValue::from(length))],
                full(chunk),
            )?;
            let response = send(sender, request, ANSWER).await?;
            if !response.status().is_success() {
                return Err(refused(response).await);
            }
            parts.push((number, etag_of(&response)));
        }
        if ended {
            break;
        }
        (chunk, ended) = fill(body).await?;
    }
    let mut document = String::from("<CompleteMultipartUpload>");
    for (number, etag) in &parts {
        let _ = write!(
            document,
            "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
            etag.replace('&', "&amp;").replace('<', "&lt;")
        );
    }
    document.push_str("</CompleteMultipartUpload>");
    let length = document.len() as u64;
    let mut headers = vec![
        (CONTENT_LENGTH, HeaderValue::from(length)),
        (CONTENT_TYPE, HeaderValue::from_static("application/xml")),
    ];
    headers.extend(pin);
    let request = signed(
        binding,
        Method::POST,
        path,
        &query(&[("uploadId", upload)]),
        &headers,
        full(document),
    )?;
    let response = send(sender, request, ANSWER).await?;
    let status = response.status();
    let answer = read_limited(response.into_body(), DOCUMENT)
        .await
        .unwrap_or_else(|_| Bytes::new());
    let text = String::from_utf8_lossy(&answer);
    // S3 can report a failed completion inside a 200 answer.
    if !status.is_success() || text.contains("<Error>") {
        return Err(failure(
            if status.is_success() {
                StatusCode::BAD_GATEWAY
            } else {
                status
            },
            &answer,
        ));
    }
    Ok((total, tag(&text, "ETag").unwrap_or_default()))
}

/// `DELETE …/objects/{key}` → `204`, also for a missing object.
async fn delete(caller: &Caller, binding: &Binding, key: &str) -> Result<Response<Body>, Failure> {
    let request = signed(
        binding,
        Method::DELETE,
        &object_path(binding, key),
        "",
        &[],
        empty(),
    )?;
    let mut sender = upstream(caller, &binding.name).await?;
    let response = send(&mut sender, request, ANSWER).await?;
    if !response.status().is_success() && response.status() != StatusCode::NOT_FOUND {
        return Err(refused(response).await);
    }
    Response::builder()
        .status(204)
        .body(empty())
        .map_err(|e| Failure::unavailable(e.to_string()))
}

/// `GET …/objects?prefix=&delimiter=&cursor=&limit=` → `{"objects", "prefixes", "truncated",
/// "cursor"}`.
async fn list(caller: &Caller, binding: &Binding, raw: &str) -> Result<Response<Body>, Failure> {
    let mut prefix = String::new();
    let mut delimiter = String::new();
    let mut cursor = String::new();
    let mut limit = 1000u32;
    for (name, value) in url::form_urlencoded::parse(raw.as_bytes()) {
        match name.as_ref() {
            "prefix" => prefix = value.into_owned(),
            "delimiter" => delimiter = value.into_owned(),
            "cursor" => cursor = value.into_owned(),
            "limit" => {
                limit = value
                    .parse()
                    .ok()
                    .filter(|l| (1..=1000).contains(l))
                    .ok_or_else(|| Failure::invalid("limit is 1 to 1000"))?;
            }
            _ => {}
        }
    }
    let limit = limit.to_string();
    let mut pairs = vec![("list-type", "2"), ("max-keys", limit.as_str())];
    for (name, value) in [
        ("prefix", &prefix),
        ("delimiter", &delimiter),
        ("continuation-token", &cursor),
    ] {
        if !value.is_empty() {
            pairs.push((name, value.as_str()));
        }
    }
    let request = signed(
        binding,
        Method::GET,
        &format!("/{}", binding.bucket),
        &query(&pairs),
        &[],
        empty(),
    )?;
    let mut sender = upstream(caller, &binding.name).await?;
    let response = send(&mut sender, request, ANSWER).await?;
    if !response.status().is_success() {
        let failure = refused(response).await;
        // An unknown cursor is the caller's mistake.
        return Err(failure);
    }
    let document = read_limited(response.into_body(), DOCUMENT)
        .await
        .map_err(|_| Failure::unavailable("the listing was cut off"))?;
    Ok(json_response(
        200,
        &listing(&String::from_utf8_lossy(&document)),
    ))
}

/// The JSON of a `ListObjectsV2` answer.
fn listing(xml: &str) -> serde_json::Value {
    let objects: Vec<serde_json::Value> = tags(xml, "Contents")
        .into_iter()
        .map(|entry| {
            json!({
                "key": tag(entry, "Key").unwrap_or_default(),
                "size": tag(entry, "Size").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0),
                "etag": tag(entry, "ETag").unwrap_or_default().trim_matches('"'),
                "uploaded": tag(entry, "LastModified").unwrap_or_default(),
            })
        })
        .collect();
    let prefixes: Vec<String> = tags(xml, "CommonPrefixes")
        .into_iter()
        .filter_map(|entry| tag(entry, "Prefix"))
        .collect();
    let truncated = tag(xml, "IsTruncated").as_deref() == Some("true");
    let cursor = tag(xml, "NextContinuationToken").filter(|_| truncated);
    json!({
        "objects": objects,
        "prefixes": prefixes,
        "truncated": truncated,
        "cursor": cursor,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listings_become_json() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>a/</Prefix>
<Contents><Key>a/x &amp; y.txt</Key><LastModified>2026-12-03T10:00:00.000Z</LastModified><ETag>&quot;abc&quot;</ETag><Size>12</Size></Contents>
<Contents><Key>a/&#x4e2d;</Key><LastModified>2026-12-03T11:00:00.000Z</LastModified><ETag>"def-2"</ETag><Size>0</Size></Contents>
<CommonPrefixes><Prefix>a/sub/</Prefix></CommonPrefixes>
<IsTruncated>true</IsTruncated><NextContinuationToken>tok/en=</NextContinuationToken></ListBucketResult>"#;
        assert_eq!(
            listing(xml),
            json!({
                "objects": [
                    { "key": "a/x & y.txt", "size": 12, "etag": "abc", "uploaded": "2026-12-03T10:00:00.000Z" },
                    { "key": "a/\u{4e2d}", "size": 0, "etag": "def-2", "uploaded": "2026-12-03T11:00:00.000Z" },
                ],
                "prefixes": ["a/sub/"],
                "truncated": true,
                "cursor": "tok/en=",
            })
        );
        let done = listing("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>");
        assert_eq!(done["cursor"], serde_json::Value::Null);
        assert_eq!(done["objects"], json!([]));
    }

    #[test]
    fn storage_errors_map_to_codes() {
        let error = |status: u16, code: &str| {
            failure(
                StatusCode::from_u16(status).unwrap_or_else(|_| panic!()),
                format!("<Error><Code>{code}</Code><Message>m</Message></Error>").as_bytes(),
            )
        };
        assert_eq!(error(404, "NoSuchKey").code, "object_not_found");
        assert_eq!(error(416, "InvalidRange").code, "range_not_satisfiable");
        assert_eq!(error(416, "InvalidRange").status, 416);
        assert_eq!(error(403, "AccessDenied").code, "unavailable");
        assert_eq!(error(404, "NoSuchBucket").code, "unavailable");
        assert_eq!(error(400, "EntityTooLarge").code, "too_large");
        assert_eq!(error(400, "InvalidArgument").code, "invalid");
        assert_eq!(error(500, "InternalError").code, "unavailable");
    }

    #[test]
    fn requests_are_signed_for_the_bucket() {
        let binding = Binding {
            name: "files".into(),
            kind: "bucket".into(),
            bucket: "shop-production-files".into(),
            access_key_id: "OPNGWKEY".into(),
            secret_access_key: "secret".into(),
            ..Binding::default()
        };
        let path = object_path(&binding, "dir/a b+ü.txt");
        assert_eq!(path, "/shop-production-files/dir/a%20b%2B%C3%BC.txt");
        let request = signed(
            &binding,
            Method::GET,
            &path,
            &query(&[("partNumber", "1"), ("uploadId", "x/y")]),
            &[(RANGE, HeaderValue::from_static("bytes=0-1"))],
            empty(),
        )
        .unwrap_or_else(|_| panic!());
        assert_eq!(
            request.uri().to_string(),
            "/shop-production-files/dir/a%20b%2B%C3%BC.txt?partNumber=1&uploadId=x%2Fy"
        );
        let authorization = request.headers()[AUTHORIZATION]
            .to_str()
            .unwrap_or_default();
        assert!(authorization.starts_with("AWS4-HMAC-SHA256 Credential=OPNGWKEY/"));
        assert!(authorization.contains("/auto/s3/aws4_request"));
        assert_eq!(request.headers()[HOST], "files");
        assert_eq!(request.headers()[RANGE], "bytes=0-1");
        assert_eq!(
            request.headers()["x-amz-content-sha256"],
            "UNSIGNED-PAYLOAD"
        );
        assert_eq!(query(&[("uploads", "")]), "uploads");
    }

    #[test]
    fn upload_conditions_follow_rfc_9110() {
        let headers = |pairs: &[(HeaderName, &str)]| {
            let mut map = HeaderMap::new();
            for (name, value) in pairs {
                map.insert(
                    name.clone(),
                    HeaderValue::from_str(value).unwrap_or_else(|_| panic!()),
                );
            }
            Conditions::read(&map).unwrap_or_else(|_| panic!())
        };
        // 2026-12-03 10:00:00 UTC and one second either side.
        let at = http_date("Thu, 03 Dec 2026 10:00:00 GMT").unwrap_or_else(|| panic!());
        assert_eq!(at, 1_796_292_000);
        let current = Current {
            etag: "abc".into(),
            modified: at,
        };
        let some = Some(&current);
        assert!(headers(&[]).is_empty());
        assert!(headers(&[(IF_MATCH, "\"abc\"")]).hold(some));
        assert!(headers(&[(IF_MATCH, "\"x\", W/\"abc\"")]).hold(some));
        assert!(!headers(&[(IF_MATCH, "\"x\"")]).hold(some));
        assert!(!headers(&[(IF_MATCH, "*")]).hold(None));
        assert!(headers(&[(IF_MATCH, "*")]).hold(some));
        assert!(headers(&[(IF_NONE_MATCH, "*")]).hold(None));
        assert!(!headers(&[(IF_NONE_MATCH, "*")]).hold(some));
        assert!(!headers(&[(IF_NONE_MATCH, "\"abc\"")]).hold(some));
        assert!(headers(&[(IF_NONE_MATCH, "\"old\"")]).hold(some));
        let before = |d: &str| headers(&[(IF_UNMODIFIED_SINCE, d)]);
        let after = |d: &str| headers(&[(IF_MODIFIED_SINCE, d)]);
        assert!(before("Thu, 03 Dec 2026 10:00:00 GMT").hold(some));
        assert!(!before("Thu, 03 Dec 2026 09:59:59 GMT").hold(some));
        assert!(!before("Thu, 03 Dec 2026 10:00:00 GMT").hold(None));
        assert!(after("Thu, 03 Dec 2026 09:59:59 GMT").hold(some));
        assert!(!after("Thu, 03 Dec 2026 10:00:00 GMT").hold(some));
        assert!(!after("Thu, 03 Dec 2026 09:59:59 GMT").hold(None));
        // A date condition yields to the entity tag condition of its side.
        assert!(
            headers(&[
                (IF_MATCH, "\"abc\""),
                (IF_UNMODIFIED_SINCE, "Thu, 03 Dec 2026 09:00:00 GMT")
            ])
            .hold(some)
        );
        let mut bad = HeaderMap::new();
        bad.insert(IF_MODIFIED_SINCE, HeaderValue::from_static("yesterday"));
        assert!(Conditions::read(&bad).is_err());
    }

    #[test]
    fn metadata_and_object_headers_pass() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        headers.insert("x-opngw-meta-owner", HeaderValue::from_static("ada"));
        headers.insert("x-other", HeaderValue::from_static("no"));
        let out = object_headers(&headers).unwrap_or_else(|_| panic!());
        assert_eq!(out.len(), 2);
        assert!(
            out.iter()
                .any(|(n, v)| n == "x-amz-meta-owner" && v == "ada")
        );
    }
}
