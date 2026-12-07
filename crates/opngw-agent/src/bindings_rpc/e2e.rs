//! The SDK endpoint end to end, without Docker: the proxy's RPC → mutual TLS to a stand-in for
//! the gateways' bindings listener (which checks the client certificate and routes by SNI) →
//! a real storage node and database node.

// One scenario per service reads better as a whole than split into helpers.
#![allow(clippy::too_many_lines)]

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::{Body, BoxError, Caller};
use crate::bindings::{Binding, Config, Environment};

fn fail<E: std::fmt::Debug>(e: E) -> ! {
    panic!("{e:?}")
}

struct Setup {
    rpc: SocketAddr,
    _dir: Dir,
}

/// A directory removed at the end of the test.
struct Dir(std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn setup() -> Setup {
    setup_at("127.0.0.1:0").await
}

/// The proxy's RPC on `address`, in front of a real storage node and database node (each on a
/// free loopback port) behind a stand-in for the gateways' bindings listener.
async fn setup_at(address: &str) -> Setup {
    let dir = Dir(std::env::temp_dir().join(format!("opngw-bindings-rpc-{}", Uuid::new_v4())));
    let tenant = Uuid::new_v4();
    let storage = opngw_storage::Storage::open(&dir.0.join("storage"))
        .await
        .unwrap_or_else(|e| fail(e));
    storage
        .sync(
            vec![
                opngw_storage::Bucket {
                    id: Uuid::new_v4(),
                    name: "shop-production-files".into(),
                    tenant,
                    key: [7; 32],
                    chunk_key: [7; 32],
                    chunks: true,
                },
                opngw_storage::Bucket {
                    id: Uuid::new_v4(),
                    name: "shop-production-archive".into(),
                    tenant,
                    key: [8; 32],
                    chunk_key: [8; 32],
                    chunks: true,
                },
            ],
            vec![opngw_storage::AccessKey {
                id: "OPNGWTESTKEY".into(),
                secret: "test-secret".into(),
                tenant,
                buckets: vec![
                    "shop-production-files".into(),
                    "shop-production-archive".into(),
                ],
                write: true,
            }],
        )
        .await
        .unwrap_or_else(|e| fail(e));
    let storage_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let storage_address = storage_listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(storage_listener, opngw_storage::s3::router(storage)).await;
    });
    let archive = Binding {
        name: "archive".into(),
        kind: "bucket".into(),
        bucket: "shop-production-archive".into(),
        access_key_id: "OPNGWTESTKEY".into(),
        secret_access_key: "test-secret".into(),
        ..Binding::default()
    };
    enable_versioning(storage_address, &archive).await;
    let databases = opngw_database::Databases::open(
        &dir.0.join("databases"),
        opngw_database::Limits::default(),
    )
    .await
    .unwrap_or_else(|e| fail(e));
    let database_id = Uuid::new_v4();
    // A KV namespace and the environment's queue database (ADR-0090) are databases as well.
    let (kv_id, queues_id) = (Uuid::new_v4(), Uuid::new_v4());
    databases
        .sync(
            [
                (database_id, 1 << 20),
                (kv_id, 16 << 20),
                (queues_id, 16 << 20),
            ]
            .into_iter()
            .map(|(id, max_bytes)| opngw_database::DatabaseSpec {
                id,
                tenant,
                token_hashes: vec![opngw_database::token_hash("test-token")],
                max_bytes,
                restore: None,
                role: opngw_database::Role::default(),
                replication_token_hash: None,
            })
            .collect(),
        )
        .await;
    let database_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let database_address = database_listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(database_listener, opngw_database::router(databases)).await;
    });
    // The target of the service binding `payments`: another application's component that
    // echoes what reached it (ADR-0087).
    let service_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let service_address = service_listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(service_listener, axum::Router::new().fallback(echo)).await;
    });
    // The control plane's bindings API behind the workflow binding `checkout` (ADR-0091).
    let control_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let control_address = control_listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(control_listener, workflows().merge(emails())).await;
    });
    let pki = crate::testing::pki();
    // `down.binding.opngw` has no route: the gateway closes the connection as it does when no
    // instance of the target became ready.
    let gateway = crate::testing::gateway(
        &pki,
        vec![
            ("files.binding.opngw", storage_address),
            ("archive.binding.opngw", storage_address),
            ("cache.binding.opngw", database_address),
            ("config.binding.opngw", database_address),
            ("jobs.binding.opngw", database_address),
            ("jobs-dlq.binding.opngw", database_address),
            ("payments.binding.opngw", service_address),
            ("checkout.binding.opngw", control_address),
            ("mail.binding.opngw", control_address),
        ],
    )
    .await;
    let vectors = vector_store().await;
    let config = Config {
        gateway: gateway.to_string(),
        ca_pem: pki.ca_pem.clone(),
        environments: vec![Environment {
            application: "a".into(),
            environment: "production".into(),
            address: "127.0.0.1/8".into(),
            cert_pem: pki.environment.0.clone(),
            key_pem: pki.environment.1.clone(),
            object_hosts: Vec::new(),
            postgres_instances: vectors.iter().map(|v| v.0.clone()).collect(),
            socket: String::new(),
            bindings: vectors
                .into_iter()
                .map(|v| v.1)
                .chain([
                    Binding {
                        name: "files".into(),
                        kind: "bucket".into(),
                        bucket: "shop-production-files".into(),
                        access_key_id: "OPNGWTESTKEY".into(),
                        secret_access_key: "test-secret".into(),
                        ..Binding::default()
                    },
                    // Versioning enabled (opngw ADR-0107); `files` stays unversioned.
                    archive,
                    Binding {
                        name: "cache".into(),
                        kind: "sqlite".into(),
                        database_id: database_id.to_string(),
                        token: "test-token".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "gone".into(),
                        kind: "sqlite".into(),
                        database_id: Uuid::new_v4().to_string(),
                        token: "test-token".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "config".into(),
                        kind: "kv".into(),
                        database_id: kv_id.to_string(),
                        token: "test-token".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "jobs".into(),
                        kind: "queue".into(),
                        database_id: queues_id.to_string(),
                        token: "test-token".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "jobs-dlq".into(),
                        kind: "queue".into(),
                        database_id: queues_id.to_string(),
                        token: "test-token".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "payments".into(),
                        kind: "service".into(),
                        component: "api".into(),
                        caller: "a/production".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "down".into(),
                        kind: "service".into(),
                        component: "api".into(),
                        caller: "a/production".into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "mail".into(),
                        kind: "email".into(),
                        caller: "a/production".into(),
                        token: EMAIL_TOKEN.into(),
                        ..Binding::default()
                    },
                    Binding {
                        name: "checkout".into(),
                        kind: "workflow".into(),
                        component: "checkout".into(),
                        caller: "a/production".into(),
                        token: WORKFLOWS_TOKEN.into(),
                        ..Binding::default()
                    },
                    // The proxy answers the accessor from its configuration; nothing listens there.
                    Binding {
                        name: "db".into(),
                        kind: "postgres".into(),
                        database: "shop".into(),
                        user: "shop_app".into(),
                        password: "app p@ss/word".into(),
                        owner_user: "shop_owner".into(),
                        owner_password: "owner-secret".into(),
                        ..Binding::default()
                    },
                ])
                .collect(),
        }],
    };
    let state = crate::bindings::build(&config).unwrap_or_else(|e| fail(e));
    let env = state
        .by_address
        .values()
        .next()
        .cloned()
        .unwrap_or_else(|| fail("no environment"));
    let caller = Arc::new(Caller {
        gateway: state.gateway.clone(),
        env,
    });
    let listener = TcpListener::bind(address).await.unwrap_or_else(|e| fail(e));
    let rpc = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let caller = Arc::clone(&caller);
            tokio::spawn(super::serve(stream, Vec::new(), caller));
        }
    });
    Setup { rpc, _dir: dir }
}

/// The vector index `vectors` (opngw ADR-0126: cosine, 3 dimensions, a metadata index on
/// `genre`) when `OPNGW_TEST_VECTORIZE_STORE_URL` names a PostgreSQL database with pgvector **of its
/// own**: its store is that database, and the schema `opngw_vectorize` there is dropped first so
/// every run starts empty.
async fn vector_store() -> Option<(crate::bindings::PostgresInstance, Binding)> {
    let text = std::env::var("OPNGW_TEST_VECTORIZE_STORE_URL").ok()?;
    let url = url::Url::parse(&text)
        .unwrap_or_else(|e| fail(format!("OPNGW_TEST_VECTORIZE_STORE_URL: {e}")));
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&text)
        .await
        .unwrap_or_else(|e| fail(e));
    for statement in [
        "CREATE EXTENSION IF NOT EXISTS vector",
        "DROP SCHEMA IF EXISTS opngw_vectorize CASCADE",
    ] {
        sqlx::query(statement)
            .execute(&pool)
            .await
            .unwrap_or_else(|e| fail(e));
    }
    pool.close().await;
    let decode = |s: &str| {
        url::form_urlencoded::parse(format!("x={s}").as_bytes())
            .next()
            .map_or_default(|(_, v)| v.into_owned())
    };
    let database = url.path().trim_start_matches('/').to_owned();
    Some((
        crate::bindings::PostgresInstance {
            database: database.clone(),
            address: format!(
                "{}:{}",
                url.host_str().unwrap_or("127.0.0.1"),
                url.port().unwrap_or(5432)
            ),
            resource: "vectors-store".into(),
        },
        Binding {
            name: "vectors".into(),
            kind: "vectorize".into(),
            component: "vectors-store".into(),
            database,
            owner_user: decode(url.username()),
            owner_password: decode(url.password().unwrap_or_default()),
            settings: json!({ "dimensions": 3, "metric": "cosine", "metadata_indexes": { "genre": "string" } })
                .to_string(),
            ..Binding::default()
        },
    ))
}

/// S3's `PutBucketVersioning` (`Enabled`) for the binding's bucket, sent to the storage node
/// directly.
async fn enable_versioning(storage: SocketAddr, binding: &Binding) {
    let document = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    let request = super::s3::signed(
        binding,
        hyper::Method::PUT,
        &format!("/{}", binding.bucket),
        "versioning",
        &[(
            hyper::header::CONTENT_LENGTH,
            hyper::header::HeaderValue::from(document.len()),
        )],
        body(document),
    )
    .unwrap_or_else(|e| fail(e.message().to_owned()));
    let answer = call(storage, request).await;
    assert_eq!(answer.status, 200, "{:?}", answer.body);
}

/// The environment's email token the stand-in control plane takes.
const EMAIL_TOKEN: &str = "mail-token";

/// A stand-in for the control plane's bindings API (opngw ADR-0108 §8) for the email binding
/// `mail` of `a/production`: senders on `example.com` only, messages kept with their events,
/// idempotency keys replayed, `busy@…` rate limited.
fn emails() -> axum::Router {
    use axum::extract::{Path, State};
    use axum::http::HeaderMap;
    use axum::response::IntoResponse;

    type Messages = Arc<std::sync::Mutex<std::collections::BTreeMap<String, Value>>>;
    fn problem(status: StatusCode, code: &'static str) -> axum::response::Response {
        (
            status,
            [("x-opngw-error", code)],
            axum::Json(json!({ "error": { "code": code, "message": code } })),
        )
            .into_response()
    }
    let authorized = |headers: &HeaderMap| {
        headers.get("authorization").and_then(|v| v.to_str().ok())
            == Some(&format!("Bearer {EMAIL_TOKEN}"))
    };
    let base = "/v1/environments/a/production/email/mail/messages";
    let messages: Messages = Arc::default();
    axum::Router::new()
        // Cloudflare's send (opngw ADR-0117), as isolates' send_email binding calls it.
        .route(
            "/v1/environments/a/production/email/mail/send",
            axum::routing::post(move |headers: HeaderMap| async move {
                if !authorized(&headers) {
                    return problem(StatusCode::UNAUTHORIZED, "denied");
                }
                axum::Json(json!({ "message_id": "<send-1@example.com>" })).into_response()
            }),
        )
        .route(
            base,
            axum::routing::post(
                move |State(messages): State<Messages>, headers: HeaderMap, body: Bytes| async move {
                    if !authorized(&headers) {
                        return problem(StatusCode::UNAUTHORIZED, "denied");
                    }
                    let Ok(input) = serde_json::from_slice::<Value>(&body) else {
                        return problem(StatusCode::BAD_REQUEST, "invalid");
                    };
                    let from = input["from"].as_str().unwrap_or_default().to_owned();
                    if !from.ends_with("@example.com") {
                        return problem(StatusCode::FORBIDDEN, "from_not_allowed");
                    }
                    let to: Vec<Value> = match &input["to"] {
                        Value::String(one) => vec![Value::String(one.to_lowercase())],
                        Value::Array(list) => list.clone(),
                        _ => return problem(StatusCode::BAD_REQUEST, "invalid"),
                    };
                    if to.iter().any(|t| t.as_str().is_some_and(|t| t.starts_with("busy@"))) {
                        let mut answer = problem(StatusCode::TOO_MANY_REQUESTS, "rate_limited");
                        answer
                            .headers_mut()
                            .insert("retry-after", axum::http::HeaderValue::from_static("7"));
                        return answer;
                    }
                    let key = headers
                        .get("idempotency-key")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let mut map = messages.lock().unwrap_or_else(|e| fail(e.to_string()));
                    if let Some(key) = &key
                        && let Some(earlier) = map.values().find(|m| m["key"] == key.as_str())
                    {
                        let mut answer = axum::Json(earlier.clone()).into_response();
                        answer.headers_mut().insert(
                            "idempotent-replayed",
                            axum::http::HeaderValue::from_static("true"),
                        );
                        return answer;
                    }
                    let id = Uuid::new_v4().to_string();
                    let message = json!({
                        "id": id, "status": "queued", "from": from, "recipients": to,
                        "raw": input.get("raw").is_some(), "key": key,
                    });
                    map.insert(id, message.clone());
                    (StatusCode::ACCEPTED, axum::Json(message)).into_response()
                },
            ),
        )
        .route(
            &format!("{base}/{{id}}"),
            axum::routing::get(
                move |State(messages): State<Messages>,
                      headers: HeaderMap,
                      Path(id): Path<String>| async move {
                    if !authorized(&headers) {
                        return problem(StatusCode::UNAUTHORIZED, "denied");
                    }
                    let map = messages.lock().unwrap_or_else(|e| fail(e.to_string()));
                    match map.get(&id) {
                        Some(m) => {
                            let mut m = m.clone();
                            m["events"] = json!([{ "type": "queued" }]);
                            axum::Json(m).into_response()
                        }
                        None => problem(StatusCode::NOT_FOUND, "message_not_found"),
                    }
                },
            ),
        )
        .with_state(messages)
}

/// The environment's workflows token the stand-in control plane takes.
const WORKFLOWS_TOKEN: &str = "wf-token";

/// A stand-in for the control plane's bindings API (opngw ADR-0091) for the workflow binding
/// `checkout` of `a/production`: instances by id with their params, statuses as the control
/// plane reports them (no engine runs them: `queued` until paused, terminated or restarted), the
/// events they got, and the bindings RPC's errors.
fn workflows() -> axum::Router {
    use axum::extract::{Path, State};
    use axum::http::HeaderMap;
    use axum::response::IntoResponse;

    type Instances = Arc<std::sync::Mutex<std::collections::BTreeMap<String, Value>>>;
    fn problem(status: StatusCode, code: &'static str) -> axum::response::Response {
        (
            status,
            [("x-opngw-error", code)],
            axum::Json(json!({ "error": { "code": code, "message": code } })),
        )
            .into_response()
    }
    fn view(instance: &Value) -> Value {
        json!({ "id": instance["id"], "status": instance["status"] })
    }
    let authorized = |headers: &HeaderMap| {
        headers.get("authorization").and_then(|v| v.to_str().ok())
            == Some(&format!("Bearer {WORKFLOWS_TOKEN}"))
    };
    let base = "/v1/environments/a/production/workflows/checkout/instances";
    let instances: Instances = Arc::default();
    axum::Router::new()
        .route(
            base,
            axum::routing::post(
                move |State(instances): State<Instances>, headers: HeaderMap, body: Bytes| async move {
                    if !authorized(&headers) {
                        return problem(StatusCode::UNAUTHORIZED, "denied");
                    }
                    // An empty body is `{}`, as for the control plane.
                    let input: Value = serde_json::from_slice(&body).unwrap_or_else(|_| json!({}));
                    let id = input["id"]
                        .as_str()
                        .map_or_else(|| Uuid::new_v4().to_string(), str::to_owned);
                    if id.starts_with('-') {
                        return problem(StatusCode::BAD_REQUEST, "invalid");
                    }
                    let mut map = instances.lock().unwrap_or_else(|e| fail(e.to_string()));
                    if map.contains_key(&id) {
                        return problem(StatusCode::CONFLICT, "instance_exists");
                    }
                    let instance = json!({
                        "id": id, "status": "queued", "params": input["params"], "events": [],
                    });
                    map.insert(id, instance.clone());
                    (StatusCode::CREATED, axum::Json(view(&instance))).into_response()
                },
            ),
        )
        .route(
            &format!("{base}/{{id}}"),
            axum::routing::get(
                move |State(instances): State<Instances>,
                      headers: HeaderMap,
                      Path(id): Path<String>| async move {
                    if !authorized(&headers) {
                        return problem(StatusCode::UNAUTHORIZED, "denied");
                    }
                    let map = instances.lock().unwrap_or_else(|e| fail(e.to_string()));
                    match map.get(&id) {
                        // The params and events come back as the output, for the tests.
                        Some(i) => axum::Json(json!({
                            "id": i["id"], "status": i["status"],
                            "output": { "params": i["params"], "events": i["events"] },
                        }))
                        .into_response(),
                        None => problem(StatusCode::NOT_FOUND, "instance_not_found"),
                    }
                },
            ),
        )
        .route(
            &format!("{base}/{{id}}/{{action}}"),
            axum::routing::post(
                move |State(instances): State<Instances>,
                      headers: HeaderMap,
                      Path((id, action)): Path<(String, String)>,
                      body: Bytes| async move {
                    if !authorized(&headers) {
                        return problem(StatusCode::UNAUTHORIZED, "denied");
                    }
                    let mut map = instances.lock().unwrap_or_else(|e| fail(e.to_string()));
                    let Some(instance) = map.get_mut(&id) else {
                        return problem(StatusCode::NOT_FOUND, "instance_not_found");
                    };
                    let finished = instance["status"] == "terminated";
                    let status = match action.as_str() {
                        "events" => {
                            let event: Value = serde_json::from_slice(&body).unwrap_or_default();
                            if let Some(events) = instance["events"].as_array_mut() {
                                events.push(event);
                            }
                            return StatusCode::NO_CONTENT.into_response();
                        }
                        "pause" | "resume" if finished => {
                            return problem(StatusCode::CONFLICT, "instance_finished");
                        }
                        "pause" => "paused",
                        "resume" | "restart" => "queued",
                        "terminate" => "terminated",
                        _ => return problem(StatusCode::NOT_FOUND, "unknown_call"),
                    };
                    instance["status"] = json!(status);
                    axum::Json(view(instance)).into_response()
                },
            ),
        )
        .with_state(instances)
}

/// The service binding's target: answers with what reached it (method, path, query, `host`,
/// `x-opngw-caller`, `content-type`, the body as text) and the header `x-echo: 1`; the path
/// `/status/<code>` answers with that status.
async fn echo(request: axum::extract::Request) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, 64 << 20)
        .await
        .unwrap_or_default();
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let status = parts
        .uri
        .path()
        .strip_prefix("/status/")
        .and_then(|code| code.parse::<u16>().ok())
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::OK);
    let answer = json!({
        "method": parts.method.as_str(),
        "path": parts.uri.path(),
        "query": parts.uri.query(),
        "host": header("host"),
        "caller": header("x-opngw-caller"),
        "content_type": header("content-type"),
        "body": String::from_utf8_lossy(&body),
        "size": body.len(),
    });
    let mut response = axum::response::IntoResponse::into_response((status, axum::Json(answer)));
    response
        .headers_mut()
        .insert("x-echo", hyper::header::HeaderValue::from_static("1"));
    response
}

struct Answer {
    status: StatusCode,
    headers: hyper::HeaderMap,
    body: Bytes,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| fail((e, &self.body)))
    }
}

async fn call(rpc: SocketAddr, request: Request<Body>) -> Answer {
    let stream = TcpStream::connect(rpc).await.unwrap_or_else(|e| fail(e));
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap_or_else(|e| fail(e));
    tokio::spawn(connection);
    let response: Response<hyper::body::Incoming> = sender
        .send_request(request)
        .await
        .unwrap_or_else(|e| fail(e));
    let (parts, body) = response.into_parts();
    Answer {
        status: parts.status,
        headers: parts.headers,
        body: body.collect().await.unwrap_or_else(|e| fail(e)).to_bytes(),
    }
}

fn request(method: &str, path: &str) -> hyper::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("host", "opngw-bindings")
}

fn body(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed()
}

/// A body of unknown length (chunked), in pieces of 1 MiB.
fn streamed(total: usize) -> Body {
    let pieces: Vec<Result<Frame<Bytes>, BoxError>> = (0..total.div_ceil(1 << 20))
        .map(|i| {
            let len = (total - i * (1 << 20)).min(1 << 20);
            Ok(Frame::data(Bytes::from(vec![
                u8::try_from(i % 251)
                    .unwrap_or(0);
                len
            ])))
        })
        .collect();
    StreamBody::new(futures_stream(pieces)).boxed()
}

fn futures_stream(
    items: Vec<Result<Frame<Bytes>, BoxError>>,
) -> tokio_stream::Iter<std::vec::IntoIter<Result<Frame<Bytes>, BoxError>>> {
    tokio_stream::iter(items)
}

#[tokio::test]
async fn sdk_calls_reach_the_data_services() {
    let setup = setup().await;
    let rpc = setup.rpc;

    // Discovery and binding errors.
    let found = call(
        rpc,
        request("GET", "/v1/bindings")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(found.json()["bindings"]["files"]["kind"], "bucket");
    let missing = call(
        rpc,
        request("POST", "/v1/sqlite/nope/query")
            .body(body("{}"))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (
            missing.status.as_u16(),
            missing.json()["error"]["code"].clone()
        ),
        (404, json!("binding_not_found"))
    );
    let wrong = call(
        rpc,
        request("POST", "/v1/sqlite/files/query")
            .body(body("{}"))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (wrong.status.as_u16(), wrong.json()["error"]["code"].clone()),
        (409, json!("wrong_kind"))
    );

    // SQLite: big integers as strings, booleans as 0/1, SQL errors as `sql`.
    let sql = |payload: Value| {
        request("POST", "/v1/sqlite/cache/query")
            .header("content-type", "application/json")
            .body(body(payload.to_string()))
            .unwrap_or_else(|e| fail(e))
    };
    let batch = call(
        rpc,
        sql(json!({ "batch": [
            { "sql": "CREATE TABLE t (id INTEGER PRIMARY KEY, big INTEGER, flag INTEGER)" },
            { "sql": "INSERT INTO t (big, flag) VALUES (?, ?)", "params": [9_007_199_254_740_993_i64, true] },
        ]})),
    )
    .await;
    assert_eq!(batch.status, 200, "{:?}", batch.body);
    let rows = call(rpc, sql(json!({ "sql": "SELECT id, big, flag FROM t" }))).await;
    assert_eq!(
        rows.json()["results"][0]["rows"],
        json!([[1, "9007199254740993", 1]])
    );
    let error = call(rpc, sql(json!({ "sql": "SELECT * FROM missing" }))).await;
    assert_eq!(
        (error.status.as_u16(), error.json()["error"]["code"].clone()),
        (400, json!("sql"))
    );
    let gone = call(
        rpc,
        request("POST", "/v1/sqlite/gone/query")
            .body(body(r#"{"sql":"SELECT 1"}"#))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (gone.status.as_u16(), gone.json()["error"]["code"].clone()),
        (502, json!("unavailable"))
    );

    // Buckets: put with length, metadata and content type; get, head, ranges.
    let key = "/v1/buckets/files/objects/docs/a%20b%2B%C3%BC.txt";
    let put = call(
        rpc,
        request("PUT", key)
            .header("content-type", "text/plain")
            .header("content-length", "11")
            .header("x-opngw-meta-owner", "ada")
            .body(body("hello world"))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(put.status, 200, "{:?}", put.body);
    assert_eq!(put.json()["key"], "docs/a b+ü.txt");
    assert_eq!(put.json()["size"], 11);
    let etag = put.json()["etag"].as_str().unwrap_or_default().to_owned();
    assert!(!etag.is_empty() && !etag.contains('"'));
    let got = call(
        rpc,
        request("GET", key)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (got.status.as_u16(), &got.body[..]),
        (200, &b"hello world"[..])
    );
    assert_eq!(got.headers["content-type"], "text/plain");
    assert_eq!(got.headers["x-opngw-meta-owner"], "ada");
    assert!(got.headers.contains_key("last-modified"));
    let head = call(
        rpc,
        request("HEAD", key)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(head.status, 200);
    assert_eq!(head.headers["content-length"], "11");
    assert!(head.body.is_empty());
    let range = call(
        rpc,
        request("GET", key)
            .header("range", "bytes=6-")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (range.status.as_u16(), &range.body[..]),
        (206, &b"world"[..])
    );
    assert_eq!(range.headers["content-range"], "bytes 6-10/11");
    let unsatisfiable = call(
        rpc,
        request("GET", key)
            .header("range", "bytes=50-60")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(unsatisfiable.status, 416);
    assert_eq!(
        unsatisfiable.json()["error"]["code"],
        "range_not_satisfiable"
    );
    assert_eq!(unsatisfiable.headers["content-range"], "bytes */11");

    // Conditions (R2's onlyIf) on reads, evaluated by the storage node.
    let conditional = |method: &str, path: &str, name: &str, value: &str| {
        request(method, path)
            .header(name, value)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e))
    };
    let quoted = format!("\"{etag}\"");
    let past = "Thu, 01 Jan 2015 00:00:00 GMT";
    let future = "Fri, 01 Jan 2100 00:00:00 GMT";
    for (method, name, value, status) in [
        ("GET", "if-match", quoted.as_str(), 200),
        ("GET", "if-match", "\"other\"", 412),
        ("GET", "if-none-match", quoted.as_str(), 304),
        ("GET", "if-unmodified-since", future, 200),
        ("GET", "if-unmodified-since", past, 412),
        ("GET", "if-modified-since", past, 200),
        ("GET", "if-modified-since", future, 304),
        ("HEAD", "if-unmodified-since", past, 412),
        ("GET", "if-modified-since", "yesterday", 400),
    ] {
        let answer = call(rpc, conditional(method, key, name, value)).await;
        assert_eq!(answer.status.as_u16(), status, "{method} {name}: {value}");
    }

    // Conditional uploads: evaluated by the proxy, pinned at the storage node.
    let upload = |name: &str, value: &str, chunked: bool| {
        let builder = request("PUT", "/v1/buckets/files/objects/docs/cond.txt").header(name, value);
        if chunked {
            builder.body(streamed(10)).unwrap_or_else(|e| fail(e))
        } else {
            builder
                .header("content-length", "2")
                .body(body("v1"))
                .unwrap_or_else(|e| fail(e))
        }
    };
    let first = call(rpc, upload("if-none-match", "*", false)).await;
    assert_eq!(first.status, 200, "{:?}", first.body);
    let first_etag = format!("\"{}\"", first.json()["etag"].as_str().unwrap_or_default());
    for (name, value, chunked, status) in [
        ("if-none-match", "*", false, 412),
        ("if-match", "\"other\"", false, 412),
        ("if-match", "\"other\"", true, 412),
        ("if-none-match", first_etag.as_str(), true, 412),
        ("if-unmodified-since", past, false, 412),
        ("if-modified-since", future, false, 412),
        ("if-modified-since", "nonsense", false, 400),
        ("if-match", first_etag.as_str(), true, 200),
    ] {
        let answer = call(rpc, upload(name, value, chunked)).await;
        assert_eq!(
            answer.status.as_u16(),
            status,
            "PUT {name}: {value} ({:?})",
            answer.body
        );
        if status == 412 {
            assert_eq!(answer.json()["error"]["code"], "precondition_failed");
        }
    }
    let replaced = call(
        rpc,
        conditional(
            "GET",
            "/v1/buckets/files/objects/docs/cond.txt",
            "if-match",
            "*",
        ),
    )
    .await;
    assert_eq!(replaced.body.len(), 10);
    let gone = call(rpc, upload("if-match", "*", false)).await;
    assert_eq!(gone.status, 200);
    let absent_match = call(
        rpc,
        request("PUT", "/v1/buckets/files/objects/docs/never.txt")
            .header("if-match", "*")
            .header("content-length", "1")
            .body(body("x"))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(absent_match.status, 412);
    let deleted = call(
        rpc,
        request("DELETE", "/v1/buckets/files/objects/docs/cond.txt")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(deleted.status, 204);

    // Streamed bodies: small in one request, large in parts.
    let small = call(
        rpc,
        request("PUT", "/v1/buckets/files/objects/docs/small")
            .body(streamed(1000))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (small.status.as_u16(), small.json()["size"].clone()),
        (200, json!(1000))
    );
    let total = (9 << 20) + 5;
    let large = call(
        rpc,
        request("PUT", "/v1/buckets/files/objects/large.bin")
            .body(streamed(total))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(large.status, 200, "{:?}", large.body);
    assert_eq!(large.json()["size"], total);
    assert!(
        large.json()["etag"]
            .as_str()
            .unwrap_or_default()
            .ends_with("-2")
    );
    // A conditional upload in parts: the pin goes with the completion.
    let large_etag = format!("\"{}\"", large.json()["etag"].as_str().unwrap_or_default());
    let again = call(
        rpc,
        request("PUT", "/v1/buckets/files/objects/large.bin")
            .header("if-match", large_etag.as_str())
            .body(streamed(total))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(again.status, 200, "{:?}", again.body);
    let stale = call(
        rpc,
        request("PUT", "/v1/buckets/files/objects/large.bin")
            .header("if-none-match", large_etag.as_str())
            .body(streamed(total))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(stale.status, 412);
    let large_head = call(
        rpc,
        request("HEAD", "/v1/buckets/files/objects/large.bin")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(large_head.headers["content-length"], total.to_string());
    let tail = call(
        rpc,
        request("GET", "/v1/buckets/files/objects/large.bin")
            .header("range", "bytes=-5")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(&tail.body[..], &[9u8; 5][..]);

    // Listing with prefix, delimiter and cursor.
    let page = call(
        rpc,
        request("GET", "/v1/buckets/files/objects?limit=1")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    let page = page.json();
    assert_eq!(page["truncated"], true);
    assert_eq!(page["objects"][0]["key"], "docs/a b+ü.txt");
    assert_eq!(page["objects"][0]["etag"], etag.as_str());
    assert!(
        page["objects"][0]["uploaded"]
            .as_str()
            .unwrap_or_default()
            .ends_with('Z')
    );
    let cursor = page["cursor"].as_str().unwrap_or_default().to_owned();
    let next = call(
        rpc,
        request(
            "GET",
            &format!(
                "/v1/buckets/files/objects?limit=1000&cursor={}",
                url::form_urlencoded::byte_serialize(cursor.as_bytes()).collect::<String>()
            ),
        )
        .body(super::empty())
        .unwrap_or_else(|e| fail(e)),
    )
    .await;
    let next = next.json();
    assert_eq!(next["truncated"], false);
    assert_eq!(next["cursor"], Value::Null);
    assert_eq!(next["objects"].as_array().map(Vec::len), Some(2));
    let folders = call(
        rpc,
        request("GET", "/v1/buckets/files/objects?delimiter=/")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(folders.json()["prefixes"], json!(["docs/"]));
    assert_eq!(folders.json()["objects"][0]["key"], "large.bin");
    let bad = call(
        rpc,
        request("GET", "/v1/buckets/files/objects?limit=0")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(bad.status, 400);

    // Delete, then the object is gone (also for HEAD, by header).
    let deleted = call(
        rpc,
        request("DELETE", key)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(deleted.status, 204);
    let again = call(
        rpc,
        request("DELETE", key)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(again.status, 204);
    let absent = call(
        rpc,
        request("GET", key)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        (
            absent.status.as_u16(),
            absent.json()["error"]["code"].clone()
        ),
        (404, json!("object_not_found"))
    );
    let absent_head = call(
        rpc,
        request("HEAD", key)
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(absent_head.status, 404);
    assert_eq!(absent_head.headers[super::ERROR_HEADER], "object_not_found");

    // HTTP/2 with prior knowledge.
    let stream = TcpStream::connect(rpc).await.unwrap_or_else(|e| fail(e));
    let (mut h2, connection) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        TokioIo::new(stream),
    )
    .await
    .unwrap_or_else(|e| fail(e));
    tokio::spawn(connection);
    let response = h2
        .send_request(
            Request::get("http://opngw-bindings/v1/bindings")
                .body(super::empty())
                .unwrap_or_else(|e| fail(e)),
        )
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(response.status(), 200);
}

/// Object versions of a bucket with versioning (`archive`) and without (`files`), opngw ADR-0107.
#[tokio::test]
async fn bucket_versions_reach_the_storage_node() {
    let setup = setup().await;
    let rpc = setup.rpc;
    let send = |method: &str, path: &str| {
        call(
            rpc,
            request(method, path)
                .body(super::empty())
                .unwrap_or_else(|e| fail(e)),
        )
    };
    let put = |path: &'static str, content: &'static str| async move {
        call(
            rpc,
            request("PUT", path)
                .header("content-length", content.len().to_string())
                .body(body(content))
                .unwrap_or_else(|e| fail(e)),
        )
        .await
    };
    let header = |answer: &Answer, name: &str| {
        answer
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let key = "/v1/buckets/archive/objects/docs/v.txt";
    let at = |version: &str| {
        format!(
            "{key}?version_id={}",
            url::form_urlencoded::byte_serialize(version.as_bytes()).collect::<String>()
        )
    };

    // Two uploads, two versions; the answer and its header name each.
    let first = put(key, "one").await;
    assert_eq!(first.status, 200, "{:?}", first.body);
    let v1 = first.json()["version_id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(!v1.is_empty() && v1 != "null");
    assert_eq!(header(&first, "x-opngw-version-id").as_deref(), Some(&*v1));
    let second = put(key, "two!").await;
    let v2 = second.json()["version_id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(!v2.is_empty() && v2 != v1);

    // Reads by version id, with ranges; the current one without.
    let old = send("GET", &at(&v1)).await;
    assert_eq!((old.status.as_u16(), &old.body[..]), (200, &b"one"[..]));
    assert_eq!(header(&old, "x-opngw-version-id").as_deref(), Some(&*v1));
    let current = send("GET", key).await;
    assert_eq!(&current.body[..], b"two!");
    assert_eq!(
        header(&current, "x-opngw-version-id").as_deref(),
        Some(&*v2)
    );
    let head = send("HEAD", &at(&v1)).await;
    assert_eq!(head.status, 200);
    assert_eq!(head.headers["content-length"], "3");
    assert_eq!(header(&head, "x-opngw-version-id").as_deref(), Some(&*v1));
    let range = call(
        rpc,
        request("GET", &at(&v2))
            .header("range", "bytes=1-")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!((range.status.as_u16(), &range.body[..]), (206, &b"wo!"[..]));
    let stale = call(
        rpc,
        request("GET", &at(&v1))
            .header(
                "if-match",
                format!("\"{}\"", second.json()["etag"].as_str().unwrap_or_default()),
            )
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(stale.status, 412);
    for method in ["GET", "HEAD"] {
        let unknown = send(method, &at("no-such-version")).await;
        assert_eq!(unknown.status, 404, "{method}");
        assert_eq!(unknown.headers[super::ERROR_HEADER], "object_not_found");
        assert!(!unknown.headers.contains_key("x-opngw-delete-marker"));
    }
    let empty_id = send("GET", &format!("{key}?version_id=")).await;
    assert_eq!(empty_id.json()["error"]["code"], "invalid");
    // Other parameters are ignored as before.
    let other = send("GET", &format!("{key}?foo=bar")).await;
    assert_eq!(&other.body[..], b"two!");

    // A second key, and one uploaded in parts (its version id read back after completion).
    let b = put("/v1/buckets/archive/objects/b.txt", "bee").await;
    assert_eq!(b.status, 200);
    let large = call(
        rpc,
        request("PUT", "/v1/buckets/archive/objects/large.bin")
            .body(streamed((9 << 20) + 5))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(large.status, 200, "{:?}", large.body);
    let large_version = large.json()["version_id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(!large_version.is_empty() && large_version != "null");
    let large_head = send("HEAD", "/v1/buckets/archive/objects/large.bin").await;
    assert_eq!(
        header(&large_head, "x-opngw-version-id").as_deref(),
        Some(&*large_version)
    );

    // Listing versions: `limit` counts keys, pages end at a key boundary.
    let page = send("GET", "/v1/buckets/archive/versions?limit=1").await;
    assert_eq!(page.status, 200, "{:?}", page.body);
    let page = page.json();
    assert_eq!(page["truncated"], true);
    assert_eq!(page["cursor"], "b.txt");
    assert_eq!(page["versions"].as_array().map(Vec::len), Some(1));
    assert_eq!(page["versions"][0]["key"], "b.txt");
    assert_eq!(page["versions"][0]["size"], 3);
    assert_eq!(page["versions"][0]["etag"], b.json()["etag"]);
    let page = send("GET", "/v1/buckets/archive/versions?limit=1&cursor=b.txt").await;
    let page = page.json();
    assert_eq!(page["cursor"], "docs/v.txt");
    let versions = &page["versions"];
    assert_eq!(versions.as_array().map(Vec::len), Some(2));
    assert_eq!(
        (
            versions[0]["version_id"].clone(),
            versions[0]["latest"].clone(),
            versions[0]["size"].clone(),
            versions[0]["delete_marker"].clone()
        ),
        (json!(v2), json!(true), json!(4), json!(false))
    );
    assert_eq!(
        (
            versions[1]["version_id"].clone(),
            versions[1]["latest"].clone()
        ),
        (json!(v1), json!(false))
    );
    assert!(
        versions[1]["uploaded"]
            .as_str()
            .is_some_and(|u| u.len() == 24 && u.ends_with('Z'))
    );
    let last = send(
        "GET",
        "/v1/buckets/archive/versions?cursor=docs%2Fv.txt&limit=1000",
    )
    .await
    .json();
    assert_eq!(last["truncated"], false);
    assert_eq!(last["cursor"], Value::Null);
    assert_eq!(last["versions"][0]["version_id"], json!(large_version));

    // Removing one version for good.
    let removed = send("DELETE", &at(&v1)).await;
    assert_eq!(removed.status, 204);
    assert_eq!(
        header(&removed, "x-opngw-version-id").as_deref(),
        Some(&*v1)
    );
    assert_eq!(send("GET", &at(&v1)).await.status, 404);
    let docs = send("GET", "/v1/buckets/archive/versions?prefix=docs/")
        .await
        .json();
    assert_eq!(docs["versions"].as_array().map(Vec::len), Some(1));

    // A plain delete adds a delete marker, named in the answer.
    let deleted = send("DELETE", key).await;
    assert_eq!(deleted.status, 204);
    assert_eq!(
        header(&deleted, "x-opngw-delete-marker").as_deref(),
        Some("true")
    );
    let marker = header(&deleted, "x-opngw-version-id").unwrap_or_default();
    assert!(!marker.is_empty() && marker != v2);
    let absent = send("GET", key).await;
    assert_eq!(absent.json()["error"]["code"], "object_not_found");
    for method in ["GET", "HEAD"] {
        let at_marker = send(method, &at(&marker)).await;
        assert_eq!(at_marker.status, 404, "{method}");
        assert_eq!(at_marker.headers[super::ERROR_HEADER], "object_not_found");
        assert_eq!(
            header(&at_marker, "x-opngw-delete-marker").as_deref(),
            Some("true")
        );
    }
    assert_eq!(&send("GET", &at(&v2)).await.body[..], b"two!");
    let docs = send("GET", "/v1/buckets/archive/versions?prefix=docs/")
        .await
        .json();
    assert_eq!(
        docs["versions"][0],
        json!({
            "key": "docs/v.txt",
            "version_id": marker,
            "latest": true,
            "delete_marker": true,
            "size": 0,
            "etag": null,
            "uploaded": docs["versions"][0]["uploaded"],
        })
    );
    assert_eq!(docs["versions"][1]["version_id"], json!(v2));
    assert_eq!(docs["versions"][1]["latest"], false);
    // Removing the marker brings the newest version back.
    assert_eq!(send("DELETE", &at(&marker)).await.status, 204);
    assert_eq!(&send("GET", key).await.body[..], b"two!");

    // Listing errors.
    for query in ["limit=0", "limit=1001", "limit=x"] {
        let bad = send("GET", &format!("/v1/buckets/archive/versions?{query}")).await;
        assert_eq!(
            (bad.status.as_u16(), bad.json()["error"]["code"].clone()),
            (400, json!("invalid")),
            "{query}"
        );
    }
    let post = send("POST", "/v1/buckets/archive/versions").await;
    assert_eq!(post.status, 405);
    assert_eq!(post.headers["allow"], "GET");

    // A bucket that never had versioning: no version ids but S3's `null`, no delete markers.
    let plain = put("/v1/buckets/files/objects/plain.txt", "p").await;
    assert_eq!(plain.json()["version_id"], Value::Null);
    assert!(!plain.headers.contains_key("x-opngw-version-id"));
    let listed = send("GET", "/v1/buckets/files/versions").await.json();
    assert_eq!(listed["versions"][0]["version_id"], "null");
    assert_eq!(listed["versions"][0]["latest"], true);
    let gone = send("DELETE", "/v1/buckets/files/objects/plain.txt").await;
    assert_eq!(gone.status, 204);
    assert!(!gone.headers.contains_key("x-opngw-delete-marker"));
    assert!(!gone.headers.contains_key("x-opngw-version-id"));
}

/// A service binding through the RPC reaches the target over the gateways' bindings listener,
/// with `host: <component>` and the caller set (a forged caller header replaced); a target
/// without a ready instance is `503 unavailable` (opngw ADR-0087).
#[tokio::test]
async fn service_bindings_reach_the_target_through_the_gateways() {
    let setup = setup().await;
    let answer = call(
        setup.rpc,
        request("POST", "/v1/service/payments/charges/7?currency=EUR")
            .header("content-type", "text/plain")
            .header("x-opngw-caller", "forged/production")
            .body(body("7 EUR"))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.headers["x-echo"], "1");
    let echo = answer.json();
    assert_eq!(echo["method"], "POST");
    assert_eq!(echo["path"], "/charges/7");
    assert_eq!(echo["query"], "currency=EUR");
    assert_eq!(echo["host"], "api");
    assert_eq!(echo["caller"], "a/production");
    assert_eq!(echo["body"], "7 EUR");
    // The target's own status comes back unchanged.
    let teapot = call(
        setup.rpc,
        request("GET", "/v1/service/payments/status/418")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(teapot.status, 418);
    let down = call(
        setup.rpc,
        request("GET", "/v1/service/down/")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(down.status, 503);
    assert_eq!(down.headers["x-opngw-error"], "unavailable");
    let wrong = call(
        setup.rpc,
        request("GET", "/v1/service/files/")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(wrong.status, 409);
}

/// A workflow binding through the RPC reaches the control plane's bindings API over the gateways'
/// bindings listener, with the environment in the path and its workflows token; the control
/// plane's statuses and error codes come back unchanged (opngw ADR-0091).
#[tokio::test]
async fn workflow_bindings_reach_the_control_plane() {
    let setup = setup().await;
    let rpc = async |method: &str, path: &str, payload: Option<Value>| {
        let body = payload.map_or_else(super::empty, |v| super::full(v.to_string()));
        call(
            setup.rpc,
            request(method, &format!("/v1/workflow/{path}"))
                .header("content-type", "application/json")
                .body(body)
                .unwrap_or_else(|e| fail(e)),
        )
        .await
    };
    let created = rpc(
        "POST",
        "checkout/instances",
        Some(json!({ "id": "order-7", "params": { "order": 7 } })),
    )
    .await;
    assert_eq!(created.status, 201);
    assert_eq!(
        created.json(),
        json!({ "id": "order-7", "status": "queued" })
    );
    let taken = rpc(
        "POST",
        "checkout/instances",
        Some(json!({ "id": "order-7" })),
    )
    .await;
    assert_eq!(taken.status, 409);
    assert_eq!(taken.headers["x-opngw-error"], "instance_exists");
    let generated = rpc("POST", "checkout/instances", None).await;
    assert_eq!(generated.status, 201);
    let paused = rpc("POST", "checkout/instances/order-7/pause", None).await;
    assert_eq!(paused.json()["status"], "paused");
    let event = rpc(
        "POST",
        "checkout/instances/order-7/events",
        Some(json!({ "type": "approved", "payload": { "by": "ann" } })),
    )
    .await;
    assert_eq!(event.status, 204);
    let read = rpc("GET", "checkout/instances/order-7", None).await;
    assert_eq!(read.json()["output"]["params"]["order"], 7);
    assert_eq!(read.json()["output"]["events"][0]["payload"]["by"], "ann");
    let terminated = rpc("POST", "checkout/instances/order-7/terminate", None).await;
    assert_eq!(terminated.json()["status"], "terminated");
    let finished = rpc("POST", "checkout/instances/order-7/resume", None).await;
    assert_eq!(finished.headers["x-opngw-error"], "instance_finished");
    for (method, path, status, code) in [
        (
            "GET",
            "checkout/instances/order-8",
            404,
            "instance_not_found",
        ),
        ("GET", "checkout/instances/-bad", 404, "instance_not_found"),
        ("GET", "checkout/instances", 405, "method_not_allowed"),
        (
            "POST",
            "checkout/instances/order-7",
            405,
            "method_not_allowed",
        ),
        (
            "POST",
            "checkout/instances/order-7/stop",
            404,
            "unknown_call",
        ),
        ("POST", "files/instances", 409, "wrong_kind"),
        ("POST", "nope/instances", 404, "binding_not_found"),
    ] {
        let answer = rpc(method, path, Some(json!({}))).await;
        assert_eq!(answer.status, status, "{method} {path}");
        assert_eq!(answer.headers["x-opngw-error"], code, "{method} {path}");
    }
    let discovered = call(
        setup.rpc,
        request("GET", "/v1/bindings")
            .body(super::empty())
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(
        discovered.json()["bindings"]["checkout"],
        json!({ "kind": "workflow", "workflow": "checkout" })
    );
}

/// KV namespaces and queues (ADR-0090) on the database node through the gateways: values with
/// metadata and expiration, ordered lists by prefix with cursors, the proxy's cache, and queue
/// sends, pulls, acks and retries up to dead messages.
/// opngw ADR-0126: a vector index over the RPC, with its store in the database of
/// `OPNGW_TEST_VECTORIZE_STORE_URL` (one of its own; skipped without).
#[tokio::test]
async fn vector_indexes_answer_like_vectorize() {
    if std::env::var_os("OPNGW_TEST_VECTORIZE_STORE_URL").is_none() {
        eprintln!("skipped: OPNGW_TEST_VECTORIZE_STORE_URL not set");
        return;
    }
    let setup = setup().await;
    let rpc = |method: &str, path: &str, payload: Body| {
        call(
            setup.rpc,
            request(method, path)
                .body(payload)
                .unwrap_or_else(|e| fail(e)),
        )
    };
    let listed = rpc("GET", "/v1/bindings", super::empty()).await.json();
    assert_eq!(
        listed["bindings"]["vectors"],
        json!({ "kind": "vectorize", "dimensions": 3, "metric": "cosine" })
    );
    let written = rpc(
        "POST",
        "/v1/vectorize/vectors/upsert",
        body(
            json!({ "vectors": [
                { "id": "a", "values": [1, 0, 0], "metadata": { "genre": "drama" } },
                { "id": "b", "values": [0, 1, 0], "namespace": "n" },
            ] })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(written.status, 200);
    assert_eq!(written.json()["count"], 2);
    let found = rpc(
        "POST",
        "/v1/vectorize/vectors/query",
        body(json!({ "vector": [1, 0.1, 0], "topK": 1, "returnMetadata": "all" }).to_string()),
    )
    .await
    .json();
    assert_eq!(found["matches"][0]["id"], "a");
    assert_eq!(found["matches"][0]["metadata"], json!({ "genre": "drama" }));
    let info = rpc("GET", "/v1/vectorize/vectors", super::empty())
        .await
        .json();
    assert_eq!(info["vectorCount"], 2);
    assert_eq!(info["dimensions"], 3);
    let wrong = rpc(
        "POST",
        "/v1/vectorize/vectors/query",
        body(json!({ "vector": [1, 0] }).to_string()),
    )
    .await;
    assert_eq!(wrong.status, 400);
    assert_eq!(wrong.headers["x-opngw-error"], "invalid");
    let wrong = rpc("GET", "/v1/vectorize/vectors/query", super::empty()).await;
    assert_eq!(wrong.status, 405);
    let wrong = rpc("POST", "/v1/vectorize/vectors/other", body("{}")).await;
    assert_eq!(wrong.status, 404);
    let wrong = rpc("GET", "/v1/vectorize/cache", super::empty()).await;
    assert_eq!(wrong.status, 409);
    let too_many: Vec<Value> = (0..1001)
        .map(|i| json!({ "id": i.to_string(), "values": [1, 0, 0] }))
        .collect();
    let wrong = rpc(
        "POST",
        "/v1/vectorize/vectors/insert",
        body(json!({ "vectors": too_many }).to_string()),
    )
    .await;
    assert_eq!(wrong.status, 413);
    let deleted = rpc(
        "POST",
        "/v1/vectorize/vectors/delete_by_ids",
        body(json!({ "ids": ["a", "b"] }).to_string()),
    )
    .await
    .json();
    assert_eq!(deleted["count"], 2);
}

#[tokio::test]
async fn kv_and_queues_reach_the_database() {
    let setup = setup().await;
    let rpc = |method: &str, path: &str, payload: Body| {
        call(
            setup.rpc,
            request(method, path)
                .body(payload)
                .unwrap_or_else(|e| fail(e)),
        )
    };
    let missing = rpc("GET", "/v1/kv/config/values/nothing", super::empty()).await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.headers["x-opngw-error"], "key_not_found");
    let put = call(
        setup.rpc,
        request("PUT", "/v1/kv/config/values/user%2F1?expiration_ttl=3600")
            .header("x-opngw-kv-metadata", "%7B%22plan%22%3A%22pro%C3%A9%22%7D")
            .body(body(&b"\x00binary\xff"[..]))
            .unwrap_or_else(|e| fail(e)),
    )
    .await;
    assert_eq!(put.status, 204, "{:?}", put.body);
    let got = rpc("GET", "/v1/kv/config/values/user%2F1", super::empty()).await;
    assert_eq!(got.status, 200);
    assert_eq!(&got.body[..], b"\x00binary\xff");
    assert_eq!(
        got.headers["x-opngw-kv-metadata"],
        "%7B%22plan%22%3A%22pro%C3%A9%22%7D"
    );
    assert!(got.headers.contains_key("x-opngw-kv-expiration"));
    for key in ["user%2F2", "user%2F3", "team%2F1"] {
        let answer = rpc("PUT", &format!("/v1/kv/config/values/{key}"), body("v")).await;
        assert_eq!(answer.status, 204);
    }
    let page = rpc(
        "GET",
        "/v1/kv/config/keys?prefix=user%2F&limit=2",
        super::empty(),
    )
    .await
    .json();
    assert_eq!(page["keys"][0]["name"], "user/1");
    assert_eq!(page["keys"][0]["metadata"]["plan"], "proé");
    assert_eq!(page["keys"][1]["name"], "user/2");
    assert_eq!(page["list_complete"], false);
    let cursor = page["cursor"].as_str().unwrap_or_else(|| fail("no cursor"));
    let next = rpc(
        "GET",
        &format!("/v1/kv/config/keys?prefix=user%2F&cursor={cursor}"),
        super::empty(),
    )
    .await
    .json();
    assert_eq!(next["keys"], json!([{ "name": "user/3" }]));
    assert_eq!(next["list_complete"], true);
    assert_eq!(next["cursor"], Value::Null);
    let short = rpc("PUT", "/v1/kv/config/values/x?expiration_ttl=10", body("v")).await;
    assert_eq!(short.status, 400);
    // With cache_ttl the proxy keeps the value; its own writes drop it.
    let cached = rpc(
        "GET",
        "/v1/kv/config/values/team%2F1?cache_ttl=60",
        super::empty(),
    )
    .await;
    assert_eq!(&cached.body[..], b"v");
    assert_eq!(
        rpc("PUT", "/v1/kv/config/values/team%2F1", body("w"))
            .await
            .status,
        204
    );
    let fresh = rpc(
        "GET",
        "/v1/kv/config/values/team%2F1?cache_ttl=60",
        super::empty(),
    )
    .await;
    assert_eq!(&fresh.body[..], b"w");
    assert_eq!(
        rpc("DELETE", "/v1/kv/config/values/team%2F1", super::empty())
            .await
            .status,
        204
    );
    assert_eq!(
        rpc("GET", "/v1/kv/config/values/team%2F1", super::empty())
            .await
            .status,
        404
    );

    // Queues: send, pull in order, retry until dead, ack.
    let sent = rpc(
        "POST",
        "/v1/queue/jobs/messages",
        body(
            json!({ "messages": [
                { "body": { "n": 1 } },
                { "body": "zwei", "content_type": "text" },
                { "body": "AAEC", "content_type": "bytes" },
                { "body": 4, "delay_seconds": 3600 },
            ] })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(sent.status, 200, "{:?}", sent.body);
    assert_eq!(sent.json()["ids"].as_array().map(Vec::len), Some(4));
    let pulled = rpc(
        "POST",
        "/v1/queue/jobs/pull",
        body(json!({ "batch_size": 10, "visibility_timeout_ms": 1 }).to_string()),
    )
    .await
    .json();
    let messages = pulled["messages"].as_array().cloned().unwrap_or_default();
    assert_eq!(messages.len(), 3, "{pulled}");
    assert_eq!(messages[0]["body"], json!({ "n": 1 }));
    assert_eq!(messages[1]["body"], "zwei");
    assert_eq!(messages[2]["body"], "AAEC");
    assert_eq!(messages[0]["attempts"], 1);
    // The visibility timeout ran out: the messages come again, the attempt counted.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let again = rpc("POST", "/v1/queue/jobs/pull", body("{}")).await.json();
    let again = again["messages"].as_array().cloned().unwrap_or_default();
    assert_eq!(again.len(), 3);
    assert_eq!(again[0]["attempts"], 2);
    let settled = rpc(
        "POST",
        "/v1/queue/jobs/ack",
        body(
            json!({
                "acks": [again[0]["lease_id"], again[1]["lease_id"]],
                "retries": [{ "lease_id": again[2]["lease_id"], "delay_seconds": 0 }],
            })
            .to_string(),
        ),
    )
    .await
    .json();
    assert_eq!(settled, json!({ "acked": 2, "retried": 1 }));
    // A stale lease settles nothing.
    let stale = rpc(
        "POST",
        "/v1/queue/jobs/ack",
        body(json!({ "acks": [messages[0]["lease_id"]] }).to_string()),
    )
    .await
    .json();
    assert_eq!(stale["acked"], 0);
    // The other queue of the database sees none of them.
    let other = rpc("POST", "/v1/queue/jobs-dlq/pull", body("{}"))
        .await
        .json();
    assert_eq!(other["messages"], json!([]));
    let too_large = rpc(
        "POST",
        "/v1/queue/jobs/messages",
        body(
            json!({ "messages": [{ "body": "x".repeat(140_000), "content_type": "text" }] })
                .to_string(),
        ),
    )
    .await;
    assert_eq!(too_large.status, 413);
    let wrong = rpc("POST", "/v1/queue/config/messages", body("{}")).await;
    assert_eq!(wrong.status, 409);
}

/// Test-only mode for the SDKs' contract tests (opngw-sdk, `scripts/contract-tests.sh`): serves
/// the bindings RPC on the loopback address in `OPNGW_TEST_BINDINGS_RPC_ADDR` (for example
/// `127.0.0.1:7787`) against a real storage node and database node, as [`setup_at`] builds them,
/// for `OPNGW_TEST_BINDINGS_RPC_SECONDS` (default 1800) or until the process is stopped. Without
/// the variable it does nothing, so `cargo test` passes it by.
///
/// Bindings: `files` (bucket), `archive` (bucket with versioning enabled), `cache` (SQLite), `gone` (SQLite whose database does not exist:
/// `502 unavailable`), `db` (PostgreSQL; the accessor answers from the configuration, no server
/// behind it), `config` (KV namespace), `jobs` and `jobs-dlq` (queues of one queue database;
/// nothing delivers to push consumers here, pull them), and with `OPNGW_TEST_VECTORIZE_STORE_URL`
/// `vectors` (a vector index, see [`vector_store`]). Start it with
/// `scripts/bindings-rpc-test-server.sh`.
///
/// Why this is safe: this module is `#[cfg(test)]`, so the code exists only in the test binary
/// that `cargo test` builds; the agent binary has no path to it and no setting enables it. The
/// identities and keys are generated per run, the data lives in a temporary directory removed at
/// the end, and only loopback addresses are accepted (callers are not authenticated, as in
/// production, where the network the connection arrives on identifies the environment).
#[tokio::test]
async fn serve_bindings_rpc_for_sdk_contract_tests() {
    let Ok(address) = std::env::var("OPNGW_TEST_BINDINGS_RPC_ADDR") else {
        eprintln!(
            "skipped: set OPNGW_TEST_BINDINGS_RPC_ADDR (e.g. 127.0.0.1:7787) to serve the RPC"
        );
        return;
    };
    let parsed: SocketAddr = address
        .parse()
        .unwrap_or_else(|e| fail(format!("OPNGW_TEST_BINDINGS_RPC_ADDR {address}: {e}")));
    assert!(
        parsed.ip().is_loopback(),
        "OPNGW_TEST_BINDINGS_RPC_ADDR must be a loopback address, not {address}"
    );
    let seconds = std::env::var("OPNGW_TEST_BINDINGS_RPC_SECONDS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1800);
    let setup = setup_at(&address).await;
    // Printed for the scripts that start this mode (cargo test --nocapture).
    println!("OPNGW_BINDINGS_URL=http://{}", setup.rpc);
    println!(
        r#"OPNGW_BINDINGS={{"files":{{"kind":"bucket"}},"archive":{{"kind":"bucket"}},"cache":{{"kind":"sqlite"}},"gone":{{"kind":"sqlite"}},"payments":{{"kind":"service"}},"down":{{"kind":"service"}},"mail":{{"kind":"email"}},"checkout":{{"kind":"workflow","workflow":"checkout"}},"db":{{"kind":"postgres","host":"db","port":5432,"database":"shop","user":"shop_app"}}{}}}"#,
        if std::env::var_os("OPNGW_TEST_VECTORIZE_STORE_URL").is_some() {
            r#","vectors":{"kind":"vectorize","dimensions":3,"metric":"cosine"}"#
        } else {
            ""
        }
    );
    println!("serving the bindings RPC for {seconds} s");
    tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
}

/// An isolate in a real workerd (`OPNGW_TEST_WORKERD`) uses `env.cache` (D1-like),
/// `env.files` (R2-like) and `env.payments` (a service binding, ADR-0087) built by the SDK's
/// bindings module over a Unix socket into the proxy's RPC, through to a real database node,
/// storage node and the service's target (opngw ADR-0086); `env.mail` sends through the email
/// binding (opngw ADR-0108 §8) and, with `OPNGW_TEST_VECTORIZE_STORE_URL`, `env.vectors` is a
/// vector index (opngw ADR-0126).
#[tokio::test]
async fn isolates_use_sqlite_and_buckets_from_env() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::workerd::{self, BINDINGS_FILE, Host, Isolate, Module, ModuleKind, Worker};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let setup = setup().await;
    let dir = Dir(std::env::temp_dir().join(format!("opngw-isolate-rpc-{}", Uuid::new_v4())));
    std::fs::create_dir_all(dir.0.join("w/edge")).unwrap_or_else(|e| fail(e));
    // The environment's socket, passed on to the RPC endpoint.
    // Short: a socket path is at most 104 bytes on macOS.
    let socket = std::env::temp_dir().join(format!(
        "oi-{}.sock",
        &Uuid::new_v4().simple().to_string()[..8]
    ));
    let listener = tokio::net::UnixListener::bind(&socket).unwrap_or_else(|e| fail(e));
    let rpc = setup.rpc;
    tokio::spawn(async move {
        while let Ok((mut unix, _)) = listener.accept().await {
            tokio::spawn(async move {
                if let Ok(mut tcp) = TcpStream::connect(rpc).await {
                    let _ = tokio::io::copy_bidirectional(&mut unix, &mut tcp).await;
                }
            });
        }
    });
    std::fs::write(dir.0.join(workerd::CLOUDFLARE_FILE), workerd::CLOUDFLARE_JS)
        .unwrap_or_else(|e| fail(e));
    std::fs::write(dir.0.join(BINDINGS_FILE), workerd::BINDINGS_JS).unwrap_or_else(|e| fail(e));
    std::fs::write(
        dir.0.join("w/edge/index.js"),
        r#"export default { async fetch(request, env) {
            await env.cache.prepare("CREATE TABLE IF NOT EXISTS hits (n INTEGER)").run();
            await env.cache.prepare("INSERT INTO hits (n) VALUES (?)").bind(41).run();
            const row = await env.cache.prepare("SELECT n + 1 AS answer FROM hits").first();
            await env.files.put("greeting.txt", "hello from an isolate");
            const object = await env.files.get("greeting.txt");
            const charge = await env.payments.fetch("http://payments/charges?currency=EUR", {
                method: "POST", headers: { "content-type": "text/plain" }, body: "7 EUR" });
            const echo = await charge.json();
            let down = "";
            try { await env.down.fetch("/"); } catch (error) { down = error.name; }
            await env.config.put("isolate/flag", "on", { metadata: { by: "edge" } });
            const flag = await env.config.getWithMetadata("isolate/flag");
            const keys = await env.config.list({ prefix: "isolate/" });
            await env.jobs.send({ from: "edge" });
            const pulled = await env.jobs.pull({ batchSize: 10 });
            await env.jobs.ack(pulled.map((m) => m.leaseId));
            const sent = await env.mail.send({ from: "noreply@example.com", to: "ops@customer.example",
                subject: "From an isolate", text: "Hi" });
            let vectors = "none";
            if (env.vectors) {
                await env.vectors.upsert([{ id: "iso-1", values: new Float32Array([1, 0, 0]), metadata: { genre: "iso" } },
                    { id: "iso-2", values: [0, 1, 0] }]);
                const found = await env.vectors.query([0.9, 0.1, 0], { topK: 1, filter: { genre: "iso" }, returnMetadata: "all" });
                const info = await env.vectors.describe();
                await env.vectors.deleteByIds(["iso-1", "iso-2"]);
                vectors = [found.matches[0].id, found.matches[0].metadata.genre, info.dimensions].join(" ");
            }
            return Response.json({ answer: row.answer, text: await object.text(),
                mail: typeof sent.messageId, vectors,
                service: [charge.status, echo.path, echo.query, echo.host, echo.caller, echo.body].join(" "),
                down, kv: [flag.value, flag.metadata.by, keys.keys.length].join(" "),
                queue: pulled.map((m) => m.body.from).join(",") });
        } }"#,
    )
    .unwrap_or_else(|e| fail(e));
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map_or_else(|e| fail(e), |a| a.port());
    let health = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map_or_else(|e| fail(e), |a| a.port());
    let config = workerd::render(&Host {
        workers: vec![Worker {
            name: "edge".into(),
            port,
            dir: "w/edge".into(),
            modules: vec![Module {
                name: "index.js".into(),
                kind: ModuleKind::Es,
            }],
            isolate: Isolate {
                main: "index.js".into(),
                compatibility_date: "2026-11-01".into(),
                compatibility_flags: Vec::new(),
                asleep: false,
            },
            text: std::collections::BTreeMap::new(),
            bindings: [
                ("cache", "sqlite"),
                ("files", "bucket"),
                ("payments", "service"),
                ("down", "service"),
                ("config", "kv"),
                ("jobs", "queue"),
                ("mail", "email"),
            ]
            .into_iter()
            .chain(
                std::env::var_os("OPNGW_TEST_VECTORIZE_STORE_URL")
                    .map(|_| ("vectors", "vectorize")),
            )
            .map(|(n, k)| (n.to_owned(), k.to_owned()))
            .collect(),
            network: "net".into(),
            socket: "net.sock".into(),
            namespaces: Vec::new(),
            objects: Vec::new(),
            runtime: workerd::Runtime::default(),
        }],
        objects: false,
        heap_mib: Some(64),
    })
    .replace("*:", "127.0.0.1:");
    std::fs::write(dir.0.join("config.capnp"), config).unwrap_or_else(|e| fail(e));
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg(dir.0.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .arg(format!(
            "--external-addr=opngw-bindings-net=unix:{}",
            socket.display()
        ))
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|e| fail(e));
    let mut body = None;
    for _ in 0..100 {
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)).await {
            stream
                .write_all(b"GET / HTTP/1.0\r\nhost: edge\r\n\r\n")
                .await
                .unwrap_or_else(|e| fail(e));
            let mut out = String::new();
            stream
                .read_to_string(&mut out)
                .await
                .unwrap_or_else(|e| fail(e));
            body = out.split_once("\r\n\r\n").map(|(_, b)| b.to_owned());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(
        body.as_deref(),
        Some(
            format!(
                r#"{{"answer":42,"text":"hello from an isolate","mail":"string","vectors":"{}","service":"200 /charges currency=EUR api a/production 7 EUR","down":"UnavailableError","kv":"on edge 1","queue":"edge"}}"#,
                if std::env::var_os("OPNGW_TEST_VECTORIZE_STORE_URL").is_some() {
                    "iso-1 iso 3"
                } else {
                    "none"
                }
            )
            .as_str()
        )
    );
    let _ = child.kill().await;
    let _ = std::fs::remove_file(&socket);
}

/// An email binding through the RPC reaches the control plane's bindings API over the gateways'
/// bindings listener, with the environment in the path and its email token; statuses, codes,
/// `Retry-After` and `Idempotent-Replayed` come back unchanged (opngw ADR-0108 §8).
#[tokio::test]
async fn email_bindings_reach_the_control_plane() {
    let setup = setup().await;
    let rpc = async |method: &str, path: &str, payload: Option<Value>, key: Option<&str>| {
        let body = payload.map_or_else(super::empty, |v| super::full(v.to_string()));
        let mut builder = request(method, &format!("/v1/email/{path}"))
            .header("content-type", "application/json");
        if let Some(key) = key {
            builder = builder.header("idempotency-key", key);
        }
        call(setup.rpc, builder.body(body).unwrap_or_else(|e| fail(e))).await
    };
    let message = json!({ "from": "noreply@example.com", "to": "Ops@Customer.example", "subject": "Hi", "text": "Hi" });
    let sent = rpc("POST", "mail/messages", Some(message.clone()), Some("k1")).await;
    assert_eq!(sent.status, 202);
    assert_eq!(sent.json()["recipients"], json!(["ops@customer.example"]));
    let again = rpc("POST", "mail/messages", Some(message), Some("k1")).await;
    assert_eq!(again.status, 200);
    assert_eq!(again.headers["idempotent-replayed"], "true");
    assert_eq!(again.json()["id"], sent.json()["id"]);
    let raw = rpc(
        "POST",
        "mail/messages",
        Some(json!({ "from": "a@example.com", "to": ["b@customer.example"], "raw": "RnJvbTogYUBleGFtcGxlLmNvbQ0KDQpoaQ==" })),
        None,
    )
    .await;
    assert_eq!(raw.status, 202);
    assert_eq!(raw.json()["raw"], true);
    let id = sent.json()["id"].as_str().unwrap_or_default().to_owned();
    let read = rpc("GET", &format!("mail/messages/{id}"), None, None).await;
    assert_eq!(read.status, 200);
    assert_eq!(read.json()["events"][0]["type"], "queued");
    let busy = rpc(
        "POST",
        "mail/messages",
        Some(json!({ "from": "a@example.com", "to": "busy@customer.example", "subject": "x", "text": "x" })),
        None,
    )
    .await;
    assert_eq!(busy.status, 429);
    assert_eq!(busy.headers["retry-after"], "7");
    for (method, path, status, code) in [
        ("POST", "mail/messages", 403, "from_not_allowed"),
        (
            "GET",
            "mail/messages/0194f2c1-7b6e-7a1d-9f00-1c2d3e4f5a6b",
            404,
            "message_not_found",
        ),
        ("GET", "mail/messages", 405, "method_not_allowed"),
        ("POST", "mail/other", 404, "unknown_call"),
        ("POST", "checkout/messages", 409, "wrong_kind"),
    ] {
        let payload = (method == "POST")
            .then(|| json!({ "from": "x@elsewhere.example", "to": "a@b.example" }));
        let answer = rpc(method, path, payload, None).await;
        assert_eq!(answer.status, status, "{method} {path}");
        assert_eq!(answer.headers["x-opngw-error"], code, "{method} {path}");
    }
}
