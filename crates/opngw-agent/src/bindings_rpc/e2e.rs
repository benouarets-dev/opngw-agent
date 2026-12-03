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
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::{Body, BoxError, Caller};
use crate::bindings::{Binding, Config, Environment};

fn fail<E: std::fmt::Debug>(e: E) -> ! {
    panic!("{e:?}")
}

struct Pki {
    ca_pem: String,
    gateway: (String, String),
    environment: (String, String),
}

fn pki() -> Pki {
    let ca_key = rcgen::KeyPair::generate().unwrap_or_else(|e| fail(e));
    let mut ca_params =
        rcgen::CertificateParams::new(Vec::<String>::new()).unwrap_or_else(|e| fail(e));
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap_or_else(|e| fail(e));
    let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
    let leaf = |uri: &str, server: bool| {
        let key = rcgen::KeyPair::generate().unwrap_or_else(|e| fail(e));
        let mut params =
            rcgen::CertificateParams::new(Vec::<String>::new()).unwrap_or_else(|e| fail(e));
        params.subject_alt_names = vec![rcgen::SanType::URI(
            uri.try_into().unwrap_or_else(|e| fail(e)),
        )];
        params.extended_key_usages = vec![if server {
            rcgen::ExtendedKeyUsagePurpose::ServerAuth
        } else {
            rcgen::ExtendedKeyUsagePurpose::ClientAuth
        }];
        let cert = params.signed_by(&key, &issuer).unwrap_or_else(|e| fail(e));
        (cert.pem(), key.serialize_pem())
    };
    Pki {
        ca_pem: ca.pem(),
        gateway: leaf("spiffe://opngw/gateway/g1", true),
        environment: leaf("spiffe://opngw/environment/a/production", false),
    }
}

/// Stand-in for the gateways' bindings listener: client certificate of the CA required, the
/// binding named by SNI decides the target.
async fn gateway(pki: &Pki, storage: SocketAddr, database: SocketAddr) -> SocketAddr {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(pki.ca_pem.as_bytes()) {
        roots
            .add(cert.unwrap_or_else(|e| fail(e)))
            .unwrap_or_else(|e| fail(e));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::clone(&provider),
    )
    .build()
    .unwrap_or_else(|e| fail(e));
    let chain: Vec<CertificateDer<'static>> =
        CertificateDer::pem_slice_iter(pki.gateway.0.as_bytes())
            .collect::<Result<_, _>>()
            .unwrap_or_else(|e| fail(e));
    let key = PrivateKeyDer::from_pem_slice(pki.gateway.1.as_bytes()).unwrap_or_else(|e| fail(e));
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap_or_else(|e| fail(e))
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)
        .unwrap_or_else(|e| fail(e));
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                let target = match tls.get_ref().1.server_name() {
                    Some("files.binding.opngw") => storage,
                    Some("cache.binding.opngw") => database,
                    _ => return,
                };
                let Ok(mut upstream) = TcpStream::connect(target).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut upstream).await;
            });
        }
    });
    address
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
    let dir = Dir(std::env::temp_dir().join(format!("opngw-bindings-rpc-{}", Uuid::new_v4())));
    let tenant = Uuid::new_v4();
    let storage = opngw_storage::Storage::open(&dir.0.join("storage"))
        .await
        .unwrap_or_else(|e| fail(e));
    storage
        .sync(
            vec![opngw_storage::Bucket {
                id: Uuid::new_v4(),
                name: "shop-production-files".into(),
                tenant,
                key: [7; 32],
            }],
            vec![opngw_storage::AccessKey {
                id: "OPNGWTESTKEY".into(),
                secret: "test-secret".into(),
                tenant,
                buckets: vec!["shop-production-files".into()],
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
    let databases = opngw_database::Databases::open(
        &dir.0.join("databases"),
        opngw_database::Limits::default(),
    )
    .await
    .unwrap_or_else(|e| fail(e));
    let database_id = Uuid::new_v4();
    databases
        .sync(vec![opngw_database::DatabaseSpec {
            id: database_id,
            tenant,
            token_hashes: vec![opngw_database::token_hash("test-token")],
            max_bytes: 1 << 20,
            restore: None,
        }])
        .await;
    let database_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let database_address = database_listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(database_listener, opngw_database::router(databases)).await;
    });
    let pki = pki();
    let gateway = gateway(&pki, storage_address, database_address).await;
    let config = Config {
        gateway: gateway.to_string(),
        ca_pem: pki.ca_pem.clone(),
        environments: vec![Environment {
            application: "a".into(),
            environment: "production".into(),
            address: "127.0.0.1/8".into(),
            cert_pem: pki.environment.0.clone(),
            key_pem: pki.environment.1.clone(),
            bindings: vec![
                Binding {
                    name: "files".into(),
                    kind: "bucket".into(),
                    bucket: "shop-production-files".into(),
                    access_key_id: "OPNGWTESTKEY".into(),
                    secret_access_key: "test-secret".into(),
                    ..Binding::default()
                },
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
            ],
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
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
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
