//! `opngw dev --remote` end to end on the runner's side, without Docker: a stand-in for the
//! control plane streams binding calls over gRPC → the runner's `BindingCalls` loop → the
//! bindings proxy on the environment's socket → mutual TLS to a stand-in for the gateways'
//! bindings listener → a real database node behind a KV binding; the answers come back over
//! `BindingCallResult`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use opngw_proto::runner::{
    BindingCall, BindingCallAnswer, BindingCallAnswerResponse, BindingCallsRequest, BindingHeader,
};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::bindings::{Binding, Config, Environment};
use crate::testing::fail;

const NODE_TOKEN: &str = "node-token";

/// The control plane's side: calls to send, answers received.
#[derive(Clone)]
struct Control {
    calls: Arc<Mutex<Option<mpsc::Receiver<BindingCall>>>>,
    answers: mpsc::Sender<BindingCallAnswer>,
}

fn node(metadata: &tonic::metadata::MetadataMap) -> Result<(), tonic::Status> {
    match metadata.get("authorization").and_then(|v| v.to_str().ok()) {
        Some(value) if value == format!("Bearer {NODE_TOKEN}") => Ok(()),
        _ => Err(tonic::Status::unauthenticated("node token")),
    }
}

type Answer<T> = Pin<Box<dyn Future<Output = Result<tonic::Response<T>, tonic::Status>> + Send>>;

struct Calls(Control);

impl tonic::server::ServerStreamingService<BindingCallsRequest> for Calls {
    type Response = BindingCall;
    type ResponseStream = ReceiverStream<Result<BindingCall, tonic::Status>>;
    type Future = Answer<Self::ResponseStream>;

    fn call(&mut self, request: tonic::Request<BindingCallsRequest>) -> Self::Future {
        let control = self.0.clone();
        Box::pin(async move {
            node(request.metadata())?;
            let mut calls = control
                .calls
                .lock()
                .await
                .take()
                .ok_or_else(|| tonic::Status::unavailable("one stream only"))?;
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                while let Some(call) = calls.recv().await {
                    if tx.send(Ok(call)).await.is_err() {
                        break;
                    }
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        })
    }
}

struct Results(Control);

impl tonic::server::UnaryService<BindingCallAnswer> for Results {
    type Response = BindingCallAnswerResponse;
    type Future = Answer<BindingCallAnswerResponse>;

    fn call(&mut self, request: tonic::Request<BindingCallAnswer>) -> Self::Future {
        let control = self.0.clone();
        Box::pin(async move {
            node(request.metadata())?;
            let _ = control.answers.send(request.into_inner()).await;
            Ok(tonic::Response::new(BindingCallAnswerResponse {}))
        })
    }
}

async fn calls(
    State(control): State<Control>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
        BindingCall,
        BindingCallsRequest,
    >::default());
    grpc.server_streaming(Calls(control), request)
        .await
        .map(axum::body::Body::new)
}

async fn results(
    State(control): State<Control>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::<
        BindingCallAnswerResponse,
        BindingCallAnswer,
    >::default());
    grpc.unary(Results(control), request)
        .await
        .map(axum::body::Body::new)
}

/// A directory removed at the end of the test.
struct Dir(std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn binding_calls_reach_the_environments_proxy_through_its_socket() {
    // Short: a Unix socket's path has at most 107 bytes.
    let dir = Dir(std::env::temp_dir().join(format!(
        "obc-{}",
        &Uuid::new_v4().simple().to_string()[..12]
    )));
    let tenant = Uuid::new_v4();

    // The KV namespace's database node behind the gateways' bindings listener.
    let databases = opngw_database::Databases::open(
        &dir.0.join("databases"),
        opngw_database::Limits::default(),
    )
    .await
    .unwrap_or_else(|e| fail(e));
    let kv_id = Uuid::new_v4();
    databases
        .sync(vec![opngw_database::DatabaseSpec {
            id: kv_id,
            tenant,
            token_hashes: vec![opngw_database::token_hash("test-token")],
            max_bytes: 16 << 20,
            restore: None,
            role: opngw_database::Role::default(),
            replication_token_hash: None,
        }])
        .await;
    let database_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let database_address = database_listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(database_listener, opngw_database::router(databases)).await;
    });
    let pki = crate::testing::pki();
    let gateway =
        crate::testing::gateway(&pki, vec![("cache.binding.opngw", database_address)]).await;

    // The proxy's configuration as the runner writes it, and the proxy on the socket.
    let proxy_dir = dir.0.join("bindings");
    std::fs::create_dir_all(&proxy_dir).unwrap_or_else(|e| fail(e));
    let config = Config {
        gateway: gateway.to_string(),
        ca_pem: pki.ca_pem.clone(),
        environments: vec![Environment {
            application: "a".into(),
            environment: "staging".into(),
            address: String::new(),
            cert_pem: pki.environment.0.clone(),
            key_pem: pki.environment.1.clone(),
            socket: "sockets/t1/net-a.sock".into(),
            bindings: vec![Binding {
                name: "cache".into(),
                kind: "kv".into(),
                database_id: kv_id.to_string(),
                token: "test-token".into(),
                ..Binding::default()
            }],
            ..Environment::default()
        }],
    };
    std::fs::write(
        proxy_dir.join(crate::bindsync::CONFIG_FILE),
        serde_json::to_vec(&config).unwrap_or_else(|e| fail(e)),
    )
    .unwrap_or_else(|e| fail(e));
    let state = crate::bindings::build(&config).unwrap_or_else(|e| fail(e));
    let state = Arc::new(std::sync::RwLock::new(Arc::new(state)));
    tokio::spawn(crate::bindings::sockets(proxy_dir.clone(), state));
    let socket = proxy_dir.join(&config.environments[0].socket);
    for _ in 0..100 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The control plane and the runner's loop.
    let (calls_tx, calls_rx) = mpsc::channel(8);
    let (answers_tx, mut answers) = mpsc::channel(8);
    let control = Control {
        calls: Arc::new(Mutex::new(Some(calls_rx))),
        answers: answers_tx,
    };
    let router = axum::Router::new()
        .route(
            "/opngw.runner.v1.Runner/BindingCalls",
            axum::routing::post(calls),
        )
        .route(
            "/opngw.runner.v1.Runner/BindingCallResult",
            axum::routing::post(results),
        )
        .with_state(control);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap_or_else(|e| fail(e))
        .connect_lazy();
    tokio::spawn(super::run(
        channel,
        Arc::new(tokio::sync::RwLock::new(NODE_TOKEN.to_owned())),
        proxy_dir.clone(),
    ));

    let mut pending: HashMap<String, BindingCallAnswer> = HashMap::new();
    let mut ask = async |id: &str, environment: &str, method: &str, path: &str, body: &[u8]| {
        calls_tx
            .send(BindingCall {
                id: id.to_owned(),
                application: "a".into(),
                environment: environment.to_owned(),
                method: method.to_owned(),
                path: path.to_owned(),
                headers: vec![BindingHeader {
                    name: "content-type".into(),
                    value: "application/octet-stream".into(),
                }],
                body: body.to_vec(),
                timeout_ms: 20_000,
            })
            .await
            .unwrap_or_else(|e| fail(e));
        loop {
            if let Some(answer) = pending.remove(id) {
                return answer;
            }
            let answer = tokio::time::timeout(Duration::from_secs(20), answers.recv())
                .await
                .unwrap_or_else(|_| fail(format!("no answer to {id}")))
                .unwrap_or_else(|| fail("the control plane went away"));
            pending.insert(answer.id.clone(), answer);
        }
    };

    // Discovery: the environment's bindings without credentials.
    let listing = ask("1", "staging", "GET", "/v1/bindings", b"").await;
    assert_eq!(listing.status, 200, "{listing:?}");
    let body: serde_json::Value = serde_json::from_slice(&listing.body).unwrap_or_else(|e| fail(e));
    assert_eq!(body["bindings"]["cache"]["kind"], "kv", "{body}");
    assert!(!String::from_utf8_lossy(&listing.body).contains("test-token"));
    assert!(
        listing
            .headers
            .iter()
            .any(|h| h.name == "content-type" && h.value.starts_with("application/json")),
        "{:?}",
        listing.headers
    );

    // A KV write and its read go through the real database node.
    let put = ask(
        "2",
        "staging",
        "PUT",
        "/v1/kv/cache/values/greeting",
        b"hello from opngw dev",
    )
    .await;
    assert!((200..300).contains(&put.status), "{put:?}");
    let got = ask("3", "staging", "GET", "/v1/kv/cache/values/greeting", b"").await;
    assert_eq!(got.status, 200, "{got:?}");
    assert_eq!(got.body, b"hello from opngw dev");
    let missing = ask("4", "staging", "GET", "/v1/kv/other/values/x", b"").await;
    assert_eq!(missing.status, 404, "{missing:?}");

    // Another environment has no socket here; Durable Objects stay local.
    let unbound = ask("5", "production", "GET", "/v1/bindings", b"").await;
    assert_eq!((unbound.status, unbound.error.as_str()), (0, "not_bound"));
    let objects = ask("6", "staging", "GET", "/v1/objects/ROOMS/x", b"").await;
    assert_eq!(
        (objects.status, objects.error.as_str()),
        (0, "invalid path")
    );
}
