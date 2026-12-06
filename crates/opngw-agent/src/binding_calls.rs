//! Binding calls of `opngw dev --remote` (opngw ADR-0124 §10): the runner keeps the
//! `BindingCalls` stream open, sends each call to the host's bindings proxy on the environment's
//! socket, as an isolate of the environment would (`Host: opngw-bindings`), and answers with
//! `BindingCallResult`. The proxy holds the credentials; the control plane only relays.
//!
//! Only the socket of an environment in the proxy's current configuration is called, and only
//! paths of the bindings RPC (`/v1/…`) other than Durable Objects, their containers and the
//! PostgreSQL accessor, which stay local.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use opngw_proto::runner::runner_client::RunnerClient;
use opngw_proto::runner::{BindingCall, BindingCallAnswer, BindingCallsRequest, BindingHeader};
use tokio::sync::{RwLock, Semaphore};
use tonic::transport::Channel;

use crate::bindings::{Config, RPC_HOST};
use crate::run::authorized;

const MAX_BACKOFF: Duration = Duration::from_mins(1);
/// An older control plane has no `BindingCalls`: asked again this rarely, without a warning.
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
/// Calls running at once; the rest wait for a slot.
const CONCURRENCY: usize = 16;
/// The largest body in each direction; a longer answer is an error, never cut.
const MAX_BODY: usize = 4 << 20;
/// The longest call when the control plane sends no timeout, and the longest it may ask for.
const DEFAULT_TIMEOUT: Duration = Duration::from_mins(2);
const MAX_TIMEOUT: Duration = Duration::from_mins(5);
/// Most headers passed on, each way.
const MAX_HEADERS: usize = 64;
/// Paths that stay with the developer (`/v1/<kind>/…`).
const LOCAL_ONLY: [&str; 3] = ["objects", "containers", "postgres"];
/// Headers never passed on in either direction: hop-by-hop, framing and the caller's routing.
const DROPPED: [&str; 10] = [
    "host",
    "authorization",
    "connection",
    "keep-alive",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "proxy-connection",
];

/// Takes binding calls and answers each; runs until the process ends. `dir` is the bindings
/// proxy's directory: its configuration file and the environments' sockets.
pub async fn run(channel: Channel, token: Arc<RwLock<String>>, dir: PathBuf) {
    let slots = Arc::new(Semaphore::new(CONCURRENCY));
    let dir = Arc::new(dir);
    let mut backoff = Duration::from_secs(1);
    loop {
        let Ok(request) = authorized(BindingCallsRequest {}, &token.read().await) else {
            return;
        };
        let mut client = RunnerClient::new(channel.clone());
        match client.binding_calls(request).await {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                while let Ok(Some(call)) = stream.message().await {
                    let (client, token, dir, slots) = (
                        client.clone(),
                        Arc::clone(&token),
                        Arc::clone(&dir),
                        Arc::clone(&slots),
                    );
                    tokio::spawn(async move {
                        let Ok(_slot) = slots.acquire_owned().await else {
                            return;
                        };
                        let answer = one(&dir, call).await;
                        send(client, &token, answer).await;
                    });
                }
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane sends no binding calls");
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take binding calls"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn send(
    mut client: RunnerClient<Channel>,
    token: &RwLock<String>,
    answer: BindingCallAnswer,
) {
    let Ok(request) = authorized(answer, &token.read().await) else {
        return;
    };
    if let Err(status) = client.binding_call_result(request).await {
        tracing::warn!(error = status.message(), "cannot answer a binding call");
    }
}

/// Runs one call against the proxy.
pub(crate) async fn one(dir: &Path, call: BindingCall) -> BindingCallAnswer {
    let started = Instant::now();
    let result = match socket(dir, &call.application, &call.environment).await {
        Ok(socket) => exchange(&socket, &call).await,
        Err(error) => Err(error),
    };
    let (status, headers, body, error) = match result {
        Ok((status, headers, body)) => (status, headers, body, String::new()),
        Err(error) => (0, Vec::new(), Vec::new(), error),
    };
    if !error.is_empty() {
        tracing::debug!(
            call = call.id,
            application = call.application,
            environment = call.environment,
            error,
            "binding call without an answer"
        );
    }
    BindingCallAnswer {
        id: call.id,
        status,
        headers,
        body,
        error,
        duration_ms: started.elapsed().as_secs_f64() * 1000.0,
    }
}

/// The environment's socket in the proxy's current configuration.
async fn socket(dir: &Path, application: &str, environment: &str) -> Result<PathBuf, String> {
    let bytes = match tokio::fs::read(dir.join(crate::bindsync::CONFIG_FILE)).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err("not_bound".into()),
        Err(e) => return Err(format!("unreachable: {e}")),
    };
    let config: Config = serde_json::from_slice(&bytes).map_err(|e| format!("unreachable: {e}"))?;
    config
        .environments
        .iter()
        .find(|e| e.application == application && e.environment == environment)
        .filter(|e| !e.socket.is_empty())
        .map(|e| dir.join(&e.socket))
        .ok_or_else(|| "not_bound".to_owned())
}

/// Whether `path` is a call of the bindings RPC that may leave the developer's machine.
fn allowed(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/v1/") else {
        return false;
    };
    let route = rest.split('?').next().unwrap_or_default();
    let kind = route.split('/').next().unwrap_or_default();
    !kind.is_empty()
        && !LOCAL_ONLY.contains(&kind)
        && !path.contains(['#', ' ', '\r', '\n', '\t'])
        && !route.split('/').any(|s| s == ".." || s == ".")
}

fn passed(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    !DROPPED.contains(&name.as_str())
}

type Answered = (u32, Vec<BindingHeader>, Vec<u8>);

/// `<method> <path>` with the headers and the body to the proxy on `socket`.
async fn exchange(socket: &Path, call: &BindingCall) -> Result<Answered, String> {
    if !allowed(&call.path) {
        return Err("invalid path".into());
    }
    if call.body.len() > MAX_BODY {
        return Err("too_large".into());
    }
    let method = Method::from_bytes(call.method.as_bytes()).map_err(|_| "invalid method")?;
    let mut request = Request::builder()
        .method(method)
        .uri(&call.path)
        .header("host", RPC_HOST);
    for header in call
        .headers
        .iter()
        .filter(|h| passed(&h.name))
        .take(MAX_HEADERS)
    {
        request = request.header(header.name.as_str(), header.value.as_str());
    }
    let request = request
        .body(Full::new(Bytes::from(call.body.clone())))
        .map_err(|e| format!("invalid request: {e}"))?;
    let limit = match call.timeout_ms {
        0 => DEFAULT_TIMEOUT,
        ms => Duration::from_millis(ms).min(MAX_TIMEOUT),
    };
    let exchange = async {
        let stream = tokio::net::UnixStream::connect(socket)
            .await
            .map_err(|e| format!("unreachable: {e}"))?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| format!("unreachable: {e}"))?;
        tokio::spawn(connection);
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| format!("unreachable: {e}"))?;
        let status = u32::from(response.status().as_u16());
        let headers: Vec<BindingHeader> = response
            .headers()
            .iter()
            .filter(|(name, _)| passed(name.as_str()))
            .filter_map(|(name, value)| {
                Some(BindingHeader {
                    name: name.as_str().to_owned(),
                    value: value.to_str().ok()?.to_owned(),
                })
            })
            .take(MAX_HEADERS)
            .collect();
        let body = http_body_util::Limited::new(response.into_body(), MAX_BODY)
            .collect()
            .await
            .map_err(|e| {
                if e.is::<http_body_util::LengthLimitError>() {
                    "too_large".to_owned()
                } else {
                    format!("unreachable: {e}")
                }
            })?
            .to_bytes();
        Ok((status, headers, body.to_vec()))
    };
    tokio::time::timeout(limit, exchange)
        .await
        .map_err(|_| "timeout".to_owned())?
}

#[cfg(test)]
mod e2e;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_remote_paths_of_the_bindings_rpc_are_called() {
        for path in [
            "/v1/bindings",
            "/v1/kv/cache/values/a?expiration_ttl=60",
            "/v1/sqlite/db/query",
            "/v1/buckets/files/a%20b",
        ] {
            assert!(allowed(path), "{path}");
        }
        for path in [
            "/v2/bindings",
            "/v1/",
            "/v1/objects/ROOMS/x",
            "/v1/containers/x",
            "/v1/postgres/db",
            "/v1/kv/../objects/x",
            "/v1/kv/a b",
            "/__scheduled",
            "http://elsewhere/v1/bindings",
        ] {
            assert!(!allowed(path), "{path}");
        }
    }

    #[test]
    fn framing_and_credentials_are_not_passed_on() {
        assert!(passed("content-type"));
        assert!(passed("x-opngw-session"));
        for name in [
            "Host",
            "authorization",
            "Transfer-Encoding",
            "content-length",
        ] {
            assert!(!passed(name), "{name}");
        }
    }

    #[tokio::test]
    async fn an_environment_without_a_socket_is_not_bound() {
        let dir =
            std::env::temp_dir().join(format!("opngw-binding-calls-{}", uuid::Uuid::new_v4()));
        let call = |application: &str| BindingCall {
            id: "1".into(),
            application: application.into(),
            environment: "staging".into(),
            method: "GET".into(),
            path: "/v1/bindings".into(),
            ..BindingCall::default()
        };
        // No configuration yet.
        let answer = one(&dir, call("a")).await;
        assert_eq!((answer.status, answer.error.as_str()), (0, "not_bound"));
        std::fs::create_dir_all(&dir).unwrap_or_else(|e| crate::testing::fail(e));
        let config = Config {
            environments: vec![crate::bindings::Environment {
                application: "a".into(),
                environment: "staging".into(),
                socket: "sockets/t/n.sock".into(),
                ..crate::bindings::Environment::default()
            }],
            ..Config::default()
        };
        std::fs::write(
            dir.join(crate::bindsync::CONFIG_FILE),
            serde_json::to_vec(&config).unwrap_or_else(|e| crate::testing::fail(e)),
        )
        .unwrap_or_else(|e| crate::testing::fail(e));
        let answer = one(&dir, call("b")).await;
        assert_eq!(answer.error, "not_bound");
        // Configured, but the proxy has not opened the socket.
        let answer = one(&dir, call("a")).await;
        assert!(answer.error.starts_with("unreachable"), "{}", answer.error);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
