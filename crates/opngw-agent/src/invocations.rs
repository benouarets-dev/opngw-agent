//! Cron fires and workflow calls for the workloads of this runner (opngw ADR-0087): the runner
//! keeps the `Invocations` stream open, sends each invocation as `POST <path>` to a ready
//! instance of its workload (a container's published address or an isolate's socket, the
//! addresses the runner reports for routing) and answers with `InvocationResult`.
//!
//! Never through a route and never to any other address: only workloads of the runner's current
//! assignment are called, at the address of their ready instance.
//!
//! The messages are defined here until the opngw dependency is moved to a tag that has them in
//! `opngw.runner.v1`; the wire format is the same.

use std::sync::Arc;
use std::time::{Duration, Instant};

use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use opngw_core::workload::Assignment;
use opngw_proto::runner::Container;
use tokio::sync::{RwLock, Semaphore, watch};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::run::authorized;

/// `opngw.runner.v1.InvocationsRequest`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct InvocationsRequest {}

/// `opngw.runner.v1.Invocation`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct Invocation {
    #[prost(string, tag = "1")]
    pub id: String,
    /// The workload's id.
    #[prost(string, tag = "2")]
    pub workload: String,
    /// `/.opngw/v1/scheduled` or `/.opngw/v1/workflow`.
    #[prost(string, tag = "3")]
    pub path: String,
    /// JSON, at most 1 MiB.
    #[prost(bytes = "vec", tag = "4")]
    pub body: Vec<u8>,
    /// The longest the call may take.
    #[prost(uint64, tag = "5")]
    pub timeout_ms: u64,
    /// `OPNGW_INVOCATION_TOKEN` of the workload's environment.
    #[prost(string, tag = "6")]
    pub token: String,
}

/// `opngw.runner.v1.InvocationAnswer`.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct InvocationAnswer {
    #[prost(string, tag = "1")]
    pub id: String,
    /// The HTTP status; 0 when no answer arrived.
    #[prost(uint32, tag = "2")]
    pub status: u32,
    /// The answer's body, at most 1 MiB (cut after it).
    #[prost(bytes = "vec", tag = "3")]
    pub body: Vec<u8>,
    /// Why there is no answer: `not_running`, `timeout`, `unreachable: …` or a message.
    #[prost(string, tag = "4")]
    pub error: String,
    #[prost(double, tag = "5")]
    pub duration_ms: f64,
}

/// `opngw.runner.v1.InvocationAnswerResponse`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct InvocationAnswerResponse {}

const INVOCATIONS: &str = "/opngw.runner.v1.Runner/Invocations";
const RESULT: &str = "/opngw.runner.v1.Runner/InvocationResult";
const MAX_BACKOFF: Duration = Duration::from_mins(1);
/// An older control plane has no `Invocations`: asked again this rarely, without a warning.
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
/// Invocations running at once; the rest wait for a slot.
const CONCURRENCY: usize = 16;
/// The largest body in each direction; an answer is cut after it.
const MAX_BODY: usize = 1 << 20;
/// The longest call when the control plane sends no timeout (the longest cron run).
const DEFAULT_TIMEOUT: Duration = Duration::from_mins(15);

/// The runner's current view: its assignment and the instances it reported last.
#[derive(Clone)]
pub struct State {
    pub assignment: watch::Receiver<Option<Arc<Assignment>>>,
    /// The containers (and isolates) of the runner's last report.
    pub instances: watch::Receiver<Arc<Vec<Container>>>,
}

/// Takes invocations and answers each; runs until the process ends.
pub async fn run(channel: Channel, token: Arc<RwLock<String>>, state: State) {
    let slots = Arc::new(Semaphore::new(CONCURRENCY));
    let mut backoff = Duration::from_secs(1);
    loop {
        let Ok(request) = authorized(InvocationsRequest {}, &token.read().await) else {
            return;
        };
        let mut client = tonic::client::Grpc::new(channel.clone());
        let opened = match client.ready().await {
            Ok(()) => {
                client
                    .server_streaming(
                        request,
                        PathAndQuery::from_static(INVOCATIONS),
                        tonic_prost::ProstCodec::<InvocationsRequest, Invocation>::default(),
                    )
                    .await
            }
            Err(error) => Err(tonic::Status::unavailable(error.to_string())),
        };
        match opened {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                while let Ok(Some(invocation)) = stream.message().await {
                    let (channel, token, state, slots) = (
                        channel.clone(),
                        Arc::clone(&token),
                        state.clone(),
                        Arc::clone(&slots),
                    );
                    tokio::spawn(async move {
                        let Ok(_slot) = slots.acquire_owned().await else {
                            return;
                        };
                        let answer = one(&state, invocation).await;
                        send(channel, &token, answer).await;
                    });
                }
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane sends no invocations");
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take invocations"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn send(channel: Channel, token: &RwLock<String>, answer: InvocationAnswer) {
    let Ok(request) = authorized(answer, &token.read().await) else {
        return;
    };
    let mut client = tonic::client::Grpc::new(channel);
    let sent = match client.ready().await {
        Ok(()) => client
            .unary(
                request,
                PathAndQuery::from_static(RESULT),
                tonic_prost::ProstCodec::<InvocationAnswer, InvocationAnswerResponse>::default(),
            )
            .await
            .map(|_| ()),
        Err(error) => Err(tonic::Status::unavailable(error.to_string())),
    };
    if let Err(status) = sent {
        tracing::warn!(error = status.message(), "cannot answer an invocation");
    }
}

/// The address of a ready instance of `workload`: a container that passed its readiness check
/// (`healthy`), or runs without one (`running`), or the serving generation's socket of an
/// isolate (reported `healthy`). Only workloads of the assignment count.
fn ready_address(
    assignment: Option<&Assignment>,
    instances: &[Container],
    workload: &str,
) -> Option<String> {
    let assigned = assignment.is_some_and(|a| a.workloads.iter().any(|w| w.id == workload));
    if !assigned {
        return None;
    }
    instances
        .iter()
        .filter(|c| {
            c.workload == workload
                && matches!(c.state.as_str(), "healthy" | "running")
                && !c.address.is_empty()
        })
        .min_by_key(|c| c.replica)
        .map(|c| c.address.clone())
}

async fn one(state: &State, invocation: Invocation) -> InvocationAnswer {
    let started = Instant::now();
    let address = {
        let assignment = state.assignment.borrow().clone();
        let instances = state.instances.borrow().clone();
        ready_address(assignment.as_deref(), &instances, &invocation.workload)
    };
    let result = match address {
        Some(address) => call(&address, &invocation).await,
        None => Err("not_running".to_owned()),
    };
    let (status, body, error) = match result {
        Ok((status, body)) => (status, body, String::new()),
        Err(error) => (0, Vec::new(), error),
    };
    if !error.is_empty() {
        tracing::debug!(
            invocation = invocation.id,
            workload = invocation.workload,
            error,
            "invocation without an answer"
        );
    }
    InvocationAnswer {
        id: invocation.id,
        status,
        body,
        error,
        duration_ms: started.elapsed().as_secs_f64() * 1000.0,
    }
}

/// What a tail consumer sees as the trace event of an invocation (opngw ADR-0134): Cloudflare's
/// `ScheduledEventInfo`, `QueueEventInfo` or `EmailEventInfo`, `{}` for a workflow call; sent as
/// `x-opngw-event` (JSON), which the isolate's tail takes out of the request's headers.
fn trace_event(path: &str, body: &[u8]) -> String {
    let body: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let text = |key: &str| {
        body.get(key)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
    };
    let event = match path {
        "/.opngw/v1/scheduled" => serde_json::json!({
            "cron": text("cron"),
            "scheduledTime": body.get("scheduled_time").and_then(serde_json::Value::as_f64),
        }),
        "/.opngw/v1/queue" => serde_json::json!({
            "queue": text("queue"),
            "batchSize": body.get("messages").and_then(serde_json::Value::as_array).map_or(0, Vec::len),
        }),
        "/.opngw/v1/email" => serde_json::json!({
            "mailFrom": text("from"),
            "rcptTo": text("to"),
            "rawSize": body.get("raw_size").and_then(serde_json::Value::as_u64).unwrap_or_default(),
        }),
        _ => serde_json::json!({}),
    };
    // ASCII only, so it is a header value whatever the addresses hold.
    let mut out = String::new();
    for c in event.to_string().chars() {
        if c.is_ascii() {
            out.push(c);
        } else {
            let mut units = [0u16; 2];
            for unit in c.encode_utf16(&mut units) {
                let _ = std::fmt::Write::write_fmt(&mut out, format_args!("\\u{unit:04x}"));
            }
        }
    }
    out
}

/// `POST <path>` to `address` with the token; the status and at most [`MAX_BODY`] of the body.
async fn call(address: &str, invocation: &Invocation) -> Result<(u32, Vec<u8>), String> {
    if !invocation.path.starts_with("/.opngw/") || invocation.path.contains(['?', '#', ' ']) {
        return Err("invalid path".into());
    }
    if invocation.body.len() > MAX_BODY {
        return Err("the body is larger than 1 MiB".into());
    }
    let request = Request::builder()
        .method(Method::POST)
        .uri(&invocation.path)
        .header("host", address)
        .header("user-agent", "opngw-runner")
        .header("authorization", format!("Bearer {}", invocation.token))
        .header("content-type", "application/json")
        .header(
            "x-opngw-event",
            trace_event(&invocation.path, &invocation.body),
        )
        .body(Full::new(Bytes::from(invocation.body.clone())))
        .map_err(|e| format!("invalid request: {e}"))?;
    let limit = if invocation.timeout_ms == 0 {
        DEFAULT_TIMEOUT
    } else {
        Duration::from_millis(invocation.timeout_ms)
    };
    let exchange = async {
        let stream = tokio::net::TcpStream::connect(address)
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
        let mut body = response.into_body();
        let mut out = Vec::new();
        while out.len() < MAX_BODY {
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        let room = MAX_BODY - out.len();
                        out.extend_from_slice(&data[..data.len().min(room)]);
                    }
                }
                Some(Err(error)) => return Err(format!("unreachable: {error}")),
                None => break,
            }
        }
        Ok((status, out))
    };
    tokio::time::timeout(limit, exchange)
        .await
        .map_err(|_| "timeout".to_owned())?
}

#[cfg(test)]
mod tests {
    #[test]
    fn invocations_name_their_trace_event() {
        let event = |path: &str, body: &str| -> serde_json::Value {
            serde_json::from_str(&super::trace_event(path, body.as_bytes())).unwrap()
        };
        assert_eq!(
            event(
                "/.opngw/v1/scheduled",
                r#"{"cron":"*/5 * * * *","scheduled_time":1700000000000}"#
            ),
            serde_json::json!({ "cron": "*/5 * * * *", "scheduledTime": 1_700_000_000_000.0 })
        );
        assert_eq!(
            event("/.opngw/v1/queue", r#"{"queue":"jobs","messages":[{},{}]}"#),
            serde_json::json!({ "queue": "jobs", "batchSize": 2 })
        );
        let email = super::trace_event(
            "/.opngw/v1/email",
            r#"{"from":"j\u00f6rg@example.com","to":"a@b.c","raw_size":9}"#.as_bytes(),
        );
        assert!(email.is_ascii(), "{email}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&email).unwrap(),
            serde_json::json!({ "mailFrom": "j\u{f6}rg@example.com", "rcptTo": "a@b.c", "rawSize": 9 })
        );
        assert_eq!(event("/.opngw/v1/workflow", "{}"), serde_json::json!({}));
    }

    use super::*;
    use opngw_core::workload::Workload;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn assignment(ids: &[&str]) -> Assignment {
        Assignment {
            version: 1,
            workloads: ids
                .iter()
                .map(|id| Workload {
                    id: (*id).to_owned(),
                    ..Workload::default()
                })
                .collect(),
        }
    }

    fn instance(workload: &str, replica: u32, state: &str, address: &str) -> Container {
        Container {
            workload: workload.into(),
            replica,
            state: state.into(),
            address: address.into(),
            ..Container::default()
        }
    }

    fn invocation(workload: &str, timeout_ms: u64) -> Invocation {
        Invocation {
            id: "inv-1".into(),
            workload: workload.into(),
            path: "/.opngw/v1/scheduled".into(),
            body: br#"{"cron":"* * * * *","scheduled_time":1}"#.to_vec(),
            timeout_ms,
            token: "tok".into(),
        }
    }

    fn state(assignment: Assignment, instances: Vec<Container>) -> State {
        State {
            assignment: watch::channel(Some(Arc::new(assignment))).1,
            instances: watch::channel(Arc::new(instances)).1,
        }
    }

    /// A one-request HTTP server that records the request and answers with `answer`.
    async fn server(answer: Vec<u8>) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            let mut buffer = [0u8; 4096];
            // Headers, then the body by its content-length.
            loop {
                let n = stream.read(&mut buffer).await.unwrap();
                seen.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&seen).to_string();
                if let Some(end) = text.find("\r\n\r\n") {
                    let length: usize = text
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "))
                        .and_then(|v| v.trim().parse().ok())
                        .unwrap_or(0);
                    if seen.len() >= end + 4 + length {
                        break;
                    }
                }
                if n == 0 {
                    break;
                }
            }
            let _ = stream.write_all(&answer).await;
            let _ = stream.shutdown().await;
            String::from_utf8_lossy(&seen).to_string()
        });
        (address, handle)
    }

    #[test]
    fn only_ready_instances_of_assigned_workloads_are_called() {
        let a = assignment(&["api", "iso"]);
        let instances = vec![
            instance("api", 1, "healthy", "10.0.0.5:40001"),
            instance("api", 0, "starting", "10.0.0.5:40000"),
            instance("iso", 0, "healthy", "10.0.0.5:41000"),
            instance("plain", 0, "running", "10.0.0.5:42000"),
            instance("gone", 0, "running", "10.0.0.5:43000"),
        ];
        assert_eq!(
            ready_address(Some(&a), &instances, "api").as_deref(),
            Some("10.0.0.5:40001")
        );
        assert_eq!(
            ready_address(Some(&a), &instances, "iso").as_deref(),
            Some("10.0.0.5:41000")
        );
        // Not in the assignment: never called, whatever runs.
        assert_eq!(ready_address(Some(&a), &instances, "gone"), None);
        assert_eq!(ready_address(None, &instances, "api"), None);
        let b = assignment(&["plain"]);
        assert_eq!(
            ready_address(Some(&b), &instances, "plain").as_deref(),
            Some("10.0.0.5:42000")
        );
        for state in ["starting", "unhealthy", "failed", "exited"] {
            let only = vec![instance("plain", 0, state, "10.0.0.5:42000")];
            assert_eq!(ready_address(Some(&b), &only, "plain"), None, "{state}");
        }
        let no_address = vec![instance("plain", 0, "running", "")];
        assert_eq!(ready_address(Some(&b), &no_address, "plain"), None);
    }

    #[tokio::test]
    async fn the_call_carries_the_token_and_the_body() {
        let (address, seen) =
            server(b"HTTP/1.1 200 OK\r\ncontent-length: 11\r\n\r\n{\"ok\":true}".to_vec()).await;
        let state = state(
            assignment(&["api"]),
            vec![instance("api", 0, "healthy", &address)],
        );
        let answer = one(&state, invocation("api", 5000)).await;
        assert_eq!(answer.id, "inv-1");
        assert_eq!(answer.error, "");
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, br#"{"ok":true}"#);
        assert!(answer.duration_ms > 0.0);
        let request = seen.await.unwrap();
        assert!(
            request.starts_with("POST /.opngw/v1/scheduled HTTP/1.1\r\n"),
            "{request}"
        );
        assert!(
            request.contains("authorization: Bearer tok\r\n"),
            "{request}"
        );
        assert!(request.contains("content-type: application/json\r\n"));
        assert!(request.ends_with(r#"{"cron":"* * * * *","scheduled_time":1}"#));
    }

    #[tokio::test]
    async fn any_status_is_passed_on() {
        let (address, _seen) =
            server(b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 2\r\n\r\n{}".to_vec()).await;
        let state = state(
            assignment(&["api"]),
            vec![instance("api", 0, "running", &address)],
        );
        let answer = one(&state, invocation("api", 5000)).await;
        assert_eq!((answer.status, answer.error.as_str()), (401, ""));
    }

    #[tokio::test]
    async fn a_long_answer_is_cut_after_one_mebibyte() {
        let size = MAX_BODY + 4096;
        let mut answer = format!("HTTP/1.1 200 OK\r\ncontent-length: {size}\r\n\r\n").into_bytes();
        answer.extend(std::iter::repeat_n(b'x', size));
        let (address, _seen) = server(answer).await;
        let state = state(
            assignment(&["api"]),
            vec![instance("api", 0, "healthy", &address)],
        );
        let answer = one(&state, invocation("api", 10_000)).await;
        assert_eq!(answer.status, 200, "{}", answer.error);
        assert_eq!(answer.body.len(), MAX_BODY);
    }

    #[tokio::test]
    async fn no_ready_instance_timeouts_and_failures_are_errors() {
        let none = state(assignment(&["api"]), Vec::new());
        let answer = one(&none, invocation("api", 1000)).await;
        assert_eq!((answer.status, answer.error.as_str()), (0, "not_running"));

        // Accepts, never answers.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent = listener.local_addr().unwrap().to_string();
        let keep = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(stream);
        });
        let slow = state(
            assignment(&["api"]),
            vec![instance("api", 0, "healthy", &silent)],
        );
        let answer = one(&slow, invocation("api", 200)).await;
        assert_eq!((answer.status, answer.error.as_str()), (0, "timeout"));
        keep.abort();

        // Nothing listens there any more.
        let closed = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().to_string()
        };
        let gone = state(
            assignment(&["api"]),
            vec![instance("api", 0, "healthy", &closed)],
        );
        let answer = one(&gone, invocation("api", 2000)).await;
        assert_eq!(answer.status, 0);
        assert!(
            answer.error.starts_with("unreachable: "),
            "{}",
            answer.error
        );

        let mut odd = invocation("api", 1000);
        odd.path = "/admin".into();
        assert_eq!(one(&gone, odd).await.error, "invalid path");
    }
}
