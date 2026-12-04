//! Push signal for queue sends (opngw ADR-0090 addendum): the bindings proxy tells the runner of
//! its host that an environment sent messages to a queue, over a Unix datagram socket in the
//! directory they share; the runner passes it on to the control plane (`Runner/QueueSent`), whose
//! dispatcher then looks at the environment's queues at once instead of at its next pass.
//!
//! Best effort on every hop: a lost signal costs latency, never a message, since the control
//! plane's pass keeps polling. An older runner has no socket (the proxy's datagram goes nowhere);
//! an older control plane answers `Unimplemented` (the runner stops passing signals on for a
//! while).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::RwLock;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::run::authorized;

/// The socket's name in the shared directory.
pub(crate) const SOCKET: &str = "queue-signal.sock";
/// Largest datagram (an environment id and a queue name in JSON).
const MAX_DATAGRAM: usize = 1024;
/// Signals that arrive within this window go out as one call per environment.
const GATHER: Duration = Duration::from_millis(10);
/// How long the runner waits before trying a control plane without `QueueSent` again.
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
const QUEUE_SENT: &str = "/opngw.runner.v1.Runner/QueueSent";

/// `opngw.runner.v1.QueueSentRequest`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueueSentRequest {
    #[prost(string, tag = "1")]
    pub application: String,
    #[prost(string, tag = "2")]
    pub environment: String,
    #[prost(string, repeated, tag = "3")]
    pub queues: Vec<String>,
}

/// `opngw.runner.v1.QueueSentResponse`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueueSentResponse {}

/// The proxy's shared directory, set once when it starts.
static DIR: OnceLock<PathBuf> = OnceLock::new();

/// Remembers the proxy's shared directory (the configuration file's).
pub(crate) fn set_dir(dir: &Path) {
    let _ = DIR.set(dir.to_path_buf());
}

/// The proxy's side: environment `environment` (`<application>/<environment>`) sent messages to
/// `queue`. Never blocks and never fails.
pub(crate) fn sent(environment: &str, queue: &str) {
    if let Some(dir) = DIR.get() {
        send_to(dir, environment, queue);
    }
}

fn send_to(dir: &Path, environment: &str, queue: &str) {
    let datagram = serde_json::json!({ "environment": environment, "queue": queue }).to_string();
    if let Ok(socket) = std::os::unix::net::UnixDatagram::unbound() {
        let _ = socket.set_nonblocking(true);
        let _ = socket.send_to(datagram.as_bytes(), dir.join(SOCKET));
    }
}

/// One signal from a datagram: application, environment and queue.
fn parse(datagram: &[u8]) -> Option<(String, String, String)> {
    let value: serde_json::Value = serde_json::from_slice(datagram).ok()?;
    let (application, environment) = value["environment"].as_str()?.split_once('/')?;
    let queue = value["queue"].as_str()?;
    if application.is_empty() || environment.is_empty() || queue.is_empty() {
        return None;
    }
    Some((
        application.to_owned(),
        environment.to_owned(),
        queue.to_owned(),
    ))
}

/// The runner's side: takes the proxy's signals on `<dir>/queue-signal.sock` and passes them on
/// to the control plane; runs until the process ends.
pub async fn run(dir: PathBuf, channel: Channel, token: Arc<RwLock<String>>) {
    let path = dir.join(SOCKET);
    let _ = std::fs::remove_file(&path);
    let socket = match tokio::net::UnixDatagram::bind(&path) {
        Ok(socket) => socket,
        Err(error) => {
            tracing::warn!(socket = %path.display(), %error, "no queue signals from the bindings proxy");
            return;
        }
    };
    let mut buffer = vec![0u8; MAX_DATAGRAM];
    let mut unsupported_until: Option<Instant> = None;
    loop {
        let Ok(n) = socket.recv(&mut buffer).await else {
            continue;
        };
        let mut gathered: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        let mut add = |datagram: &[u8]| {
            if let Some((application, environment, queue)) = parse(datagram) {
                let queues = gathered.entry((application, environment)).or_default();
                if !queues.contains(&queue) {
                    queues.push(queue);
                }
            }
        };
        add(&buffer[..n]);
        let deadline = tokio::time::Instant::now() + GATHER;
        while let Ok(Ok(n)) = tokio::time::timeout_at(deadline, socket.recv(&mut buffer)).await {
            add(&buffer[..n]);
        }
        if unsupported_until.is_some_and(|until| Instant::now() < until) {
            continue;
        }
        for ((application, environment), queues) in gathered {
            let request = QueueSentRequest {
                application,
                environment,
                queues,
            };
            match send(channel.clone(), &token, request).await {
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    tracing::debug!("the control plane takes no queue signals");
                    unsupported_until = Some(Instant::now() + UNSUPPORTED_RETRY);
                    break;
                }
                Err(status) => {
                    tracing::debug!(error = status.message(), "cannot pass a queue signal on");
                }
                Ok(()) => {}
            }
        }
    }
}

async fn send(
    channel: Channel,
    token: &RwLock<String>,
    message: QueueSentRequest,
) -> Result<(), tonic::Status> {
    let request = authorized(message, &token.read().await).map_err(tonic::Status::internal)?;
    let mut client = tonic::client::Grpc::new(channel);
    client
        .ready()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    client
        .unary(
            request,
            PathAndQuery::from_static(QUEUE_SENT),
            tonic_prost::ProstCodec::<QueueSentRequest, QueueSentResponse>::default(),
        )
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datagrams_name_an_environment_and_a_queue() {
        assert_eq!(
            parse(br#"{"environment":"0b6c/production","queue":"jobs"}"#),
            Some(("0b6c".into(), "production".into(), "jobs".into()))
        );
        assert_eq!(parse(br#"{"environment":"nope","queue":"jobs"}"#), None);
        assert_eq!(parse(b"garbage"), None);
    }

    #[tokio::test]
    async fn the_proxy_reaches_the_runners_socket() {
        let dir = std::env::temp_dir().join(format!("opngw-qs-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let socket = tokio::net::UnixDatagram::bind(dir.join(SOCKET)).unwrap();
        send_to(&dir, "app/production", "jobs");
        let mut buffer = [0u8; MAX_DATAGRAM];
        let n = tokio::time::timeout(Duration::from_secs(2), socket.recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            parse(&buffer[..n]),
            Some(("app".into(), "production".into(), "jobs".into()))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
