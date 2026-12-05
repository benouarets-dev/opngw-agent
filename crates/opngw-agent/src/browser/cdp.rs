//! A small Chrome `DevTools` Protocol client for quick actions: commands with ids over the
//! browser's WebSocket (flat sessions), answers by id, events to every subscriber.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>;

/// Largest CDP message (a full-page screenshot in base64).
const MAX_MESSAGE: usize = 256 << 20;

/// A connection to a browser target.
#[derive(Debug, Clone)]
pub(crate) struct Cdp {
    outgoing: mpsc::UnboundedSender<Message>,
    pending: Pending,
    next: Arc<AtomicU64>,
    events: broadcast::Sender<Value>,
}

impl Cdp {
    /// Connects to `ws://<address><path>`.
    pub(crate) async fn connect(address: SocketAddr, path: &str) -> Result<Self, String> {
        let mut config = WebSocketConfig::default();
        config.max_message_size = Some(MAX_MESSAGE);
        config.max_frame_size = Some(MAX_MESSAGE);
        let (socket, _) = tokio_tungstenite::connect_async_with_config(
            format!("ws://{address}{path}"),
            Some(config),
            false,
        )
        .await
        .map_err(|e| format!("cannot reach the browser: {e}"))?;
        let (mut sink, mut stream) = socket.split();
        let (outgoing, mut queue) = mpsc::unbounded_channel::<Message>();
        tokio::spawn(async move {
            while let Some(message) = queue.recv().await {
                if sink.send(message).await.is_err() {
                    break;
                }
            }
        });
        let pending: Pending = Arc::default();
        let (events, _) = broadcast::channel(1024);
        let (answers, sent) = (Arc::clone(&pending), events.clone());
        tokio::spawn(async move {
            while let Some(Ok(message)) = stream.next().await {
                let Message::Text(text) = message else {
                    continue;
                };
                let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
                    continue;
                };
                if let Some(id) = value.get("id").and_then(Value::as_u64) {
                    let waiting = answers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&id);
                    if let Some(waiting) = waiting {
                        let result = value.get("error").map_or_else(
                            || Ok(value.get("result").cloned().unwrap_or(Value::Null)),
                            |e| {
                                Err(e
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("CDP error")
                                    .to_owned())
                            },
                        );
                        let _ = waiting.send(result);
                    }
                } else {
                    let _ = sent.send(value);
                }
            }
            // The connection ended: every waiting command fails.
            answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
        });
        Ok(Self {
            outgoing,
            pending,
            next: Arc::new(AtomicU64::new(1)),
            events,
        })
    }

    /// Events from now on.
    pub(crate) fn events(&self) -> broadcast::Receiver<Value> {
        self.events.subscribe()
    }

    /// A command, in a target's session or the browser's; fails after `timeout`.
    pub(crate) async fn call(
        &self,
        session: Option<&str>,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut message = json!({ "id": id, "method": method, "params": params });
        if let Some(session) = session {
            message["sessionId"] = json!(session);
        }
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, tx);
        self.outgoing
            .send(Message::Text(message.to_string().into()))
            .map_err(|_| "the browser connection closed".to_owned())?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => result.map_err(|e| format!("{method}: {e}")),
            Ok(Err(_)) => Err("the browser connection closed".into()),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&id);
                Err(format!("{method} timed out"))
            }
        }
    }
}
