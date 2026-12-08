//! HTTP/2 connections to the gateways per service binding, reused across calls (opngw ADR-0162
//! §4): a call takes the least busy open connection of its binding, a new one only when all have
//! [`MAX_STREAMS`] calls in flight (at most [`MAX_CONNECTIONS`]; past that the least busy one
//! queues). Connections unused for [`IDLE`] or closed by the gateways are dropped.
//!
//! Each gateway connection reaches one instance of the target, so a busy binding spreads over
//! up to [`MAX_CONNECTIONS`] connections, and a redeployed target is reached again once its old
//! connections close.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use hyper::client::conn::http2::SendRequest;

use super::Body;

/// Calls in flight on one connection before another is opened.
pub(crate) const MAX_STREAMS: usize = 100;
/// Connections per binding at most.
pub(crate) const MAX_CONNECTIONS: usize = 8;
/// Time an unused connection is kept.
pub(crate) const IDLE: Duration = Duration::from_secs(60);

struct Connection {
    sender: SendRequest<Body>,
    streams: Arc<AtomicUsize>,
    used: Instant,
}

/// The reused connections of an environment's service bindings, by binding name.
#[derive(Default)]
pub(crate) struct Pool(Mutex<HashMap<String, Vec<Connection>>>);

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Pool")
    }
}

/// One call's share of a connection, counted until the lease is dropped (with the response's
/// body).
pub(crate) struct Lease {
    pub(crate) sender: SendRequest<Body>,
    streams: Arc<AtomicUsize>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.streams.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Pool {
    /// An open connection of `binding` for one more call, unless a new one should be opened.
    pub(crate) fn take(&self, binding: &str) -> Option<Lease> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let connections = all.get_mut(binding)?;
        let now = Instant::now();
        connections.retain(|c| {
            !c.sender.is_closed()
                && (c.streams.load(Ordering::Relaxed) > 0 || now.duration_since(c.used) < IDLE)
        });
        let full = connections.len() >= MAX_CONNECTIONS;
        let connection = connections
            .iter_mut()
            .min_by_key(|c| c.streams.load(Ordering::Relaxed))
            .filter(|c| full || c.streams.load(Ordering::Relaxed) < MAX_STREAMS)?;
        connection.used = now;
        connection.streams.fetch_add(1, Ordering::Relaxed);
        Some(Lease {
            sender: connection.sender.clone(),
            streams: Arc::clone(&connection.streams),
        })
    }

    /// Keeps a new connection of `binding` and leases it for the call that opened it.
    pub(crate) fn add(&self, binding: &str, sender: SendRequest<Body>) -> Lease {
        let streams = Arc::new(AtomicUsize::new(1));
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let connections = all.entry(binding.to_owned()).or_default();
        if connections.len() < MAX_CONNECTIONS {
            connections.push(Connection {
                sender: sender.clone(),
                streams: Arc::clone(&streams),
                used: Instant::now(),
            });
        }
        Lease { sender, streams }
    }

    /// Open connections of `binding`.
    #[cfg(test)]
    pub(crate) fn len(&self, binding: &str) -> usize {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(binding)
            .map_or(0, |c| c.iter().filter(|c| !c.sender.is_closed()).count())
    }
}

#[cfg(test)]
mod tests {
    use hyper_util::rt::{TokioExecutor, TokioIo};

    use super::*;
    use crate::testing::fail;

    /// A client connection to an HTTP/2 server on an in-memory pipe, and the task serving it.
    async fn connection() -> (SendRequest<Body>, tokio::task::JoinHandle<()>) {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let serving = tokio::spawn(async move {
            let service = hyper::service::service_fn(|_| async {
                Ok::<_, std::convert::Infallible>(hyper::Response::new(super::super::empty()))
            });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server), service)
                .await;
        });
        let (sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(client))
                .await
                .unwrap_or_else(|e| fail(e));
        tokio::spawn(connection);
        (sender, serving)
    }

    #[tokio::test]
    async fn busy_connections_get_company_and_closed_ones_are_dropped() {
        let pool = Pool::default();
        assert!(pool.take("payments").is_none(), "nothing open yet");
        let (first, serving) = connection().await;
        let held: Vec<Lease> = std::iter::once(pool.add("payments", first))
            .chain((1..MAX_STREAMS).map(|_| pool.take("payments").unwrap_or_else(|| fail("open"))))
            .collect();
        // Full: the next call opens another connection.
        assert!(pool.take("payments").is_none());
        let (second, _second_serving) = connection().await;
        let other = pool.add("payments", second);
        assert_eq!(pool.len("payments"), 2);
        drop(held);
        // The idle first connection is the least busy again.
        let again = pool.take("payments").unwrap_or_else(|| fail("reused"));
        assert!(!again.sender.is_closed());
        drop((again, other));
        // A connection the far side closed is not handed out again.
        serving.abort();
        for _ in 0..50 {
            if pool.len("payments") == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(pool.len("payments"), 1);
        let lease = pool
            .take("payments")
            .unwrap_or_else(|| fail("the open one"));
        assert!(!lease.sender.is_closed());
    }
}
