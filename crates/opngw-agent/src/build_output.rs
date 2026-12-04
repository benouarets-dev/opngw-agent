//! Output of a build while it runs (opngw ADR-0102 addendum): the build's lines go to a sender
//! task that passes them to the control plane in chunks (`Runner/BuildOutput`), in order and one
//! call at a time, so the console can show them live.
//!
//! Best effort: the build never waits for it. Lines that don't fit the queue are dropped and the
//! next chunk says so; after 1 MiB per build the runner stops sending (the end of the log still
//! goes with the build's result). A control plane without the call answers `Unimplemented`; the
//! runner then sends no output for a while. Any other error or `stop` ends the output of that
//! build only.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opngw_proto::runner::BuildOutputChunk;
use opngw_proto::runner::runner_client::RunnerClient;
use tokio::sync::{RwLock, mpsc};
use tonic::transport::Channel;

use crate::run::authorized;

/// Most text per chunk.
pub(crate) const CHUNK: usize = 16 * 1024;
/// Most output sent per build.
pub(crate) const BUILD_MAX: usize = 1024 * 1024;
/// A chunk goes out at the latest this long after its first line.
const FLUSH: Duration = Duration::from_millis(500);
/// Lines waiting for the sender task.
const QUEUE: usize = 1024;
/// How long the runner sends no output after a control plane answered `Unimplemented`.
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
/// Longest the result waits for the last chunk.
const DRAIN: Duration = Duration::from_secs(5);

/// Until when the control plane is known not to take output.
static UNSUPPORTED: Mutex<Option<Instant>> = Mutex::new(None);

fn unsupported() -> bool {
    UNSUPPORTED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_some_and(|until| Instant::now() < until)
}

/// Where a build writes its lines; cheap to clone, never blocks.
#[derive(Debug, Clone)]
pub(crate) struct Sink {
    lines: mpsc::Sender<String>,
    /// A line was dropped (the queue was full).
    dropped: Arc<AtomicBool>,
}

impl Sink {
    /// Passes one line of output on (with its newline).
    pub(crate) fn line(&self, line: String) {
        if self.lines.try_send(line).is_err() {
            self.dropped.store(true, Ordering::Relaxed);
        }
    }
}

/// The sender task of one build.
#[derive(Debug)]
pub(crate) struct Live {
    task: tokio::task::JoinHandle<()>,
}

impl Live {
    /// Waits (briefly) until the last chunk went out, so the output arrives before the result.
    pub(crate) async fn finish(self) {
        let _ = tokio::time::timeout(DRAIN, self.task).await;
    }
}

/// Starts sending the output of build `id`; `None` while the control plane doesn't take output.
pub(crate) fn start(
    channel: Channel,
    token: Arc<RwLock<String>>,
    id: String,
) -> Option<(Sink, Live)> {
    if unsupported() {
        return None;
    }
    let (tx, rx) = mpsc::channel(QUEUE);
    let dropped = Arc::new(AtomicBool::new(false));
    let sink = Sink {
        lines: tx,
        dropped: Arc::clone(&dropped),
    };
    let client = RunnerClient::new(channel);
    let task = tokio::spawn(async move {
        let send = move |chunk: BuildOutputChunk| {
            let token = Arc::clone(&token);
            let mut client = client.clone();
            async move {
                let request = authorized(chunk, &token.read().await)?;
                match client.build_output(request).await {
                    Ok(response) => Ok(!response.into_inner().stop),
                    Err(status) if status.code() == tonic::Code::Unimplemented => {
                        *UNSUPPORTED
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) =
                            Some(Instant::now() + UNSUPPORTED_RETRY);
                        Err("the control plane takes no build output".to_owned())
                    }
                    Err(status) => Err(status.message().to_owned()),
                }
            }
        };
        if let Err(error) = forward(rx, &dropped, &id, send).await {
            tracing::debug!(build = id, error, "live build output ends");
        }
    });
    Some((sink, Live { task }))
}

/// Gathers lines into chunks and sends them until the build ends (the sink is dropped), the
/// limit is reached or the control plane says stop (`Ok(false)`) or fails.
async fn forward<F, Fut>(
    mut rx: mpsc::Receiver<String>,
    dropped: &AtomicBool,
    id: &str,
    mut send: F,
) -> Result<(), String>
where
    F: FnMut(BuildOutputChunk) -> Fut,
    Fut: std::future::Future<Output = Result<bool, String>>,
{
    let mut seq = 0;
    let mut total = 0;
    let mut text = String::new();
    let mut open = true;
    while open {
        // The first line, then more until the chunk is full or FLUSH passed.
        match rx.recv().await {
            Some(line) => text.push_str(&line),
            None => open = false,
        }
        let deadline = tokio::time::Instant::now() + FLUSH;
        while open && text.len() < CHUNK {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(line)) => text.push_str(&line),
                Ok(None) => open = false,
                Err(_) => break,
            }
        }
        while !text.is_empty() || (!open && dropped.load(Ordering::Relaxed)) {
            let mut piece = split_off_chunk(&mut text);
            let last = total + piece.len() >= BUILD_MAX;
            if last {
                piece.truncate(floor_boundary(&piece, BUILD_MAX - total));
            }
            total += piece.len();
            let chunk = BuildOutputChunk {
                id: id.to_owned(),
                seq,
                text: piece,
                truncated: dropped.swap(false, Ordering::Relaxed),
                last,
            };
            seq += 1;
            if !send(chunk).await? || last {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Takes the first [`CHUNK`] bytes (at a character boundary) off `text`.
fn split_off_chunk(text: &mut String) -> String {
    if text.len() <= CHUNK {
        return std::mem::take(text);
    }
    let rest = text.split_off(floor_boundary(text, CHUNK));
    std::mem::replace(text, rest)
}

/// The largest character boundary of `text` at or below `at`.
fn floor_boundary(text: &str, mut at: usize) -> usize {
    at = at.min(text.len());
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `forward` over `lines` and returns the chunks it sent; `stop_after` chunks are
    /// answered with `stop`.
    async fn chunks(lines: Vec<String>, dropped: bool, stop_after: usize) -> Vec<BuildOutputChunk> {
        let (tx, rx) = mpsc::channel(lines.len().max(1));
        for line in lines {
            tx.try_send(line).unwrap();
        }
        drop(tx);
        let flag = AtomicBool::new(dropped);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        forward(rx, &flag, "b1", move |chunk| {
            let record = Arc::clone(&record);
            async move {
                let mut seen = record.lock().unwrap();
                seen.push(chunk);
                Ok(seen.len() < stop_after)
            }
        })
        .await
        .unwrap();
        seen.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn lines_go_out_in_ordered_bounded_chunks() {
        let lines: Vec<String> = (0..2000).map(|i| format!("#{i} step é\n")).collect();
        let all: String = lines.concat();
        let sent = chunks(lines, false, usize::MAX).await;
        assert!(sent.len() > 1);
        for (i, chunk) in sent.iter().enumerate() {
            assert_eq!(chunk.seq, i as u64);
            assert_eq!(chunk.id, "b1");
            assert!(chunk.text.len() <= CHUNK);
            assert!(!chunk.truncated && !chunk.last);
        }
        let joined: String = sent.iter().map(|c| c.text.as_str()).collect();
        assert_eq!(joined, all);
    }

    #[tokio::test]
    async fn output_stops_at_the_limit_or_when_asked() {
        let line = format!("{}\n", "x".repeat(CHUNK - 1));
        let sent = chunks(vec![line.clone(); 100], false, usize::MAX).await;
        let total: usize = sent.iter().map(|c| c.text.len()).sum();
        assert_eq!(total, BUILD_MAX);
        assert!(sent.last().unwrap().last);
        assert_eq!(sent.iter().filter(|c| c.last).count(), 1);

        let sent = chunks(vec![line; 10], false, 2).await;
        assert_eq!(sent.len(), 2, "stopped");
    }

    #[tokio::test]
    async fn dropped_lines_are_marked() {
        let sent = chunks(vec!["a\n".into()], true, usize::MAX).await;
        assert_eq!(sent.len(), 1);
        assert!(sent[0].truncated);
        // A long line is split at a character boundary.
        let mut text = format!("{}é", "x".repeat(CHUNK - 1));
        let first = split_off_chunk(&mut text);
        assert_eq!(first.len(), CHUNK - 1);
        assert_eq!(text, "é");
    }
}
