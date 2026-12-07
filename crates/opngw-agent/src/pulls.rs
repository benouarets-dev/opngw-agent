//! Image pulls in the background. A slow pull (a large image, a busy disk) used to hold up the
//! whole reconcile pass, for up to 15 minutes: an isolate host of the previous version was not
//! retired, other workloads were not started (TST 2026-12-06). Now the pass starts the pull and
//! goes on; the workload waits for its image and is created in a later pass.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::sync::Notify;

use crate::docker::Docker;

/// The start of the error of [`Pulls::ensure`] while the image is still being pulled.
const PULLING: &str = "pulling the image";

/// Whether an error only says the image is still being pulled (not a failure).
pub fn is_pulling(error: &str) -> bool {
    error.starts_with(PULLING)
}

/// Pulls in flight (`None`) or failed (`Some(error)`, reported once, then tried again), by
/// image, and a signal when one ends.
#[derive(Debug, Clone, Default)]
pub struct Pulls {
    images: Arc<Mutex<HashMap<String, Option<String>>>>,
    ended: Arc<Notify>,
}

impl Pulls {
    /// `Ok` when `image` is present. Otherwise starts pulling it in the background (once) and
    /// answers an error for which [`is_pulling`] holds; a failed pull's error is answered once.
    pub async fn ensure(
        &self,
        docker: &Docker,
        image: &str,
        auth: Option<Value>,
        what: &'static str,
    ) -> Result<(), String> {
        if docker.has_image(image).await? {
            self.lock().remove(image);
            return Ok(());
        }
        {
            let mut pulls = self.lock();
            match pulls.get(image) {
                Some(None) => return Err(format!("{PULLING} {image}")),
                Some(Some(_)) => {
                    let error = pulls.remove(image).flatten().unwrap_or_default();
                    return Err(error);
                }
                None => {
                    pulls.insert(image.to_owned(), None);
                }
            }
        }
        tracing::info!(image, what, "pulling");
        let (pulls, docker, image_owned) = (self.clone(), docker.clone(), image.to_owned());
        tokio::spawn(async move {
            let result = docker.pull(&image_owned, auth.as_ref()).await;
            {
                let mut map = pulls.lock();
                match result {
                    Ok(()) => {
                        map.remove(&image_owned);
                    }
                    Err(error) => {
                        tracing::warn!(image = image_owned, error, "pull failed");
                        map.insert(image_owned, Some(error));
                    }
                }
            }
            // The waiting workload is created (or its failure reported) without waiting a tick.
            pulls.ended.notify_one();
        });
        Err(format!("{PULLING} {image}"))
    }

    /// Completes when a pull has ended (at once if one ended since the last wait).
    pub async fn ended(&self) {
        self.ended.notified().await;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Option<String>>> {
        self.images
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pulling_is_not_a_failure() {
        assert!(is_pulling(&format!("{PULLING} registry/app@sha256:00")));
        assert!(!is_pulling("pull registry/app: manifest unknown"));
    }

    #[tokio::test]
    async fn an_ended_pull_wakes_the_next_wait() {
        let pulls = Pulls::default();
        pulls.ended.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), pulls.ended())
            .await
            .expect("woken");
    }
}
