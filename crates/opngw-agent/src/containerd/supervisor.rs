//! Restart policies under containerd. containerd restarts nothing, so the agent does what the
//! Docker Engine's restart manager does: a task per started container waits for its process to
//! exit and starts it again by its policy, with Docker's back-off (100 ms, doubled up to one
//! minute, back to 100 ms after a run of ten seconds). The policy and the restart count live in
//! a record below the engine's root; removing the container removes the record first, so a
//! removed container is never started again. When the agent starts, [`Containerd::recover`]
//! takes over every started container (and starts those that stopped while it was away).
//!
//! The runner removes containers rather than stopping them, so `always` and `unless-stopped`
//! behave alike: a signal that ends the process is no manual stop.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::{Containerd, lifecycle};
use crate::engine::ContainerSpec;

/// Docker's first restart delay.
const FIRST_DELAY: Duration = Duration::from_millis(100);
/// Docker's longest restart delay.
const MAX_DELAY: Duration = Duration::from_secs(60);
/// A run at least this long resets the delay (Docker's rule).
const RESET_AFTER: Duration = Duration::from_secs(10);
/// How long a supervisor waits before it asks containerd again after an error.
const RETRY: Duration = Duration::from_secs(1);

/// A container's restart policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Policy {
    Always,
    UnlessStopped,
    OnFailure,
}

/// The restart record of a container with a policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub policy: Policy,
    /// `on-failure`'s most restarts; 0: no limit.
    #[serde(default)]
    pub max: u32,
    /// Restarts since the container was last started by the runner (Docker's `RestartCount`).
    #[serde(default)]
    pub count: u32,
    /// Started by the runner: only started containers are supervised.
    #[serde(default)]
    pub started: bool,
    /// Why the last restart was needed: `memory`, `pids_limit` or `exited`
    /// ([`lifecycle::Exit::reason`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl Record {
    /// The record for the create body's restart policy; `None` for `no`. Docker's create
    /// errors for what it rejects.
    ///
    /// # Errors
    ///
    /// An unknown policy, or a retry count with a policy other than `on-failure`.
    pub fn of(spec: &ContainerSpec) -> Result<Option<Self>, String> {
        let Some(restart) = spec
            .host_config
            .as_ref()
            .and_then(|h| h.restart_policy.as_ref())
        else {
            return Ok(None);
        };
        let policy = match restart.name.as_str() {
            "" | "no" => None,
            "always" => Some(Policy::Always),
            "unless-stopped" => Some(Policy::UnlessStopped),
            "on-failure" => Some(Policy::OnFailure),
            other => return Err(format!("invalid restart policy {other:?}")),
        };
        let max = restart.maximum_retry_count.unwrap_or(0);
        if max < 0 {
            return Err("the maximum restart count cannot be negative".into());
        }
        if max > 0 && policy != Some(Policy::OnFailure) {
            return Err(format!(
                "a maximum restart count cannot be used with restart policy {:?}",
                restart.name
            ));
        }
        Ok(policy.map(|policy| Self {
            policy,
            max: u32::try_from(max).unwrap_or(u32::MAX),
            count: 0,
            started: false,
            reason: None,
        }))
    }

    /// Whether a process that exited with `exit_code` (`None`: unknown, its task is gone) is
    /// started again.
    #[must_use]
    pub fn restarts(&self, exit_code: Option<i64>) -> bool {
        match self.policy {
            Policy::Always | Policy::UnlessStopped => true,
            Policy::OnFailure => exit_code != Some(0) && (self.max == 0 || self.count < self.max),
        }
    }
}

/// The delay before the next restart: Docker's back-off after a run of `ran`.
#[must_use]
pub fn next_delay(previous: Option<Duration>, ran: Duration) -> Duration {
    match previous {
        Some(previous) if ran < RESET_AFTER => (previous * 2).min(MAX_DELAY),
        _ => FIRST_DELAY,
    }
}

fn path(containerd: &Containerd, id: &str) -> PathBuf {
    containerd
        .layout
        .root
        .join("restart")
        .join(format!("{id}.json"))
}

/// The container's restart record; `None` without a policy, or once it was removed.
pub fn read(containerd: &Containerd, id: &str) -> Option<Record> {
    let bytes = std::fs::read(path(containerd, id)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Stores the container's restart record.
///
/// # Errors
///
/// The record cannot be written.
pub fn write(containerd: &Containerd, id: &str, record: &Record) -> Result<(), String> {
    let path = path(containerd, id);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let bytes = serde_json::to_vec(record).map_err(|e| e.to_string())?;
    let partial = path.with_extension("json.partial");
    std::fs::write(&partial, bytes).map_err(|e| format!("{}: {e}", partial.display()))?;
    std::fs::rename(&partial, &path).map_err(|e| format!("{}: {e}", path.display()))
}

/// Forgets the container's policy: no supervisor starts it again.
pub fn forget(containerd: &Containerd, id: &str) {
    let _ = std::fs::remove_file(path(containerd, id));
}

/// The ids of the containers with a restart record.
pub fn recorded(containerd: &Containerd) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(containerd.layout.root.join("restart")) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| {
            e.file_name()
                .to_str()
                .and_then(|n| n.strip_suffix(".json"))
                .map(str::to_owned)
        })
        .collect()
}

/// Starts the container's supervisor unless one runs.
pub fn spawn(containerd: &Containerd, id: &str) {
    {
        let mut supervised = containerd
            .supervised
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !supervised.insert(id.to_owned()) {
            return;
        }
    }
    let containerd = containerd.clone();
    let id = id.to_owned();
    tokio::spawn(async move {
        supervise(&containerd, &id).await;
        containerd
            .supervised
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&id);
    });
}

/// Waits for the process to exit and starts it again by the policy, until the policy says no
/// or the container is removed.
async fn supervise(containerd: &Containerd, id: &str) {
    let mut delay = None;
    let mut since = Instant::now();
    loop {
        let exit_code = match containerd.client().await {
            Ok(client) => lifecycle::exited(&client, &containerd.layout, id).await,
            Err(error) => Err(error),
        };
        let exit_code = match exit_code {
            Ok(exit_code) => exit_code,
            Err(error) => {
                tracing::warn!(container = id, %error, "container not watched; trying again");
                tokio::time::sleep(RETRY).await;
                continue;
            }
        };
        match read(containerd, id) {
            Some(record) if record.restarts(exit_code) => {}
            _ => return,
        }
        let wait = next_delay(delay, since.elapsed());
        delay = Some(wait);
        tokio::time::sleep(wait).await;
        let lock = containerd.lock(id);
        let _guard = lock.lock().await;
        // Removed, or started by the runner in the meantime.
        let Some(mut record) = read(containerd, id) else {
            return;
        };
        let Ok(client) = containerd.client().await else {
            continue;
        };
        match lifecycle::container_exists(&client, id).await {
            Ok(true) => {}
            Ok(false) => {
                // Removed outside the engine.
                forget(containerd, id);
                return;
            }
            Err(_) => continue,
        }
        if matches!(
            lifecycle::status(&client, &containerd.layout, id).await,
            Ok((true, _))
        ) {
            continue;
        }
        record.count = record.count.saturating_add(1);
        // What ended it (recorded from its cgroup as the task is reaped), read before the start
        // forgets it.
        let _ = lifecycle::reap(&client, &containerd.layout, id).await;
        let reason =
            lifecycle::recorded_exit(&containerd.layout, id).map_or("exited", |e| e.reason());
        record.reason = Some(reason.to_owned());
        if let Err(error) = write(containerd, id, &record) {
            tracing::warn!(container = id, %error, "restart count not stored");
        }
        since = Instant::now();
        match lifecycle::start(&client, &containerd.layout, id).await {
            Ok(()) => tracing::info!(
                container = id,
                exit_code,
                reason,
                restarts = record.count,
                "container started again by its restart policy"
            ),
            Err(error) => tracing::warn!(container = id, %error, "container not started again"),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn record(name: &str, max: Option<i64>) -> Result<Option<Record>, String> {
        let mut policy = json!({ "Name": name });
        if let Some(max) = max {
            policy["MaximumRetryCount"] = json!(max);
        }
        Record::of(
            &ContainerSpec::from_docker(&json!({
                "Image": "busybox",
                "HostConfig": { "RestartPolicy": policy },
            }))
            .unwrap(),
        )
    }

    #[test]
    fn reads_the_policies_docker_accepts() {
        assert_eq!(record("no", None).unwrap(), None);
        assert_eq!(record("", None).unwrap(), None);
        assert_eq!(
            record("unless-stopped", None).unwrap().unwrap().policy,
            Policy::UnlessStopped
        );
        assert_eq!(
            record("always", None).unwrap().unwrap().policy,
            Policy::Always
        );
        let failure = record("on-failure", Some(3)).unwrap().unwrap();
        assert_eq!((failure.policy, failure.max), (Policy::OnFailure, 3));
        assert!(record("sometimes", None).is_err());
        assert!(record("always", Some(2)).is_err());
        assert!(record("on-failure", Some(-1)).is_err());
        let none = ContainerSpec::from_docker(&json!({ "Image": "busybox" })).unwrap();
        assert_eq!(Record::of(&none).unwrap(), None);
    }

    #[test]
    fn restarts_by_the_policy_and_the_count() {
        let always = record("unless-stopped", None).unwrap().unwrap();
        assert!(always.restarts(Some(0)) && always.restarts(Some(1)) && always.restarts(None));
        let mut failure = record("on-failure", Some(2)).unwrap().unwrap();
        assert!(!failure.restarts(Some(0)));
        assert!(failure.restarts(Some(1)) && failure.restarts(None));
        failure.count = 2;
        assert!(!failure.restarts(Some(1)));
        let unlimited = record("on-failure", None).unwrap().unwrap();
        assert!(
            Record {
                count: 1000,
                ..unlimited
            }
            .restarts(Some(137))
        );
    }

    #[test]
    fn backs_off_like_docker() {
        let short = Duration::from_secs(1);
        assert_eq!(next_delay(None, short), FIRST_DELAY);
        assert_eq!(
            next_delay(Some(FIRST_DELAY), short),
            Duration::from_millis(200)
        );
        assert_eq!(next_delay(Some(Duration::from_secs(40)), short), MAX_DELAY);
        assert_eq!(next_delay(Some(MAX_DELAY), short), MAX_DELAY);
        assert_eq!(
            next_delay(Some(MAX_DELAY), Duration::from_secs(10)),
            FIRST_DELAY
        );
    }
}
