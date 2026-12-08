//! A container in the Docker Engine's inspect form (`GET /containers/{id}/json`), with the
//! fields the runner reads: its image, labels, state (running, exit code, killed for its memory,
//! restarts), memory limit and addresses.

use containerd_client::Client;
use containerd_client::types::v1::Status;
use serde_json::{Value, json};

use super::{Containerd, lifecycle, supervisor};

/// Whether the kernel killed a process of the container's cgroup for its memory limit
/// (`memory.events`, kept until the task is deleted).
pub(super) fn oom_killed(id: &str) -> bool {
    std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/memory.events"))
        .is_ok_and(|events| oom_kills(&events) > 0)
}

/// Whether the container's cgroup refused a process for its `pids.max` (`pids.events`, kept
/// until the task is deleted).
pub(super) fn pids_limited(id: &str) -> bool {
    std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/pids.events"))
        .is_ok_and(|events| refused_forks(&events) > 0)
}

/// The `max` count of a cgroup's `pids.events`.
#[must_use]
pub fn refused_forks(events: &str) -> u64 {
    events
        .lines()
        .find_map(|l| l.strip_prefix("max "))
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0)
}

/// The `oom_kill` count of a cgroup's `memory.events`.
#[must_use]
pub fn oom_kills(events: &str) -> u64 {
    events
        .lines()
        .find_map(|l| l.strip_prefix("oom_kill "))
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0)
}

/// The container `id` as Docker's inspect describes it.
pub async fn inspect(containerd: &Containerd, client: &Client, id: &str) -> Result<Value, String> {
    let container = lifecycle::container(client, id).await?;
    let spec: Value = container
        .spec
        .as_ref()
        .and_then(|s| serde_json::from_slice(&s.value).ok())
        .unwrap_or_default();
    let process = lifecycle::task(client, id).await?;
    let (status, running, exit_code, pid) = match &process {
        Some(p) if p.status == Status::Running as i32 => ("running", true, 0, p.pid),
        Some(p) if p.status == Status::Paused as i32 || p.status == Status::Pausing as i32 => {
            ("paused", true, 0, p.pid)
        }
        Some(p) if p.status == Status::Stopped as i32 => {
            ("exited", false, i64::from(p.exit_status), 0)
        }
        Some(_) => ("created", false, 0, 0),
        None => match lifecycle::recorded_exit(&containerd.layout, id) {
            Some(exit) => ("exited", false, exit.code, 0),
            None => ("created", false, 0, 0),
        },
    };
    let (oom_killed, pids_limited) = match &process {
        Some(_) => (oom_killed(id), pids_limited(id)),
        None => lifecycle::recorded_exit(&containerd.layout, id)
            .map_or((false, false), |e| (e.oom_killed, e.pids_limited)),
    };
    let restarts = supervisor::read(containerd, id).map_or(0, |r| r.count);
    // Docker's name of the OCI runtime: gVisor's runsc runs behind runc's shim, with options.
    let runtime = match &container.runtime {
        Some(r) if r.options.is_some() => "runsc",
        Some(r) if r.name.contains("wasmtime") => "wasmtime",
        _ => "runc",
    };
    let mut networks = serde_json::Map::new();
    if let Some(attachment) = containerd.layout.networks.attachment(id)? {
        for (name, endpoint) in attachment.endpoints {
            let (address, prefix) = endpoint
                .address
                .split_once('/')
                .unwrap_or((endpoint.address.as_str(), ""));
            networks.insert(
                name,
                json!({
                    "IPAddress": address,
                    "IPPrefixLen": prefix.parse::<u8>().unwrap_or_default(),
                    "Aliases": endpoint.aliases,
                }),
            );
        }
    }
    Ok(json!({
        "Id": id,
        "Name": format!("/{id}"),
        "Image": container.image,
        "RestartCount": restarts,
        "Config": {
            "Image": container.image,
            "Labels": container.labels.into_iter().collect::<std::collections::BTreeMap<_, _>>(),
            "Hostname": spec["hostname"],
        },
        "State": {
            "Status": status,
            "Running": running,
            "Paused": status == "paused",
            "ExitCode": exit_code,
            "OOMKilled": oom_killed,
            // Not Docker's: the cgroup refused a process for its limit (opngw ADR-0169 B2b).
            "PidsLimited": pids_limited,
            "Pid": pid,
        },
        "HostConfig": {
            "Memory": spec["linux"]["resources"]["memory"]["limit"].as_i64().unwrap_or(0),
            "Runtime": runtime,
        },
        "NetworkSettings": { "Networks": networks },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_the_kernels_oom_kills() {
        assert_eq!(
            oom_kills("low 0\nhigh 0\nmax 3\noom 1\noom_kill 1\noom_group_kill 0\n"),
            1
        );
        assert_eq!(oom_kills("low 0\noom 0\noom_kill 0\n"), 0);
        assert_eq!(oom_kills(""), 0);
        assert_eq!(refused_forks("max 3\n"), 3);
        assert_eq!(refused_forks("max 0\n"), 0);
        assert_eq!(refused_forks(""), 0);
    }
}
