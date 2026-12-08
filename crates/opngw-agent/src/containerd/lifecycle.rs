//! Containers and their tasks in containerd: a container is the record (image, OCI spec, runtime,
//! snapshot), its task the running process. Output goes to files below the engine's root.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use containerd_client::services::v1::snapshots::{
    MountsRequest, PrepareSnapshotRequest, RemoveSnapshotRequest,
};
use containerd_client::services::v1::{
    Container, CreateContainerRequest, CreateTaskRequest, DeleteContainerRequest,
    DeleteTaskRequest, GetContainerRequest, GetRequest, KillRequest, ListContainersRequest,
    StartRequest, WaitRequest,
};
use containerd_client::types::v1::Status;
use containerd_client::{Client, with_namespace};
use prost_types::Any;
use tonic::{Code, Request};

use super::{ContainerSpec, NAMESPACE, Prepared, images, oci_spec};
use crate::docker::{Listed, LogEntry};

/// The type of an OCI runtime spec in a container record.
pub(super) const SPEC_TYPE: &str = "types.containerd.io/opencontainers/runtime-spec/1/Spec";

/// How long a stopped container's process gets after SIGTERM (Docker's default).
const STOP_GRACE: Duration = Duration::from_secs(10);

/// The engine's own files: volumes, logs and the host's init.
#[derive(Debug, Clone)]
pub struct Layout {
    pub root: PathBuf,
    pub init: PathBuf,
    /// The agent binary, which containerd's shim starts as the log driver of each task.
    pub logger: PathBuf,
    /// The `runsc` binary runc's shim runs for gVisor's workloads.
    pub runsc: PathBuf,
    pub networks: super::network::Networks,
}

impl Layout {
    pub fn volumes(&self) -> PathBuf {
        self.root.join("volumes")
    }
    fn logs(&self, id: &str) -> PathBuf {
        self.root.join("logs").join(id)
    }
    /// The container's `resolv.conf` and `hosts`.
    fn etc(&self, id: &str) -> PathBuf {
        self.root.join("etc").join(id)
    }
}

/// The host's name servers for containers without their own, as Docker takes them: the host's
/// `resolv.conf` (systemd-resolved's upstream file instead of its stub) without loopback
/// addresses, Google's public servers when none is left.
fn host_name_servers() -> Vec<String> {
    let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
    let mut text = read("/etc/resolv.conf");
    if text.contains("127.0.0.53") {
        let upstream = read("/run/systemd/resolve/resolv.conf");
        if !upstream.is_empty() {
            text = upstream;
        }
    }
    let servers: Vec<String> = text
        .lines()
        .filter_map(|line| line.trim().strip_prefix("nameserver"))
        .map(str::trim)
        .filter(|s| !s.starts_with("127.") && *s != "::1" && !s.is_empty())
        .map(str::to_owned)
        .collect();
    if servers.is_empty() {
        vec!["8.8.8.8".into(), "8.8.4.4".into()]
    } else {
        servers
    }
}

/// Writes the container's `resolv.conf` (its DNS servers, else the host's) and `hosts`.
fn write_etc(
    dir: &std::path::Path,
    dns: Option<&[String]>,
    hostname: &str,
    address: &str,
) -> Result<(PathBuf, PathBuf), String> {
    use std::fmt::Write as _;
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let servers = match dns {
        Some(servers) if !servers.is_empty() => servers.to_vec(),
        _ => host_name_servers(),
    };
    let mut resolv = String::new();
    for server in &servers {
        let _ = writeln!(resolv, "nameserver {server}");
    }
    resolv.push_str("options ndots:0\n");
    let mut hosts =
        String::from("127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n");
    if !address.is_empty() {
        let _ = writeln!(hosts, "{address}\t{hostname}");
    }
    let (resolv_path, hosts_path) = (dir.join("resolv.conf"), dir.join("hosts"));
    std::fs::write(&resolv_path, resolv).map_err(|e| format!("{}: {e}", resolv_path.display()))?;
    std::fs::write(&hosts_path, hosts).map_err(|e| format!("{}: {e}", hosts_path.display()))?;
    Ok((resolv_path, hosts_path))
}

/// Settings of a create body this step of the engine does not run yet; an error, never dropped.
fn unsupported_settings(spec: &ContainerSpec) -> Result<(), String> {
    let host = spec.host_config.clone().unwrap_or_default();
    for endpoint in spec
        .networking_config
        .iter()
        .flat_map(|n| n.endpoints_config.values())
    {
        if endpoint.ipam_config.is_some() {
            return Err("the containerd engine cannot give containers fixed addresses yet".into());
        }
    }
    if host.auto_remove == Some(true) {
        return Err("the containerd engine cannot remove containers on exit yet".into());
    }
    if let Some(log) = &host.log_config
        && log.kind != "json-file"
    {
        return Err(format!("log driver {:?}", log.kind));
    }
    Ok(())
}

fn status_error(what: &str, id: &str, status: &tonic::Status) -> String {
    format!("{what} {id}: {}", status.message())
}

/// Creates the container `id` from a pulled image.
#[allow(clippy::too_many_lines)]
pub async fn create(
    client: &Client,
    layout: &Layout,
    id: &str,
    spec: &ContainerSpec,
) -> Result<String, String> {
    unsupported_settings(spec)?;
    forget_exit(layout, id);
    let (image, chain) = images::resolve(client, &spec.image).await?;
    let host = spec.host_config.clone().unwrap_or_default();
    let isolated =
        host.network_mode.as_deref() == Some("none") || spec.network_disabled == Some(true);
    let ports = super::network::published(&host.port_bindings.clone().unwrap_or_default())?;
    let netns = if isolated {
        if !ports.is_empty() {
            return Err("a container without network publishes no ports".into());
        }
        None
    } else {
        let network = host
            .network_mode
            .clone()
            .filter(|m| !matches!(m.as_str(), "" | "default" | "bridge" | "host"))
            .ok_or("the containerd engine runs containers in application networks only")?;
        let mut aliases = Vec::new();
        for (name, endpoint) in spec
            .networking_config
            .iter()
            .flat_map(|n| &n.endpoints_config)
        {
            if *name != network {
                return Err(format!(
                    "network {name}: a container joins one network at creation"
                ));
            }
            aliases.extend(endpoint.aliases.iter().flatten().cloned());
        }
        let attachment = layout
            .networks
            .attach(id, &network, &aliases, &ports)
            .await?;
        Some(attachment)
    };
    let hostname: String = id.chars().take(63).collect();
    let files = match &netns {
        Some(attachment) => {
            let address = attachment
                .endpoints
                .values()
                .next()
                .map_or_default(|e| e.address.split('/').next().unwrap_or_default().to_owned());
            match write_etc(&layout.etc(id), host.dns.as_deref(), &hostname, &address) {
                Ok(files) => Some(files),
                Err(error) => {
                    let _ = layout.networks.detach(id).await;
                    return Err(error);
                }
            }
        }
        None => None,
    };
    let prepared = Prepared {
        id: id.to_owned(),
        hostname,
        netns: netns.map(|a| PathBuf::from(a.netns)),
        resolv_conf: files.as_ref().map(|f| f.0.clone()),
        hosts: files.map(|f| f.1),
        init: layout.init.is_file().then(|| layout.init.clone()),
        volumes: layout.volumes(),
        user: None,
    };
    // A user by name (or a uid with its group) as the image's /etc/passwd and /etc/group give it,
    // as Docker resolves it.
    let user = spec
        .user
        .clone()
        .filter(|u| !u.is_empty())
        .or_else(|| image.user.clone().filter(|u| !u.is_empty()));
    let resolved = match user {
        Some(user) => super::files::image_user(client, id, &chain, &layout.root.join("tmp"), &user)
            .await
            .map(Some),
        None => Ok(None),
    };
    let prepared = match resolved {
        Ok(user) => Prepared { user, ..prepared },
        Err(error) => {
            let _ = layout.networks.detach(id).await;
            let _ = std::fs::remove_dir_all(layout.etc(id));
            return Err(error);
        }
    };
    // Named volumes exist (created as Docker does at create), the empty ones filled from the
    // image.
    let filled = match super::volumes::mounted(&layout.volumes(), spec) {
        Ok(mounted) => {
            super::volumes::copy_up(client, id, &chain, &mounted, &layout.root.join("tmp")).await
        }
        Err(error) => Err(error),
    };
    let created = match filled {
        Ok(()) => match super::runtime(host.runtime.as_deref(), &layout.runsc) {
            Ok(runtime) => {
                create_record(client, id, spec, runtime, &image, &chain, &prepared).await
            }
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    };
    if created.is_err() {
        let _ = layout.networks.detach(id).await;
        let _ = std::fs::remove_dir_all(layout.etc(id));
    }
    created
}

/// The container record and its root filesystem.
async fn create_record(
    client: &Client,
    id: &str,
    spec: &ContainerSpec,
    runtime: containerd_client::services::v1::container::Runtime,
    image: &super::ImageConfig,
    chain: &str,
    prepared: &Prepared,
) -> Result<String, String> {
    let oci = oci_spec(spec, image, prepared)?;
    let container = Container {
        id: id.to_owned(),
        labels: spec
            .labels
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect(),
        image: spec.image.clone(),
        runtime: Some(runtime),
        spec: Some(Any {
            type_url: SPEC_TYPE.into(),
            value: serde_json::to_vec(&oci).map_err(|e| e.to_string())?,
        }),
        snapshotter: images::SNAPSHOTTER.into(),
        snapshot_key: id.to_owned(),
        ..Container::default()
    };
    client
        .containers()
        .create(with_namespace!(
            CreateContainerRequest {
                container: Some(container)
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| status_error("create", id, &s))?;
    // The record references the snapshot key, so containerd keeps the snapshot from now on.
    let prepared = client
        .snapshots()
        .prepare(with_namespace!(
            PrepareSnapshotRequest {
                snapshotter: images::SNAPSHOTTER.into(),
                key: id.to_owned(),
                parent: chain.to_owned(),
                labels: std::collections::HashMap::new(),
            },
            NAMESPACE
        ))
        .await;
    if let Err(status) = prepared {
        let _ = delete_container(client, id).await;
        return Err(status_error("root filesystem of", id, &status));
    }
    Ok(id.to_owned())
}

/// The mounts of the container's root filesystem (its snapshot).
async fn snapshot_mounts(
    client: &Client,
    id: &str,
) -> Result<Vec<containerd_client::types::Mount>, String> {
    Ok(client
        .snapshots()
        .mounts(with_namespace!(
            MountsRequest {
                snapshotter: images::SNAPSHOTTER.into(),
                key: id.to_owned(),
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| status_error("root filesystem of", id, &s))?
        .into_inner()
        .mounts)
}

/// Starts the container's process (a new task) with its output in the engine's log files.
pub async fn start(client: &Client, layout: &Layout, id: &str) -> Result<(), String> {
    // A container without a snapshot (the gVisor probe) has its root in its spec.
    let rootfs = if exists(client, id).await?.snapshot_key.is_empty() {
        Vec::new()
    } else {
        snapshot_mounts(client, id).await?
    };
    // A task left by an earlier run of the container, and what its end left.
    delete_task(client, id).await?;
    forget_exit(layout, id);
    let logs = layout.logs(id);
    std::fs::create_dir_all(&logs).map_err(|e| format!("{}: {e}", logs.display()))?;
    // One driver per task gets both streams (`binary://`: the query becomes its arguments).
    let driver = format!(
        "binary://{}?log-driver={}",
        layout.logger.display(),
        logs.display()
    );
    client
        .tasks()
        .create(with_namespace!(
            CreateTaskRequest {
                container_id: id.to_owned(),
                rootfs,
                stdout: driver.clone(),
                stderr: driver,
                ..CreateTaskRequest::default()
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| status_error("start", id, &s))?;
    if let Err(status) = client
        .tasks()
        .start(with_namespace!(
            StartRequest {
                container_id: id.to_owned(),
                exec_id: String::new(),
            },
            NAMESPACE
        ))
        .await
    {
        // No task left that never runs (its supervisor would wait on it forever).
        let _ = delete_task(client, id).await;
        return Err(status_error("start", id, &status));
    }
    Ok(())
}

/// Waits for the task's process to exit: its exit code, `None` when the container has no task
/// (never started, removed, or lost with the host).
pub async fn exited(client: &Client, layout: &Layout, id: &str) -> Result<Option<i64>, String> {
    let request = with_namespace!(
        WaitRequest {
            container_id: id.to_owned(),
            exec_id: String::new(),
        },
        NAMESPACE
    );
    match client.tasks().wait(request).await {
        Ok(response) => Ok(Some(i64::from(response.into_inner().exit_status))),
        // Reaped already: its end is recorded.
        Err(status) if status.code() == Code::NotFound => {
            Ok(recorded_exit(layout, id).map(|e| e.code))
        }
        Err(status) => Err(status_error("wait for", id, &status)),
    }
}

/// Whether the container record exists.
pub async fn container_exists(client: &Client, id: &str) -> Result<bool, String> {
    match client
        .containers()
        .get(with_namespace!(
            GetContainerRequest { id: id.to_owned() },
            NAMESPACE
        ))
        .await
    {
        Ok(_) => Ok(true),
        Err(status) if status.code() == Code::NotFound => Ok(false),
        Err(status) => Err(status_error("container", id, &status)),
    }
}

/// The task's process: `None` when the container has no task (never started, or removed).
pub(super) async fn task(
    client: &Client,
    id: &str,
) -> Result<Option<containerd_client::types::v1::Process>, String> {
    process(client, id).await
}

async fn process(
    client: &Client,
    id: &str,
) -> Result<Option<containerd_client::types::v1::Process>, String> {
    match client
        .tasks()
        .get(with_namespace!(
            GetRequest {
                container_id: id.to_owned(),
                exec_id: String::new(),
            },
            NAMESPACE
        ))
        .await
    {
        Ok(response) => Ok(response.into_inner().process),
        Err(status) if status.code() == Code::NotFound => Ok(None),
        Err(status) => Err(status_error("status of", id, &status)),
    }
}

/// Whether the container runs, and its exit code once it stopped (as the Docker engine reports).
pub async fn status(
    client: &Client,
    layout: &Layout,
    id: &str,
) -> Result<(bool, Option<i64>), String> {
    exists(client, id).await?;
    Ok(match process(client, id).await? {
        Some(p) if p.status == Status::Running as i32 || p.status == Status::Pausing as i32 => {
            (true, None)
        }
        Some(p) if p.status == Status::Stopped as i32 => (false, Some(i64::from(p.exit_status))),
        Some(_) => (false, None),
        None => (false, recorded_exit(layout, id).map(|e| e.code)),
    })
}

/// How a container's last task ended, kept after the task is deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Exit {
    pub code: i64,
    /// The kernel killed a process of it for its memory limit.
    pub oom_killed: bool,
    /// Its cgroup refused a process for its limit (`pids.events`): under gVisor that ends the
    /// whole sandbox (opngw ADR-0169 B2b).
    #[serde(default)]
    pub pids_limited: bool,
}

impl Exit {
    /// Why it ended, as the runner reports a restart: `memory`, `pids_limit` or `exited`.
    #[must_use]
    pub fn reason(&self) -> &'static str {
        if self.oom_killed {
            "memory"
        } else if self.pids_limited {
            "pids_limit"
        } else {
            "exited"
        }
    }
}

fn exit_path(layout: &Layout, id: &str) -> PathBuf {
    layout.root.join("exits").join(format!("{id}.json"))
}

/// How the container's last task ended, once it was reaped.
pub fn recorded_exit(layout: &Layout, id: &str) -> Option<Exit> {
    let text = std::fs::read(exit_path(layout, id)).ok()?;
    serde_json::from_slice(&text).ok()
}

fn forget_exit(layout: &Layout, id: &str) {
    let _ = std::fs::remove_file(exit_path(layout, id));
}

/// Reaps the container's ended task, as Docker does when a container exits: records how it
/// ended, deletes the task (the shim then closes the output streams, and the log driver writes
/// what is left, a last line without a newline included), and waits for the log driver. A
/// container whose task runs, or that has none, is left alone.
pub async fn reap(client: &Client, layout: &Layout, id: &str) -> Result<(), String> {
    let Some(p) = process(client, id).await? else {
        return Ok(());
    };
    if p.status != Status::Stopped as i32 {
        return Ok(());
    }
    let exit = Exit {
        code: i64::from(p.exit_status),
        // The cgroup goes with the task.
        oom_killed: super::inspect::oom_killed(id),
        pids_limited: super::inspect::pids_limited(id),
    };
    let path = exit_path(layout, id);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let json = serde_json::to_vec(&exit).map_err(|e| e.to_string())?;
    std::fs::write(&path, json).map_err(|e| format!("{}: {e}", path.display()))?;
    delete_task(client, id).await?;
    drained(layout, id).await;
    Ok(())
}

/// The container's record.
pub(super) async fn container(client: &Client, id: &str) -> Result<Container, String> {
    exists(client, id).await
}

async fn exists(client: &Client, id: &str) -> Result<Container, String> {
    client
        .containers()
        .get(with_namespace!(
            GetContainerRequest { id: id.to_owned() },
            NAMESPACE
        ))
        .await
        .map_err(|s| status_error("container", id, &s))?
        .into_inner()
        .container
        .ok_or_else(|| format!("container {id}: no record"))
}

/// Sends a signal to the container's process.
pub async fn signal(client: &Client, id: &str, signal: u8) -> Result<(), String> {
    client
        .tasks()
        .kill(with_namespace!(
            KillRequest {
                container_id: id.to_owned(),
                exec_id: String::new(),
                signal: u32::from(signal),
                all: false,
            },
            NAMESPACE
        ))
        .await
        .map(|_| ())
        .map_err(|s| status_error("signal", id, &s))
}

/// Waits up to `limit` for the process to exit.
async fn wait(client: &Client, id: &str, limit: Duration) -> bool {
    let request = with_namespace!(
        WaitRequest {
            container_id: id.to_owned(),
            exec_id: String::new(),
        },
        NAMESPACE
    );
    matches!(
        tokio::time::timeout(limit, client.tasks().wait(request)).await,
        Ok(Ok(_))
    )
}

/// Ends the task: SIGTERM with `grace` (none: SIGKILL at once), then deletes it.
async fn stop(client: &Client, id: &str, grace: Option<Duration>) -> Result<(), String> {
    let Some(process) = process(client, id).await? else {
        return Ok(());
    };
    if process.status != Status::Stopped as i32 {
        let stopped = match grace {
            Some(grace) => {
                let sent = client
                    .tasks()
                    .kill(with_namespace!(
                        KillRequest {
                            container_id: id.to_owned(),
                            exec_id: String::new(),
                            signal: 15,
                            all: false,
                        },
                        NAMESPACE
                    ))
                    .await;
                match sent {
                    Ok(_) => wait(client, id, grace).await,
                    // Ended between the look and the signal.
                    Err(status) if status.code() == Code::NotFound => true,
                    Err(status) => return Err(status_error("signal", id, &status)),
                }
            }
            None => false,
        };
        if !stopped {
            let _ = client
                .tasks()
                .kill(with_namespace!(
                    KillRequest {
                        container_id: id.to_owned(),
                        exec_id: String::new(),
                        signal: 9,
                        all: true,
                    },
                    NAMESPACE
                ))
                .await;
            wait(client, id, Duration::from_secs(10)).await;
        }
    }
    delete_task(client, id).await
}

async fn delete_task(client: &Client, id: &str) -> Result<(), String> {
    match client
        .tasks()
        .delete(with_namespace!(
            DeleteTaskRequest {
                container_id: id.to_owned(),
            },
            NAMESPACE
        ))
        .await
    {
        Ok(_) => Ok(()),
        Err(status) if status.code() == Code::NotFound => Ok(()),
        Err(status) => Err(status_error("delete the task of", id, &status)),
    }
}

async fn delete_container(client: &Client, id: &str) -> Result<(), String> {
    match client
        .containers()
        .delete(with_namespace!(
            DeleteContainerRequest { id: id.to_owned() },
            NAMESPACE
        ))
        .await
    {
        Ok(_) => {}
        Err(status) if status.code() == Code::NotFound => {}
        Err(status) => return Err(status_error("remove", id, &status)),
    }
    match client
        .snapshots()
        .remove(with_namespace!(
            RemoveSnapshotRequest {
                snapshotter: images::SNAPSHOTTER.into(),
                key: id.to_owned(),
            },
            NAMESPACE
        ))
        .await
    {
        Ok(_) => Ok(()),
        Err(status) if status.code() == Code::NotFound => Ok(()),
        Err(status) => Err(status_error("remove the root filesystem of", id, &status)),
    }
}

/// Stops (with Docker's grace period, or at once) and removes a container, its root filesystem
/// and its logs; a missing container is no error.
pub async fn remove(client: &Client, layout: &Layout, id: &str, kill: bool) -> Result<(), String> {
    stop(client, id, (!kill).then_some(STOP_GRACE)).await?;
    delete_container(client, id).await?;
    forget_exit(layout, id);
    layout.networks.detach(id).await?;
    let _ = std::fs::remove_dir_all(layout.etc(id));
    let logs = layout.logs(id);
    if logs.starts_with(&layout.root) {
        let _ = std::fs::remove_dir_all(logs);
    }
    Ok(())
}

/// The runner's containers (every container in the namespace).
pub async fn list(client: &Client, layout: &Layout) -> Result<Vec<Listed>, String> {
    let containers = client
        .containers()
        .list(with_namespace!(
            ListContainersRequest {
                filters: Vec::new()
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| format!("list containers: {}", s.message()))?
        .into_inner()
        .containers;
    let mut listed = Vec::new();
    for container in containers {
        let state = match process(client, &container.id).await? {
            None if recorded_exit(layout, &container.id).is_some() => "exited",
            None => "created",
            Some(p) if p.status == Status::Running as i32 => "running",
            Some(p) if p.status == Status::Stopped as i32 => "exited",
            Some(p) if p.status == Status::Created as i32 => "created",
            Some(_) => "paused",
        };
        let published = layout
            .networks
            .attachment(&container.id)?
            .and_then(|a| a.ports.values().next().copied());
        listed.push(Listed {
            id: container.id,
            labels: container.labels.into_iter().collect::<BTreeMap<_, _>>(),
            state: state.into(),
            published,
        });
    }
    Ok(listed)
}

/// Waits until the log driver of the container's ended task has written its output, at most
/// [`DRAIN`] (Docker waits for its log copiers before it reports an exit).
async fn drained(layout: &Layout, id: &str) {
    if !crate::log_driver::drained(&layout.logs(id), DRAIN).await {
        tracing::warn!(container = id, "the log driver did not finish in time");
    }
}

/// How long an exit waits for the container's output.
const DRAIN: Duration = Duration::from_secs(2);

/// The last `tail` entries of the container's log, both streams in order.
pub fn logs(layout: &Layout, id: &str, tail: u32) -> Result<Vec<LogEntry>, String> {
    Ok(crate::log_driver::read(&layout.logs(id), tail as usize)?
        .into_iter()
        .map(|(stream, time, text)| LogEntry {
            stream: if stream == "stderr" {
                "stderr"
            } else {
                "stdout"
            },
            time,
            text,
        })
        .collect())
}

/// The containers with `label=true`, with their published ports.
pub async fn labeled(
    client: &Client,
    layout: &Layout,
    label: &str,
) -> Result<Vec<crate::docker::HostContainer>, String> {
    let mut found = Vec::new();
    for container in list(client, layout).await? {
        if container.labels.get(label).map(String::as_str) != Some("true") {
            continue;
        }
        let ports = layout
            .networks
            .attachment(&container.id)?
            .map_or_default(|a| a.ports);
        found.push(crate::docker::HostContainer {
            id: container.id,
            labels: container.labels,
            state: container.state,
            ports,
        });
    }
    Ok(found)
}
