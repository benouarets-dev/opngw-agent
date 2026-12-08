//! Containers and their tasks in containerd: a container is the record (image, OCI spec, runtime,
//! snapshot), its task the running process. Output goes to files below the engine's root.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use containerd_client::services::v1::container::Runtime;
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

use super::{ContainerSpec, NAMESPACE, Prepared, images, oci_spec, runtime_type};
use crate::docker::{Listed, LogEntry};

/// The type of an OCI runtime spec in a container record.
const SPEC_TYPE: &str = "types.containerd.io/opencontainers/runtime-spec/1/Spec";

/// How long a stopped container's process gets after SIGTERM (Docker's default).
const STOP_GRACE: Duration = Duration::from_secs(10);

/// The engine's own files: volumes, logs and the host's init.
#[derive(Debug, Clone)]
pub struct Layout {
    pub root: PathBuf,
    pub init: PathBuf,
    /// The agent binary, which containerd's shim starts as the log driver of each task.
    pub logger: PathBuf,
}

impl Layout {
    pub fn volumes(&self) -> PathBuf {
        self.root.join("volumes")
    }
    fn logs(&self, id: &str) -> PathBuf {
        self.root.join("logs").join(id)
    }
}

/// Settings of a create body this step of the engine does not run yet; an error, never dropped.
fn unsupported_settings(spec: &ContainerSpec) -> Result<(), String> {
    let host = spec.host_config.clone().unwrap_or_default();
    if host.port_bindings.as_ref().is_some_and(|p| !p.is_empty()) {
        return Err("the containerd engine cannot publish ports yet".into());
    }
    if spec.networking_config.is_some() {
        return Err("the containerd engine cannot join networks yet".into());
    }
    if host
        .restart_policy
        .as_ref()
        .is_some_and(|r| !matches!(r.name.as_str(), "" | "no"))
    {
        return Err("the containerd engine cannot restart containers yet".into());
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
pub async fn create(
    client: &Client,
    layout: &Layout,
    id: &str,
    spec: &ContainerSpec,
) -> Result<String, String> {
    unsupported_settings(spec)?;
    let (image, chain) = images::resolve(client, &spec.image).await?;
    let host = spec.host_config.clone().unwrap_or_default();
    let isolated =
        host.network_mode.as_deref() == Some("none") || spec.network_disabled == Some(true);
    if !isolated {
        return Err("the containerd engine runs containers without network only yet".into());
    }
    let prepared = Prepared {
        id: id.to_owned(),
        hostname: id.chars().take(63).collect(),
        netns: None,
        resolv_conf: None,
        init: layout.init.is_file().then(|| layout.init.clone()),
        volumes: layout.volumes(),
    };
    let oci = oci_spec(spec, &image, &prepared)?;
    let container = Container {
        id: id.to_owned(),
        labels: spec
            .labels
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect(),
        image: spec.image.clone(),
        runtime: Some(Runtime {
            name: runtime_type(host.runtime.as_deref())?.into(),
            options: None,
        }),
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
                parent: chain,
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

/// Starts the container's process (a new task) with its output in the engine's log files.
pub async fn start(client: &Client, layout: &Layout, id: &str) -> Result<(), String> {
    let rootfs = client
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
        .mounts;
    // A task left by an earlier run of the container.
    delete_task(client, id).await?;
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
    client
        .tasks()
        .start(with_namespace!(
            StartRequest {
                container_id: id.to_owned(),
                exec_id: String::new(),
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| status_error("start", id, &s))?;
    Ok(())
}

/// The task's process: `None` when the container has no task (never started, or removed).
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
pub async fn status(client: &Client, id: &str) -> Result<(bool, Option<i64>), String> {
    exists(client, id).await?;
    Ok(match process(client, id).await? {
        Some(p) if p.status == Status::Running as i32 || p.status == Status::Pausing as i32 => {
            (true, None)
        }
        Some(p) if p.status == Status::Stopped as i32 => (false, Some(i64::from(p.exit_status))),
        _ => (false, None),
    })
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
                signal(client, id, 15).await?;
                wait(client, id, grace).await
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
    let logs = layout.logs(id);
    if logs.starts_with(&layout.root) {
        let _ = std::fs::remove_dir_all(logs);
    }
    Ok(())
}

/// The runner's containers (every container in the namespace).
pub async fn list(client: &Client) -> Result<Vec<Listed>, String> {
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
            None => "created",
            Some(p) if p.status == Status::Running as i32 => "running",
            Some(p) if p.status == Status::Stopped as i32 => "exited",
            Some(p) if p.status == Status::Created as i32 => "created",
            Some(_) => "paused",
        };
        listed.push(Listed {
            id: container.id,
            labels: container.labels.into_iter().collect::<BTreeMap<_, _>>(),
            state: state.into(),
            published: None,
        });
    }
    Ok(listed)
}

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
