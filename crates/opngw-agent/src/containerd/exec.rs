//! Commands in a running container (Docker's `exec`): a process of the container's task with
//! the container's environment, limits and capabilities, run as a user of the container's
//! `/etc/passwd`. Its output comes through two FIFOs below the engine's root.

use std::path::Path;

use containerd_client::services::v1::{
    DeleteProcessRequest, ExecProcessRequest, KillRequest, StartRequest, WaitRequest,
};
use containerd_client::types::v1::Status;
use containerd_client::{Client, with_namespace};
use prost_types::Any;
use tokio::io::AsyncReadExt;
use tonic::Request;

use super::{NAMESPACE, files, lifecycle};
use crate::docker::{EXEC, MAX_STDERR};

/// The type of an OCI process spec in an exec request.
const PROCESS_TYPE: &str = "types.containerd.io/opencontainers/runtime-spec/1/Process";

/// The process spec of a command: the container's process with `command` as its arguments, run
/// as `ids` (uid, gid, supplementary groups) without a terminal.
pub fn process_spec(
    container_spec: &serde_json::Value,
    command: &[&str],
    ids: (u32, u32, Vec<u32>),
) -> Result<serde_json::Value, String> {
    let mut process = container_spec["process"].clone();
    if !process.is_object() {
        return Err("the container has no process".into());
    }
    let (uid, gid, additional) = ids;
    process["args"] = serde_json::json!(command);
    process["terminal"] = serde_json::json!(false);
    process["user"] = if additional.is_empty() {
        serde_json::json!({ "uid": uid, "gid": gid })
    } else {
        serde_json::json!({ "uid": uid, "gid": gid, "additionalGids": additional })
    };
    if let Some(object) = process.as_object_mut() {
        object.remove("consoleSize");
    }
    Ok(process)
}

/// Runs `command` in the running container `id` as `user`; its standard output goes to `out`.
/// A command that exits with another code than 0 is an error with its standard error.
pub async fn exec(
    client: &Client,
    layout: &lifecycle::Layout,
    id: &str,
    user: &str,
    command: &[&str],
    out: &mut (dyn std::io::Write + Send),
) -> Result<(), String> {
    let running = lifecycle::task(client, id)
        .await?
        .is_some_and(|p| p.status == Status::Running as i32);
    if !running {
        return Err(format!("container {id} is not running"));
    }
    let root = files::Root::open(client, layout, id).await?;
    let ids = files::user(&root, user);
    root.close().await?;
    let container = lifecycle::container(client, id).await?;
    let spec: serde_json::Value = container
        .spec
        .as_ref()
        .and_then(|s| serde_json::from_slice(&s.value).ok())
        .ok_or_else(|| format!("container {id} has no spec"))?;
    let process = process_spec(&spec, command, ids?)?;

    let exec_id = format!("exec-{}", uuid::Uuid::new_v4().simple());
    let dir = layout.root.join("exec").join(&exec_id);
    std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let result = run(client, id, &exec_id, &dir, &process, command, out).await;
    let _ = std::fs::remove_dir_all(&dir);
    result
}

fn fifo(path: &Path) -> Result<tokio::net::unix::pipe::Receiver, String> {
    rustix::fs::mknodat(
        rustix::fs::CWD,
        path,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::from_raw_mode(0o600),
        0,
    )
    .map_err(|e| format!("{}: {e}", path.display()))?;
    tokio::net::unix::pipe::OpenOptions::new()
        .open_receiver(path)
        .map_err(|e| format!("{}: {e}", path.display()))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn run(
    client: &Client,
    id: &str,
    exec_id: &str,
    dir: &Path,
    process: &serde_json::Value,
    command: &[&str],
    out: &mut (dyn std::io::Write + Send),
) -> Result<(), String> {
    let (stdout_path, stderr_path) = (dir.join("stdout"), dir.join("stderr"));
    let mut stdout = fifo(&stdout_path)?;
    let mut stderr = fifo(&stderr_path)?;
    client
        .tasks()
        .exec(with_namespace!(
            ExecProcessRequest {
                container_id: id.to_owned(),
                stdin: String::new(),
                stdout: stdout_path.to_string_lossy().into_owned(),
                stderr: stderr_path.to_string_lossy().into_owned(),
                terminal: false,
                spec: Some(Any {
                    type_url: PROCESS_TYPE.into(),
                    value: serde_json::to_vec(process).map_err(|e| e.to_string())?,
                }),
                exec_id: exec_id.to_owned(),
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| format!("exec in {id}: {}", s.message()))?;
    let started = client
        .tasks()
        .start(with_namespace!(
            StartRequest {
                container_id: id.to_owned(),
                exec_id: exec_id.to_owned(),
            },
            NAMESPACE
        ))
        .await;
    if let Err(status) = started {
        delete(client, id, exec_id).await;
        return Err(format!("exec in {id}: {}", status.message()));
    }
    let mut err = Vec::new();
    let streamed = async {
        let mut out_buffer = vec![0u8; 64 * 1024];
        let mut err_buffer = vec![0u8; 16 * 1024];
        let (mut out_open, mut err_open) = (true, true);
        while out_open || err_open {
            tokio::select! {
                read = stdout.read(&mut out_buffer), if out_open => {
                    let n = read.map_err(|e| e.to_string())?;
                    if n == 0 {
                        out_open = false;
                    } else {
                        out.write_all(&out_buffer[..n]).map_err(|e| e.to_string())?;
                    }
                }
                read = stderr.read(&mut err_buffer), if err_open => {
                    let n = read.map_err(|e| e.to_string())?;
                    if n == 0 {
                        err_open = false;
                    } else {
                        let room = MAX_STDERR.saturating_sub(err.len());
                        err.extend_from_slice(&err_buffer[..n.min(room)]);
                    }
                }
            }
        }
        let waited = client
            .tasks()
            .wait(with_namespace!(
                WaitRequest {
                    container_id: id.to_owned(),
                    exec_id: exec_id.to_owned(),
                },
                NAMESPACE
            ))
            .await
            .map_err(|s| format!("exec in {id}: {}", s.message()))?;
        Ok::<u32, String>(waited.into_inner().exit_status)
    };
    let code = match tokio::time::timeout(EXEC, streamed).await {
        Ok(code) => code,
        Err(_) => Err("the command did not finish in time".to_owned()),
    };
    if code.is_err() {
        let _ = client
            .tasks()
            .kill(with_namespace!(
                KillRequest {
                    container_id: id.to_owned(),
                    exec_id: exec_id.to_owned(),
                    signal: 9,
                    all: false,
                },
                NAMESPACE
            ))
            .await;
    }
    delete(client, id, exec_id).await;
    match code? {
        0 => Ok(()),
        code => Err(format!(
            "{} exited with {code}: {}",
            command.first().unwrap_or(&""),
            String::from_utf8_lossy(&err).trim()
        )),
    }
}

async fn delete(client: &Client, id: &str, exec_id: &str) {
    let _ = client
        .tasks()
        .delete_process(with_namespace!(
            DeleteProcessRequest {
                container_id: id.to_owned(),
                exec_id: exec_id.to_owned(),
            },
            NAMESPACE
        ))
        .await;
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_command_keeps_the_containers_process_but_its_arguments_and_user() {
        let spec = json!({ "process": {
            "args": ["/sbin/docker-init", "--", "postgres"],
            "env": ["PATH=/usr/bin", "PGDATA=/var/lib/postgresql/data"],
            "cwd": "/",
            "user": { "uid": 70, "gid": 70 },
            "terminal": false,
            "noNewPrivileges": true,
            "capabilities": { "bounding": ["CAP_CHOWN"], "effective": ["CAP_CHOWN"] },
            "consoleSize": { "height": 1, "width": 1 },
        }});
        let process = process_spec(&spec, &["psql", "-c", "select 1"], (0, 0, vec![101])).unwrap();
        assert_eq!(process["args"], json!(["psql", "-c", "select 1"]));
        assert_eq!(
            process["user"],
            json!({ "uid": 0, "gid": 0, "additionalGids": [101] })
        );
        assert_eq!(process["env"], spec["process"]["env"]);
        assert_eq!(process["capabilities"], spec["process"]["capabilities"]);
        assert_eq!(process["noNewPrivileges"], true);
        assert!(process.get("consoleSize").is_none());
        assert!(process_spec(&json!({}), &["true"], (0, 0, vec![])).is_err());
    }
}
