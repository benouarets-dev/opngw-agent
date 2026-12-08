//! The gVisor probe under containerd (opngw ADR-0169 addendum, B2): the agent runs on the host,
//! not in a container, so there is no image of its own to run. The probe container's root is a
//! directory of the engine with nothing but mount points; the agent binary and the host's
//! `/usr` (with `/lib`, `/lib64` and `/bin` as the host has them) are bind-mounted read-only, so
//! the same `opngw-agent sandbox-probe` as under Docker runs, at the agent's own version, with
//! nothing pulled.

use std::path::{Path, PathBuf};

use containerd_client::Client;
use containerd_client::services::v1::{Container, CreateContainerRequest};
use containerd_client::with_namespace;
use prost_types::Any;
use serde_json::{Value, json};
use tonic::Request;

use super::{ContainerSpec, ImageConfig, NAMESPACE, Prepared, lifecycle, oci_spec};

/// Where the agent binary appears in the probe container.
const AGENT: &str = "/opngw-agent";
/// Host directories the binary needs (its dynamic loader and libraries).
const HOST_DIRS: [&str; 4] = ["/usr", "/lib", "/lib64", "/bin"];

/// The probe's root: mount points only, made once.
fn rootfs(root: &Path) -> Result<PathBuf, String> {
    let dir = root.join("probe-rootfs");
    let io = |e: std::io::Error| format!("{}: {e}", dir.display());
    for sub in ["proc", "dev", "sys", "tmp", "usr"] {
        std::fs::create_dir_all(dir.join(sub)).map_err(io)?;
    }
    let agent = dir.join(AGENT.trim_start_matches('/'));
    if !agent.exists() {
        std::fs::write(&agent, b"").map_err(io)?;
    }
    for host in HOST_DIRS.iter().skip(1) {
        let inside = dir.join(host.trim_start_matches('/'));
        match std::fs::read_link(host) {
            // Merged /usr: the same link inside.
            Ok(target) => {
                if std::fs::read_link(&inside).ok().as_ref() != Some(&target) {
                    let _ = std::fs::remove_file(&inside);
                    std::os::unix::fs::symlink(&target, &inside).map_err(io)?;
                }
            }
            Err(_) if Path::new(host).is_dir() => {
                std::fs::create_dir_all(&inside).map_err(io)?;
            }
            Err(_) => {}
        }
    }
    Ok(dir)
}

/// The read-only bind mounts of the probe: the agent and the host directories that are no links,
/// without setuid binaries or devices and not propagated (the root itself is read-only too, the
/// process has no capabilities and no new privileges, `/dev` is the minimal one of every
/// container).
fn mounts(agent: &Path) -> Vec<Value> {
    let bind = |source: &str, target: &str| {
        json!({
            "destination": target,
            "type": "bind",
            "source": source,
            "options": ["rbind", "ro", "nosuid", "nodev", "rprivate"],
        })
    };
    let mut mounts = vec![bind(&agent.to_string_lossy(), AGENT)];
    for host in HOST_DIRS {
        let is_link = std::fs::symlink_metadata(host).is_ok_and(|m| m.file_type().is_symlink());
        if !is_link && Path::new(host).is_dir() {
            mounts.push(bind(host, host));
        }
    }
    mounts
}

/// The probe's container spec: no network, no capabilities, read-only, nobody.
fn spec(runtime: &str, command: &[&str]) -> Result<ContainerSpec, String> {
    ContainerSpec::from_docker(&json!({
        "Image": "",
        "Entrypoint": [command[0]],
        "Cmd": &command[1..],
        "User": "65534:65534",
        "Labels": { "com.opngw.sandbox-probe": "true" },
        "HostConfig": {
            "Runtime": runtime,
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "ReadonlyRootfs": true,
            "Memory": crate::sandbox::PROBE_MEMORY,
            "MemorySwap": crate::sandbox::PROBE_MEMORY,
            "PidsLimit": crate::sandbox::pids_limit(runtime, crate::sandbox::PROBE_PIDS),
        },
    }))
}

/// Creates the probe container `id` under `runtime`; started, read and removed like any other.
pub async fn create(
    client: &Client,
    layout: &lifecycle::Layout,
    id: &str,
    runtime: &str,
) -> Result<String, String> {
    create_running(client, layout, id, runtime, &[AGENT, "sandbox-probe"]).await
}

/// [`create`] with another command (the e2e test looks at the probe's mounts).
pub(super) async fn create_running(
    client: &Client,
    layout: &lifecycle::Layout,
    id: &str,
    runtime: &str,
    command: &[&str],
) -> Result<String, String> {
    if command.is_empty() {
        return Err("the probe needs a command".into());
    }
    let root = rootfs(&layout.root)?;
    let spec = spec(runtime, command)?;
    let image = ImageConfig::default();
    let prepared = Prepared {
        id: id.to_owned(),
        hostname: id.chars().take(63).collect(),
        volumes: layout.root.join("volumes"),
        ..Prepared::default()
    };
    let mut oci = oci_spec(&spec, &image, &prepared)?;
    oci["root"] = json!({ "path": root, "readonly": true });
    if let Some(list) = oci["mounts"].as_array_mut() {
        list.extend(mounts(&layout.logger));
    }
    let container = Container {
        id: id.to_owned(),
        labels: spec
            .labels
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect(),
        runtime: Some(super::runtime(Some(runtime), &layout.runsc)?),
        spec: Some(Any {
            type_url: lifecycle::SPEC_TYPE.into(),
            value: serde_json::to_vec(&oci).map_err(|e| e.to_string())?,
        }),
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
        .map_err(|s| format!("create {id}: {}", s.message()))?;
    Ok(id.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_probe_sees_the_agent_and_the_hosts_libraries_read_only() {
        let dir = std::env::temp_dir().join(format!("opngw-probe-rootfs-{}", std::process::id()));
        let root = rootfs(&dir).unwrap();
        assert!(root.join("opngw-agent").is_file());
        assert!(root.join("proc").is_dir() && root.join("usr").is_dir());
        // A second probe finds it as it is.
        assert_eq!(rootfs(&dir).unwrap(), root);
        let mounts = mounts(Path::new("/usr/local/bin/opngw-agent"));
        assert_eq!(mounts[0]["destination"], AGENT);
        assert!(
            mounts
                .iter()
                .all(|m| m["options"].as_array().unwrap().contains(&json!("ro")))
        );
        assert!(mounts.iter().any(|m| m["destination"] == "/usr"));
        let spec = spec("runsc", &[AGENT, "sandbox-probe"]).unwrap();
        assert_eq!(spec.user.as_deref(), Some("65534:65534"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
