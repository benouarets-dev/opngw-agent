//! Named volumes under containerd: directories below the engine's volumes directory, created and
//! filled as the Docker Engine's local driver does. A volume that is empty when a container is
//! created gets the content, owner and mode of the image's directory at the mount target
//! (Docker's copy-up), so a service that runs as a user of its image can write to it.

use std::collections::BTreeSet;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use containerd_client::services::v1::ListContainersRequest;
use containerd_client::services::v1::snapshots::{RemoveSnapshotRequest, ViewSnapshotRequest};
use containerd_client::{Client, with_namespace};
use tonic::Request;

use super::{NAMESPACE, images};
use crate::engine::ContainerSpec;

/// Whether `name` is a volume name Docker accepts (`[a-zA-Z0-9][a-zA-Z0-9_.-]+`).
#[must_use]
pub fn valid(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && name.len() >= 2
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

fn checked(name: &str) -> Result<(), String> {
    if valid(name) {
        Ok(())
    } else {
        Err(format!("invalid volume name {name:?}"))
    }
}

/// Creates the volume unless it exists.
///
/// # Errors
///
/// An invalid name, or the directory cannot be created.
pub fn ensure(volumes: &Path, name: &str) -> Result<(), String> {
    checked(name)?;
    let path = volumes.join(name);
    std::fs::create_dir_all(&path).map_err(|e| format!("{}: {e}", path.display()))
}

/// The volumes.
///
/// # Errors
///
/// The volumes directory cannot be read.
pub fn list(volumes: &Path) -> Result<BTreeSet<String>, String> {
    let entries = match std::fs::read_dir(volumes) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(e) => return Err(format!("{}: {e}", volumes.display())),
    };
    Ok(entries
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| e.file_name().to_str().map(str::to_owned))
        .filter(|n| valid(n))
        .collect())
}

/// The space each volume uses: the allocated blocks of its files, each file once (hard links),
/// without following links or crossing into other file systems.
///
/// # Errors
///
/// The volumes directory cannot be read.
pub fn usage(volumes: &Path) -> Result<std::collections::BTreeMap<String, u64>, String> {
    let mut usage = std::collections::BTreeMap::new();
    for name in list(volumes)? {
        let root = volumes.join(&name);
        let Ok(top) = std::fs::symlink_metadata(&root) else {
            continue;
        };
        let mut seen = std::collections::HashSet::new();
        let mut used = 0u64;
        let mut pending = vec![root];
        while let Some(dir) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let Ok(metadata) = entry.metadata() else {
                    continue;
                };
                if metadata.dev() != top.dev() {
                    continue;
                }
                if metadata.nlink() > 1 && !seen.insert(metadata.ino()) {
                    continue;
                }
                used = used.saturating_add(metadata.blocks().saturating_mul(512));
                if metadata.is_dir() {
                    pending.push(entry.path());
                }
            }
        }
        usage.insert(name, used.saturating_add(top.blocks().saturating_mul(512)));
    }
    Ok(usage)
}

/// Removes a volume no container uses (Docker refuses one in use, also by a stopped
/// container); one that is gone counts as removed.
///
/// # Errors
///
/// An invalid name, a container uses the volume, or it cannot be removed.
pub async fn remove(client: &Client, volumes: &Path, name: &str) -> Result<(), String> {
    checked(name)?;
    let path = volumes.join(name);
    if let Some(user) = users(client, &path).await?.first() {
        return Err(format!("volume {name} is in use by container {user}"));
    }
    match std::fs::remove_dir_all(&path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// The containers with a mount of the volume at `path` (or of a directory in it).
async fn users(client: &Client, path: &Path) -> Result<Vec<String>, String> {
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
    Ok(containers
        .into_iter()
        .filter(|c| {
            c.spec
                .as_ref()
                .and_then(|s| serde_json::from_slice::<serde_json::Value>(&s.value).ok())
                .is_some_and(|spec| {
                    spec["mounts"].as_array().into_iter().flatten().any(|m| {
                        m["source"]
                            .as_str()
                            .is_some_and(|s| Path::new(s).starts_with(path))
                    })
                })
        })
        .map(|c| c.id)
        .collect())
}

/// The whole-volume mounts of a container: volume directory and mount target. Missing volumes
/// are created, as Docker does at create.
///
/// # Errors
///
/// An invalid name, or a volume cannot be created.
pub fn mounted(volumes: &Path, spec: &ContainerSpec) -> Result<Vec<(PathBuf, String)>, String> {
    let mut mounted = Vec::new();
    for mount in spec
        .host_config
        .iter()
        .flat_map(|h| h.mounts.iter().flatten())
        .filter(|m| m.kind == "volume")
    {
        ensure(volumes, &mount.source)?;
        // Docker copies nothing into a volume's subdirectory.
        if mount
            .volume_options
            .as_ref()
            .is_none_or(|o| o.subpath.is_none())
        {
            mounted.push((volumes.join(&mount.source), mount.target.clone()));
        }
    }
    Ok(mounted)
}

fn empty(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|mut entries| entries.next().is_none())
}

/// Copies the image's directories into the empty volumes mounted over them: content, owner and
/// mode, as Docker's copy-up. The image's root filesystem is a read-only view of its snapshot,
/// mounted below `scratch` for the copy.
///
/// # Errors
///
/// The view cannot be prepared or mounted, or a copy fails.
pub async fn copy_up(
    client: &Client,
    id: &str,
    chain: &str,
    mounts: &[(PathBuf, String)],
    scratch: &Path,
) -> Result<(), String> {
    let empty: Vec<_> = mounts.iter().filter(|(dir, _)| empty(dir)).collect();
    if empty.is_empty() {
        return Ok(());
    }
    let key = format!("copy-up-{id}");
    let view = client
        .snapshots()
        .view(with_namespace!(
            ViewSnapshotRequest {
                snapshotter: images::SNAPSHOTTER.into(),
                key: key.clone(),
                parent: chain.to_owned(),
                labels: std::collections::HashMap::new(),
            },
            NAMESPACE
        ))
        .await
        .map_err(|s| format!("view of the image of {id}: {}", s.message()))?
        .into_inner()
        .mounts;
    let root = scratch.join(&key);
    let copied = async {
        let image_root = mount_root(&view, &root, true).await?;
        let result = copy_all(&image_root, &empty).await;
        if image_root == root {
            super::network::command("umount", &[&root.to_string_lossy()]).await?;
        }
        result
    }
    .await;
    let _ = std::fs::remove_dir(&root);
    let _ = client
        .snapshots()
        .remove(with_namespace!(
            RemoveSnapshotRequest {
                snapshotter: images::SNAPSHOTTER.into(),
                key,
            },
            NAMESPACE
        ))
        .await;
    copied
}

/// A snapshot's root: the directory of a bind mount (a one-layer view, or an active snapshot
/// without parent), else an overlay mounted at `root` (read-only with `read_only`).
pub(super) async fn mount_root(
    view: &[containerd_client::types::Mount],
    root: &Path,
    read_only: bool,
) -> Result<PathBuf, String> {
    match view {
        [mount] if mount.r#type == "bind" => Ok(PathBuf::from(&mount.source)),
        [mount] if mount.r#type == "overlay" => {
            std::fs::create_dir_all(root).map_err(|e| format!("{}: {e}", root.display()))?;
            let options = mount
                .options
                .iter()
                .filter(|o| *o != "ro" && *o != "rw")
                .cloned()
                .chain([if read_only { "ro" } else { "rw" }.to_owned()])
                .collect::<Vec<_>>()
                .join(",");
            super::network::command(
                "mount",
                &[
                    "-t",
                    "overlay",
                    "-o",
                    &options,
                    &mount.source,
                    &root.to_string_lossy(),
                ],
            )
            .await?;
            Ok(root.to_owned())
        }
        _ => Err(format!("an image view of {} mounts", view.len())),
    }
}

async fn copy_all(image_root: &Path, empty: &[&(PathBuf, String)]) -> Result<(), String> {
    for (volume, target) in empty {
        let relative = target.trim_start_matches('/');
        if relative.is_empty()
            || Path::new(relative)
                .components()
                .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            continue;
        }
        let source = image_root.join(relative);
        // Only a real directory of the image (no link out of it).
        let Ok(metadata) = std::fs::symlink_metadata(&source) else {
            continue;
        };
        if !metadata.is_dir() {
            continue;
        }
        let from = format!("{}/.", source.display());
        super::network::command("cp", &["-a", &from, &volume.to_string_lossy()]).await?;
        std::os::unix::fs::chown(volume, Some(metadata.uid()), Some(metadata.gid()))
            .map_err(|e| format!("{}: {e}", volume.display()))?;
        std::fs::set_permissions(
            volume,
            std::fs::Permissions::from_mode(metadata.mode() & 0o7777),
        )
        .map_err(|e| format!("{}: {e}", volume.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_dockers_volume_names() {
        for name in ["opngw-shop-data", "a1", "x_y.z-0"] {
            assert!(valid(name), "{name}");
        }
        for name in ["", "a", "-a", ".a", "a/b", "../a", "a b", "ä1"] {
            assert!(!valid(name), "{name}");
        }
    }

    #[test]
    fn creates_lists_and_finds_volumes() {
        let dir =
            std::env::temp_dir().join(format!("opngw-containerd-volumes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(list(&dir).unwrap(), BTreeSet::new());
        ensure(&dir, "shop-data").unwrap();
        ensure(&dir, "shop-data").unwrap();
        assert!(ensure(&dir, "../etc").is_err());
        std::fs::write(dir.join("stray-file"), "").unwrap();
        assert_eq!(
            list(&dir).unwrap(),
            BTreeSet::from(["shop-data".to_owned()])
        );
        let spec = ContainerSpec::from_docker(&serde_json::json!({
            "Image": "busybox",
            "HostConfig": { "Mounts": [
                { "Type": "volume", "Source": "shop-uploads", "Target": "/uploads" },
                { "Type": "volume", "Source": "shop-data", "Target": "/srv",
                  "VolumeOptions": { "Subpath": "public" } },
                { "Type": "bind", "Source": "/etc/hostname", "Target": "/etc/hostname" },
            ] },
        }))
        .unwrap();
        assert_eq!(
            mounted(&dir, &spec).unwrap(),
            vec![(dir.join("shop-uploads"), "/uploads".to_owned())]
        );
        assert!(dir.join("shop-uploads").is_dir());
        assert!(empty(&dir.join("shop-uploads")));
        std::fs::write(dir.join("shop-uploads/a"), vec![1u8; 64 << 10]).unwrap();
        std::fs::hard_link(dir.join("shop-uploads/a"), dir.join("shop-uploads/b")).unwrap();
        std::os::unix::fs::symlink("/etc", dir.join("shop-uploads/etc")).unwrap();
        let usage = usage(&dir).unwrap();
        // The file once (64 KiB), the directory and the link: well under twice the file.
        assert!(
            (64 << 10..100 << 10).contains(&usage["shop-uploads"]),
            "{usage:?}"
        );
        assert!(usage["shop-data"] < 64 << 10, "{usage:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
