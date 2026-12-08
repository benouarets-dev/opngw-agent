//! Files in a container's file system, as the Docker Engine's archive API copies them: into a
//! container (`put_archive`), out of it (`get_archive_to`), and its users for `exec`.
//!
//! A container with a task is reached through its process's root (`/proc/<pid>/root`, which also
//! shows its volumes); one without a task through its root filesystem's snapshot, mounted below
//! the engine's root for the copy. Every path is opened with `openat2(RESOLVE_IN_ROOT)`, so a
//! link in the container (which its tenant may control) never leads outside it.

use std::io::Read;
use std::os::fd::{AsFd, OwnedFd};
use std::path::{Path, PathBuf};

use containerd_client::services::v1::snapshots::MountsRequest;
use containerd_client::types::v1::Status;
use containerd_client::{Client, with_namespace};
use rustix::fs::{Mode, OFlags, ResolveFlags};
use tonic::Request;

use super::{NAMESPACE, images, lifecycle};

/// Most files and bytes an archive copied into a container may hold.
const MAX_FILES: usize = 100_000;
const MAX_BYTES: u64 = 16 << 30;

/// A container's file system, open for the copy.
pub struct Root {
    fd: OwnedFd,
    /// The snapshot mounted for the copy (unmounted by [`Root::close`]).
    mounted: Option<PathBuf>,
    /// The mount targets of the container's volumes, unreachable without a task.
    volumes: Vec<String>,
    /// The volumes of a running gVisor container, by mount target: reached at their source on
    /// the host (gVisor's gofer serves them with shared access, so the sandbox sees the copy).
    live: Vec<(String, PathBuf)>,
}

/// Where containerd's runc shim keeps a task's bundle (its root filesystem in `rootfs`).
const TASKS: &str = "/run/containerd/io.containerd.runtime.v2.task";

impl Root {
    /// The container's file system: its process's root while it has a task, else its snapshot.
    pub async fn open(
        client: &Client,
        layout: &lifecycle::Layout,
        id: &str,
    ) -> Result<Self, String> {
        let container = lifecycle::container(client, id).await?;
        let process = lifecycle::task(client, id).await?;
        if process
            .as_ref()
            .is_some_and(|p| p.status == Status::Stopped as i32)
        {
            // Its root filesystem stays mounted for the task until the task is deleted (a second
            // mount of the same overlay is refused).
            return Err(format!(
                "container {id} has stopped: the containerd engine copies files of a created or \
                 running container"
            ));
        }
        if let Some(process) = process
            && process.pid > 0
            && [
                Status::Running,
                Status::Created,
                Status::Paused,
                Status::Pausing,
            ]
            .iter()
            .any(|s| *s as i32 == process.status)
        {
            // A gVisor task's process is its sandbox, whose root is no view of the container:
            // its root filesystem is the bundle's, its volumes their sources (as Docker copies
            // into a container under runsc).
            let gvisor = container
                .runtime
                .as_ref()
                .is_some_and(|r| r.options.is_some());
            let path = if gvisor {
                format!("{TASKS}/{NAMESPACE}/{id}/rootfs")
            } else {
                format!("/proc/{}/root", process.pid)
            };
            let fd = rustix::fs::open(
                path.as_str(),
                OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|e| format!("{path}: {e}"))?;
            return Ok(Self {
                fd,
                mounted: None,
                volumes: Vec::new(),
                live: if gvisor {
                    volume_sources(&container, &layout.volumes())
                } else {
                    Vec::new()
                },
            });
        }
        let volumes = volume_sources(&container, &layout.volumes())
            .into_iter()
            .map(|(target, _)| target)
            .collect();
        let mounts = client
            .snapshots()
            .mounts(with_namespace!(
                MountsRequest {
                    snapshotter: images::SNAPSHOTTER.into(),
                    key: id.to_owned(),
                },
                NAMESPACE
            ))
            .await
            .map_err(|s| format!("root filesystem of {id}: {}", s.message()))?
            .into_inner()
            .mounts;
        let dir = layout.root.join("tmp").join(format!("files-{id}"));
        let root = super::volumes::mount_root(&mounts, &dir, false).await?;
        let mounted = (root == dir).then(|| dir.clone());
        let fd = match rustix::fs::open(
            &root,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(e) => {
                if let Some(dir) = &mounted {
                    let _ = super::network::command("umount", &[&dir.to_string_lossy()]).await;
                    let _ = std::fs::remove_dir(dir);
                }
                return Err(format!("{}: {e}", root.display()));
            }
        };
        Ok(Self {
            fd,
            mounted,
            volumes,
            live: Vec::new(),
        })
    }

    /// Unmounts the snapshot mounted for the copy.
    pub async fn close(self) -> Result<(), String> {
        drop(self.fd);
        if let Some(dir) = self.mounted {
            super::network::command("umount", &[&dir.to_string_lossy()]).await?;
            let _ = std::fs::remove_dir(&dir);
        }
        Ok(())
    }

    /// The directory `path` is in and `path` relative to it: a live volume's source, or the
    /// container's root.
    fn locate(&self, path: &str) -> Result<(Option<OwnedFd>, String), String> {
        let base = relative(path)?;
        let inside = Path::new("/").join(&base);
        let volume = self
            .live
            .iter()
            .filter(|(target, _)| inside.starts_with(target))
            .max_by_key(|(target, _)| target.len());
        let Some((target, source)) = volume else {
            return Ok((None, base));
        };
        let fd = rustix::fs::open(
            source,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| format!("{}: {e}", source.display()))?;
        let rest = inside
            .strip_prefix(target)
            .map_err(|e| e.to_string())?
            .to_string_lossy()
            .into_owned();
        Ok((Some(fd), relative(&rest)?))
    }

    /// An error for a path in a volume of a container without a task (its volume is mounted
    /// only while it runs).
    fn reachable(&self, path: &str) -> Result<(), String> {
        let path = Path::new(path);
        match self.volumes.iter().find(|t| path.starts_with(t)) {
            Some(target) => Err(format!(
                "{} is in the volume at {target}: the containerd engine copies into a volume \
                 only while the container runs",
                path.display()
            )),
            None => Ok(()),
        }
    }
}

/// The mount targets of the container's volumes with their sources (from its OCI spec).
fn volume_sources(
    container: &containerd_client::services::v1::Container,
    volumes: &Path,
) -> Vec<(String, PathBuf)> {
    let spec = container
        .spec
        .as_ref()
        .and_then(|s| serde_json::from_slice::<serde_json::Value>(&s.value).ok())
        .unwrap_or_default();
    spec["mounts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| {
            let source = Path::new(m["source"].as_str()?);
            source
                .starts_with(volumes)
                .then(|| Some((m["destination"].as_str()?.to_owned(), source.to_owned())))?
        })
        .collect()
}

/// `path` relative to the container's root (`/` itself: `.`), without `.` and `..`.
fn relative(path: &str) -> Result<String, String> {
    let parts: Vec<&str> = path
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    if parts.contains(&"..") {
        return Err(format!("path {path:?}"));
    }
    Ok(if parts.is_empty() {
        ".".to_owned()
    } else {
        parts.join("/")
    })
}

fn open_in(root: &OwnedFd, path: &str, flags: OFlags, mode: Mode) -> rustix::io::Result<OwnedFd> {
    rustix::fs::openat2(
        root.as_fd(),
        path,
        flags | OFlags::CLOEXEC,
        mode,
        ResolveFlags::IN_ROOT | ResolveFlags::NO_MAGICLINKS,
    )
}

/// Creates the directory `path` and its parents in the container (`mkdir -p`).
fn directories(root: &OwnedFd, path: &str) -> Result<(), String> {
    let mut done = String::from(".");
    for part in path.split('/').filter(|p| !p.is_empty() && *p != ".") {
        let parent = open_in(root, &done, OFlags::PATH | OFlags::DIRECTORY, Mode::empty())
            .map_err(|e| format!("{done}: {e}"))?;
        match rustix::fs::mkdirat(&parent, part, Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(e) => return Err(format!("{done}/{part}: {e}")),
        }
        done = format!("{done}/{part}");
    }
    Ok(())
}

/// Unpacks the agent's tar archive at `path` in the container: directories as needed, files as
/// root with mode 0644 (the archive's own), replacing what is there; links in the archive are
/// refused (as by [`crate::tar::read`]).
pub fn put(root: &Root, path: &str, archive: &Path) -> Result<(), String> {
    root.reachable(path)?;
    let (volume, base) = root.locate(path)?;
    let root = volume.as_ref().unwrap_or(&root.fd);
    directories(root, &base)?;
    let file = std::fs::File::open(archive).map_err(|e| format!("{}: {e}", archive.display()))?;
    crate::tar::read_whole(
        std::io::BufReader::new(file),
        MAX_FILES,
        MAX_BYTES,
        |name, data, size| {
            let target = format!("{base}/{name}");
            if let Some((parent, _)) = target.rsplit_once('/') {
                directories(root, parent)?;
            }
            let fd = open_in(
                root,
                &target,
                OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::NOFOLLOW,
                Mode::from_raw_mode(0o644),
            )
            .map_err(|e| format!("{target}: {e}"))?;
            rustix::fs::fchmod(&fd, Mode::from_raw_mode(0o644))
                .map_err(|e| format!("{target}: {e}"))?;
            rustix::fs::fchown(
                &fd,
                Some(rustix::fs::Uid::ROOT),
                Some(rustix::fs::Gid::ROOT),
            )
            .map_err(|e| format!("{target}: {e}"))?;
            let mut out = std::fs::File::from(fd);
            let copied = std::io::copy(data, &mut out).map_err(|e| format!("{target}: {e}"))?;
            if copied == size {
                Ok(())
            } else {
                Err("truncated tar archive".into())
            }
        },
    )
}

/// Writes at most `max` bytes, then fails with `too_large:`.
struct Bounded<W> {
    out: W,
    written: u64,
    max: u64,
    path: String,
}

impl<W: std::io::Write> std::io::Write for Bounded<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.written += data.len() as u64;
        if self.written > self.max {
            return Err(std::io::Error::other(format!(
                "too_large: {} is larger than {} MiB",
                self.path,
                self.max >> 20
            )));
        }
        self.out.write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

/// A tar archive of `path` in the container (named by its last component, as Docker names it)
/// into `dest`, failing once it passes `max` bytes. Directories and regular files only: a link
/// or a device is an error, as for the runner's reader.
pub fn get(root: &Root, path: &str, dest: &Path, max: u64) -> Result<(), String> {
    let name = relative(path)?.rsplit('/').next().unwrap_or(".").to_owned();
    let (volume, base) = root.locate(path)?;
    let root = volume.as_ref().unwrap_or(&root.fd);
    let name = if name == "." { "root".to_owned() } else { name };
    let out = std::fs::File::create(dest).map_err(|e| format!("{}: {e}", dest.display()))?;
    let mut writer = crate::tar::Writer::new(Bounded {
        out: std::io::BufWriter::new(out),
        written: 0,
        max,
        path: path.to_owned(),
    });
    let mut pending = vec![(base, name)];
    while let Some((inside, archived)) = pending.pop() {
        let fd = open_in(
            root,
            &inside,
            OFlags::RDONLY | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(|e| format!("{path}: {inside}: {e}"))?;
        let stat = rustix::fs::fstat(&fd).map_err(|e| format!("{inside}: {e}"))?;
        match rustix::fs::FileType::from_raw_mode(stat.st_mode) {
            rustix::fs::FileType::Directory => {
                writer.directory(&format!("{archived}/"))?;
                let mut children = Vec::new();
                for entry in
                    rustix::fs::Dir::read_from(&fd).map_err(|e| format!("{inside}: {e}"))?
                {
                    let entry = entry.map_err(|e| format!("{inside}: {e}"))?;
                    let child = entry.file_name().to_string_lossy().into_owned();
                    if child != "." && child != ".." {
                        children.push(child);
                    }
                }
                children.sort();
                for child in children.into_iter().rev() {
                    pending.push((format!("{inside}/{child}"), format!("{archived}/{child}")));
                }
            }
            rustix::fs::FileType::RegularFile => {
                let size = u64::try_from(stat.st_size).unwrap_or_default();
                writer.reader(&archived, size, &mut std::fs::File::from(fd))?;
            }
            _ => return Err(format!("{inside} is not a regular file or directory")),
        }
    }
    let mut out = writer.finish()?;
    std::io::Write::flush(&mut out).map_err(|e| e.to_string())
}

/// The ids of `user` in the image of the container `id` (its `/etc/passwd` and `/etc/group`, from
/// a read-only view of the image's snapshot `chain`).
pub async fn image_user(
    client: &Client,
    id: &str,
    chain: &str,
    scratch: &Path,
    name: &str,
) -> Result<(u32, u32, Vec<u32>), String> {
    use containerd_client::services::v1::snapshots::{RemoveSnapshotRequest, ViewSnapshotRequest};
    let key = format!("user-{id}");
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
    let dir = scratch.join(&key);
    let resolved = async {
        let root_dir = super::volumes::mount_root(&view, &dir, true).await?;
        let opened = rustix::fs::open(
            &root_dir,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| format!("{}: {e}", root_dir.display()));
        let resolved = opened.and_then(|fd| {
            user(
                &Root {
                    fd,
                    mounted: None,
                    volumes: Vec::new(),
                    live: Vec::new(),
                },
                name,
            )
        });
        if root_dir == dir {
            super::network::command("umount", &[&dir.to_string_lossy()]).await?;
        }
        resolved
    }
    .await;
    let _ = std::fs::remove_dir(&dir);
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
    resolved
}

/// The ids of `user` (`name`, `uid`, `name:group` or `uid:gid`) from the container's
/// `/etc/passwd` and `/etc/group`, with its supplementary groups, as Docker resolves them.
pub fn user(root: &Root, user: &str) -> Result<(u32, u32, Vec<u32>), String> {
    let read = |path: &str| -> String {
        open_in(&root.fd, path, OFlags::RDONLY, Mode::empty())
            .ok()
            .and_then(|fd| {
                let mut text = String::new();
                std::fs::File::from(fd)
                    .take(4 << 20)
                    .read_to_string(&mut text)
                    .ok()
                    .map(|_| text)
            })
            .unwrap_or_default()
    };
    resolve(user, &read("etc/passwd"), &read("etc/group"))
}

/// [`user`] from the files' text.
pub fn resolve(user: &str, passwd: &str, group: &str) -> Result<(u32, u32, Vec<u32>), String> {
    let (name, group_part) = user
        .split_once(':')
        .map_or((user, None), |(u, g)| (u, Some(g)));
    let entries = |text: &str| -> Vec<Vec<String>> {
        text.lines()
            .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
            .map(|l| l.split(':').map(str::to_owned).collect())
            .collect()
    };
    let passwd = entries(passwd);
    let groups = entries(group);
    let account = passwd
        .iter()
        .find(|e| e.len() >= 4 && (e[0] == name || (name.parse::<u32>().is_ok() && e[2] == name)));
    let uid = match (name.parse::<u32>(), account) {
        (Ok(uid), _) => uid,
        (Err(_), Some(account)) => account[2]
            .parse()
            .map_err(|_| format!("user {name}: invalid uid"))?,
        (Err(_), None) if name.is_empty() => 0,
        (Err(_), None) => return Err(format!("user {name} is not in the container's /etc/passwd")),
    };
    let gid = match group_part {
        Some(g) => match g.parse::<u32>() {
            Ok(gid) => gid,
            Err(_) => groups
                .iter()
                .find(|e| e.len() >= 3 && e[0] == g)
                .and_then(|e| e[2].parse().ok())
                .ok_or_else(|| format!("group {g} is not in the container's /etc/group"))?,
        },
        // A user without an entry gets its uid as its group, never the root group (Docker gives
        // it group 0: a deliberate difference, ADR-0169 addendum B2b).
        None => account.and_then(|a| a[3].parse().ok()).unwrap_or(uid),
    };
    let login = account.map(|a| a[0].clone());
    let mut additional: Vec<u32> = groups
        .iter()
        .filter(|e| {
            e.len() >= 4
                && login
                    .as_ref()
                    .is_some_and(|l| e[3].split(',').any(|m| m == l))
        })
        .filter_map(|e| e[2].parse().ok())
        .filter(|g| *g != gid)
        .collect();
    additional.sort_unstable();
    additional.dedup();
    Ok((uid, gid, additional))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PASSWD: &str = "root:x:0:0:root:/root:/bin/sh\npostgres:x:70:70::/var/lib/postgresql:/bin/sh\nnobody:x:65534:65534:nobody:/:/sbin/nologin\n";
    const GROUP: &str = "root:x:0:\npostgres:x:70:\nssl-cert:x:101:postgres\nnogroup:x:65534:\n";

    #[test]
    fn resolves_users_as_docker_does() {
        assert_eq!(resolve("root", PASSWD, GROUP).unwrap(), (0, 0, vec![]));
        assert_eq!(
            resolve("postgres", PASSWD, GROUP).unwrap(),
            (70, 70, vec![101])
        );
        assert_eq!(resolve("70", PASSWD, GROUP).unwrap(), (70, 70, vec![101]));
        assert_eq!(
            resolve("65534:65534", PASSWD, GROUP).unwrap(),
            (65534, 65534, vec![])
        );
        assert_eq!(
            resolve("1000", PASSWD, GROUP).unwrap(),
            (1000, 1000, vec![])
        );
        assert_eq!(
            resolve("postgres:nogroup", PASSWD, GROUP).unwrap(),
            (70, 65534, vec![101])
        );
        assert!(resolve("mysql", PASSWD, GROUP).is_err());
        assert!(resolve("postgres:wheel", PASSWD, GROUP).is_err());
        assert_eq!(resolve("", "", "").unwrap(), (0, 0, vec![]));
    }

    #[test]
    fn paths_stay_relative_to_the_root() {
        assert_eq!(relative("/").unwrap(), ".");
        assert_eq!(
            relative("/var/lib//postgresql/").unwrap(),
            "var/lib/postgresql"
        );
        assert_eq!(relative("./etc").unwrap(), "etc");
        assert!(relative("/etc/../..").is_err());
    }
}
