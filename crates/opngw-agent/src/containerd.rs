//! The containerd engine (opngw ADR-0169 addendum, B2): the runner's containers in containerd's
//! namespace `opngw`, over its gRPC API.
//!
//! This module turns a [`ContainerSpec`] into an OCI runtime spec with the same hardening the
//! Docker Engine applies (default capabilities, masked and read-only kernel paths, the standard
//! mounts, cgroup limits). A setting the engine cannot honour is an error, never dropped: the
//! runner then reports the component as failed instead of running it with less isolation.
//!
//! The engine is not selectable yet: [`crate::engine::open`] refuses `containerd` until
//! application containers work end to end (images, tasks, CNI networks, logs).

// Only the tests reach the engine until `engine::open` selects it (the next B2 steps).
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::docker::{HostContainer, Listed, LogEntry, SubnetPool};
use crate::engine::{ContainerEngine, ContainerSpec, MountSpec};

mod exec;
mod files;
mod images;
mod inspect;
mod lifecycle;
mod network;
mod probe;
mod seccomp;
mod supervisor;
mod volumes;

/// The containerd namespace of the runner's containers, images and snapshots.
pub const NAMESPACE: &str = "opngw";

/// What the image configures for its process (the image config's `config`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImageConfig {
    pub entrypoint: Option<Vec<String>>,
    pub cmd: Option<Vec<String>>,
    pub env: Vec<String>,
    pub user: Option<String>,
    pub working_dir: Option<String>,
}

/// What the engine prepared on the host for one container before its spec is written.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Prepared {
    /// The container's id: its cgroup is `/opngw/<id>`.
    pub id: String,
    pub hostname: String,
    /// The network namespace CNI set up; `None` with network mode `none` (a fresh empty one).
    pub netns: Option<PathBuf>,
    /// The `resolv.conf` written for the container's DNS servers.
    pub resolv_conf: Option<PathBuf>,
    /// The `/etc/hosts` written for the container (its name and address, as Docker does).
    pub hosts: Option<PathBuf>,
    /// The host's minimal init (tini), bind-mounted for `Init: true`.
    pub init: Option<PathBuf>,
    /// Where the engine keeps its named volumes (`<volumes>/<name>`).
    pub volumes: PathBuf,
    /// The user resolved in the image's `/etc/passwd` and `/etc/group` (uid, gid, supplementary
    /// groups); `None`: the user is numeric `uid[:gid]` as given.
    pub user: Option<(u32, u32, Vec<u32>)>,
}

/// Docker's default capability set: what a container keeps unless the spec drops it.
const DEFAULT_CAPS: [&str; 14] = [
    "CHOWN",
    "DAC_OVERRIDE",
    "FSETID",
    "FOWNER",
    "MKNOD",
    "NET_RAW",
    "SETGID",
    "SETUID",
    "SETFCAP",
    "SETPCAP",
    "NET_BIND_SERVICE",
    "SYS_CHROOT",
    "KILL",
    "AUDIT_WRITE",
];

/// Kernel paths hidden from the container, as the Docker Engine does.
const MASKED_PATHS: [&str; 12] = [
    "/proc/asound",
    "/proc/acpi",
    "/proc/interrupts",
    "/proc/kcore",
    "/proc/keys",
    "/proc/latency_stats",
    "/proc/timer_list",
    "/proc/timer_stats",
    "/proc/sched_debug",
    "/proc/scsi",
    "/sys/firmware",
    "/sys/devices/virtual/powercap",
];

/// Kernel paths the container sees read-only.
const READONLY_PATHS: [&str; 5] = [
    "/proc/bus",
    "/proc/fs",
    "/proc/irq",
    "/proc/sys",
    "/proc/sysrq-trigger",
];

/// Docker's default size of `/dev/shm`.
const DEFAULT_SHM: i64 = 64 << 20;

/// Where the init binary appears in the container (Docker's path).
const INIT_PATH: &str = "/sbin/docker-init";

/// The OCI runtime spec of a container.
///
/// # Errors
///
/// A setting this engine cannot honour (privileged containers, non-numeric users, a network
/// mode without a prepared namespace, …).
pub fn oci_spec(
    spec: &ContainerSpec,
    image: &ImageConfig,
    prepared: &Prepared,
) -> Result<Value, String> {
    let host = spec.host_config.clone().unwrap_or_default();
    if host.privileged == Some(true) {
        return Err("the containerd engine runs no privileged containers".into());
    }
    if spec.network_disabled == Some(true) && prepared.netns.is_some() {
        return Err("a container without network got a network namespace".into());
    }
    let network_mode = host.network_mode.as_deref().unwrap_or("default");
    if network_mode != "none" && spec.network_disabled != Some(true) && prepared.netns.is_none() {
        return Err(format!(
            "network {network_mode} has no prepared network namespace"
        ));
    }
    if host.dns.as_ref().is_some_and(|d| !d.is_empty()) && prepared.resolv_conf.is_none() {
        return Err("DNS servers without a prepared resolv.conf".into());
    }

    let args = process_args(spec, image, &host, prepared)?;
    let (uid, gid, additional) = if let Some(ids) = &prepared.user {
        ids.clone()
    } else {
        let (uid, gid) = user_ids(spec.user.as_deref().or(image.user.as_deref()))?;
        (uid, gid, Vec::new())
    };
    let user = if additional.is_empty() {
        json!({ "uid": uid, "gid": gid })
    } else {
        json!({ "uid": uid, "gid": gid, "additionalGids": additional })
    };
    let caps = capabilities(host.cap_drop.as_deref(), host.cap_add.as_deref())?;
    let no_new_privileges = no_new_privileges(host.security_opt.as_deref())?;
    // Docker's default seccomp profile, chosen for these capabilities, as the Docker Engine
    // applies it to every container that is not privileged.
    let seccomp =
        seccomp::linux_seccomp(&caps, seccomp::native_arch(), seccomp::running_kernel()?)?;

    let mut mounts = default_mounts(host.shm_size.unwrap_or(DEFAULT_SHM));
    if let Some(resolv) = &prepared.resolv_conf {
        mounts.push(bind(&resolv.to_string_lossy(), "/etc/resolv.conf", true));
    }
    if let Some(hosts) = &prepared.hosts {
        mounts.push(bind(&hosts.to_string_lossy(), "/etc/hosts", true));
    }
    if let (Some(true), Some(init)) = (host.init, &prepared.init) {
        mounts.push(bind(&init.to_string_lossy(), INIT_PATH, true));
    }
    for mount in host.mounts.iter().flatten() {
        mounts.push(user_mount(mount, &prepared.volumes)?);
    }
    for (target, options) in host.tmpfs.iter().flatten() {
        let mut list = vec!["nosuid".to_owned(), "nodev".to_owned()];
        for option in options.split(',').filter(|o| !o.is_empty()) {
            if !list.iter().any(|o| o == option) {
                list.push(option.to_owned());
            }
        }
        mounts.push(
            json!({ "destination": target, "type": "tmpfs", "source": "tmpfs", "options": list }),
        );
    }

    let mut namespaces = vec![
        json!({ "type": "pid" }),
        json!({ "type": "ipc" }),
        json!({ "type": "uts" }),
        json!({ "type": "mount" }),
        json!({ "type": "cgroup" }),
    ];
    namespaces.push(match &prepared.netns {
        Some(path) => json!({ "type": "network", "path": path.to_string_lossy() }),
        None => json!({ "type": "network" }),
    });

    let resources = resources(&host);

    Ok(json!({
        "ociVersion": "1.1.0",
        "process": {
            "terminal": false,
            "user": user,
            "args": args,
            "env": environment(image, spec.env.as_deref()),
            "cwd": spec.working_dir.clone().filter(|d| !d.is_empty())
                .or_else(|| image.working_dir.clone().filter(|d| !d.is_empty()))
                .unwrap_or_else(|| "/".into()),
            "capabilities": {
                "bounding": caps,
                "effective": caps,
                "permitted": caps,
            },
            "noNewPrivileges": no_new_privileges,
            "rlimits": host.ulimits.iter().flatten().map(|u| json!({
                "type": format!("RLIMIT_{}", u.name.to_ascii_uppercase()),
                "soft": u.soft,
                "hard": u.hard,
            })).collect::<Vec<_>>(),
        },
        "root": { "path": "rootfs", "readonly": host.readonly_rootfs == Some(true) },
        "hostname": prepared.hostname,
        "mounts": mounts,
        "linux": {
            "namespaces": namespaces,
            "resources": resources,
            // Every container of the runner below one parent (cgroup v2).
            "cgroupsPath": format!("/opngw/{}", prepared.id),
            // What the Docker Engine sets in a container's own network namespace: ports below
            // 1024 and ping without privileges.
            "sysctl": sysctls(prepared),
            "maskedPaths": MASKED_PATHS,
            "readonlyPaths": READONLY_PATHS,
            "seccomp": seccomp,
        },
    }))
}

/// cgroup limits: memory and swap, CPU quota, PIDs, and no devices beyond the standard ones.
fn resources(host: &crate::engine::HostSpec) -> Value {
    let mut resources = serde_json::Map::new();
    if host.memory.is_some() || host.memory_swap.is_some() {
        let mut memory = serde_json::Map::new();
        if let Some(limit) = host.memory {
            memory.insert("limit".into(), json!(limit));
        }
        if let Some(swap) = host.memory_swap {
            memory.insert("swap".into(), json!(swap));
        }
        resources.insert("memory".into(), Value::Object(memory));
    }
    if let Some(nano) = host.nano_cpus.filter(|n| *n > 0) {
        const PERIOD: i64 = 100_000;
        resources.insert(
            "cpu".into(),
            json!({ "quota": nano * PERIOD / 1_000_000_000, "period": PERIOD }),
        );
    }
    if let Some(pids) = host.pids_limit.filter(|p| *p > 0) {
        resources.insert("pids".into(), json!({ "limit": pids }));
    }
    // Docker's device cgroup: no device but the standard ones.
    resources.insert(
        "devices".into(),
        json!([{ "allow": false, "access": "rwm" }]),
    );
    Value::Object(resources)
}

/// The Docker Engine's sysctls of a container with a network namespace of its own.
fn sysctls(prepared: &Prepared) -> BTreeMap<&'static str, &'static str> {
    let _ = prepared;
    BTreeMap::from([
        ("net.ipv4.ip_unprivileged_port_start", "0"),
        ("net.ipv4.ping_group_range", "0 2147483647"),
    ])
}

/// Entrypoint and command with Docker's rules: a spec's entrypoint replaces the image's command
/// too, a spec's command only the image's command; `Init` runs both under the init.
fn process_args(
    spec: &ContainerSpec,
    image: &ImageConfig,
    host: &crate::engine::HostSpec,
    prepared: &Prepared,
) -> Result<Vec<String>, String> {
    let entrypoint = spec
        .entrypoint
        .clone()
        .or_else(|| image.entrypoint.clone())
        .unwrap_or_default();
    let cmd = match (&spec.entrypoint, &spec.cmd) {
        (_, Some(cmd)) => cmd.clone(),
        (Some(_), None) => Vec::new(),
        (None, None) => image.cmd.clone().unwrap_or_default(),
    };
    let mut args: Vec<String> = entrypoint.into_iter().chain(cmd).collect();
    if args.is_empty() {
        return Err("the container has no command".into());
    }
    if host.init == Some(true) {
        if prepared.init.is_none() {
            return Err("Init without an init binary on the host".into());
        }
        args.splice(0..0, [INIT_PATH.to_owned(), "--".to_owned()]);
    }
    Ok(args)
}

/// The image's environment, overridden key by key by the spec's; `PATH` as Docker sets it when
/// neither has one.
fn environment(image: &ImageConfig, env: Option<&[String]>) -> Vec<String> {
    let mut merged: Vec<String> = Vec::new();
    for entry in image.env.iter().chain(env.into_iter().flatten()) {
        let key = entry.split('=').next().unwrap_or_default();
        merged.retain(|e| e.split('=').next() != Some(key));
        merged.push(entry.clone());
    }
    if !merged.iter().any(|e| e.starts_with("PATH=")) {
        merged.insert(
            0,
            "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".into(),
        );
    }
    merged
}

/// `uid[:gid]` as numbers; names would need the image's `/etc/passwd`, which the runner never
/// uses.
fn user_ids(user: Option<&str>) -> Result<(u32, u32), String> {
    let Some(user) = user.filter(|u| !u.is_empty()) else {
        return Ok((0, 0));
    };
    let (uid, gid) = user.split_once(':').unwrap_or((user, user));
    let number = |text: &str| {
        text.parse::<u32>()
            .map_err(|_| format!("user {user:?}: the containerd engine takes numeric ids only"))
    };
    let uid = number(uid)?;
    let gid = if user.contains(':') {
        number(gid)?
    } else if uid == 0 {
        0
    } else {
        uid
    };
    Ok((uid, gid))
}

/// Docker's default set without `drop`, plus `add`; `ALL` as in Docker.
pub(crate) fn capabilities(
    drop: Option<&[String]>,
    add: Option<&[String]>,
) -> Result<Vec<String>, String> {
    let name = |cap: &str| {
        let cap = cap.trim_start_matches("CAP_").to_ascii_uppercase();
        if cap.is_empty() || !cap.chars().all(|c| c.is_ascii_uppercase() || c == '_') {
            return Err(format!("capability {cap:?}"));
        }
        Ok(cap)
    };
    let drop: Vec<String> = drop
        .into_iter()
        .flatten()
        .map(|c| name(c))
        .collect::<Result<_, _>>()?;
    let add: Vec<String> = add
        .into_iter()
        .flatten()
        .map(|c| name(c))
        .collect::<Result<_, _>>()?;
    if add.iter().any(|c| c == "ALL") {
        return Err("the containerd engine grants no capability set ALL".into());
    }
    let mut caps: Vec<String> = if drop.iter().any(|c| c == "ALL") {
        Vec::new()
    } else {
        DEFAULT_CAPS
            .iter()
            .map(|c| (*c).to_owned())
            .filter(|c| !drop.contains(c))
            .collect()
    };
    for cap in add {
        if !caps.contains(&cap) {
            caps.push(cap);
        }
    }
    Ok(caps.into_iter().map(|c| format!("CAP_{c}")).collect())
}

/// `no-new-privileges[:true|false]`; any other security option is not supported.
fn no_new_privileges(options: Option<&[String]>) -> Result<bool, String> {
    let mut set = false;
    for option in options.into_iter().flatten() {
        match option.as_str() {
            "no-new-privileges" | "no-new-privileges:true" | "no-new-privileges=true" => set = true,
            "no-new-privileges:false" | "no-new-privileges=false" => set = false,
            other => {
                return Err(format!(
                    "security option {other:?} is not supported by the containerd engine"
                ));
            }
        }
    }
    Ok(set)
}

fn bind(source: &str, destination: &str, read_only: bool) -> Value {
    let mut options = vec!["rbind", "rprivate", "nosuid", "nodev"];
    options.push(if read_only { "ro" } else { "rw" });
    json!({ "destination": destination, "type": "bind", "source": source, "options": options })
}

/// A volume (a directory under the engine's volumes, or one of its subdirectories) or a bind
/// mount.
fn user_mount(mount: &MountSpec, volumes: &Path) -> Result<Value, String> {
    if !mount.target.starts_with('/') {
        return Err(format!("mount target {:?} is not absolute", mount.target));
    }
    let read_only = mount.read_only == Some(true);
    let subpath = mount
        .volume_options
        .as_ref()
        .and_then(|o| o.subpath.as_deref());
    match mount.kind.as_str() {
        "volume" => {
            let name = &mount.source;
            if name.is_empty() || name.contains('/') || name.starts_with('.') {
                return Err(format!("volume name {name:?}"));
            }
            let mut source = volumes.join(name);
            if let Some(subpath) = subpath {
                let relative = Path::new(subpath);
                if relative.is_absolute()
                    || relative
                        .components()
                        .any(|c| !matches!(c, std::path::Component::Normal(_)))
                {
                    return Err(format!("volume subpath {subpath:?}"));
                }
                source = source.join(relative);
            }
            Ok(bind(&source.to_string_lossy(), &mount.target, read_only))
        }
        "bind" if subpath.is_none() => {
            if !mount.source.starts_with('/') {
                return Err(format!("bind source {:?} is not absolute", mount.source));
            }
            Ok(bind(&mount.source, &mount.target, read_only))
        }
        other => Err(format!(
            "mount type {other:?} is not supported by the containerd engine"
        )),
    }
}

/// `/proc`, `/dev`, `/sys` and the cgroup tree as the Docker Engine mounts them.
fn default_mounts(shm: i64) -> Vec<Value> {
    vec![
        json!({ "destination": "/proc", "type": "proc", "source": "proc",
                "options": ["nosuid", "noexec", "nodev"] }),
        json!({ "destination": "/dev", "type": "tmpfs", "source": "tmpfs",
                "options": ["nosuid", "strictatime", "mode=755", "size=65536k"] }),
        json!({ "destination": "/dev/pts", "type": "devpts", "source": "devpts",
                "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620", "gid=5"] }),
        json!({ "destination": "/dev/shm", "type": "tmpfs", "source": "shm",
                "options": ["nosuid", "noexec", "nodev", "mode=1777", format!("size={shm}")] }),
        json!({ "destination": "/dev/mqueue", "type": "mqueue", "source": "mqueue",
                "options": ["nosuid", "noexec", "nodev"] }),
        json!({ "destination": "/sys", "type": "sysfs", "source": "sysfs",
                "options": ["nosuid", "noexec", "nodev", "ro"] }),
        json!({ "destination": "/sys/fs/cgroup", "type": "cgroup", "source": "cgroup",
                "options": ["nosuid", "noexec", "nodev", "relatime", "ro"] }),
    ]
}

/// The containerd shim of each OCI runtime the engine can run (`runtime` in a spec). gVisor's
/// `runsc` runs behind runc's shim, as the Docker Engine runs it: gVisor's own shim
/// (`containerd-shim-runsc-v1`, release 20261130.0) closes its end of the task's output pipes,
/// and a task under it writes nothing (opngw ADR-0169 notes, B2b).
pub const SHIMS: [(&str, &str); 3] = [
    ("runc", "containerd-shim-runc-v2"),
    ("runsc", "containerd-shim-runc-v2"),
    ("wasmtime", "containerd-shim-wasmtime-v1"),
];

/// opngw's `runsc`: gVisor's binary with stage A's flags set explicitly
/// (`scripts/opngw-runsc`, installed by install-runner.sh).
pub const RUNSC: &str = "/usr/local/bin/opngw-runsc";

/// The containerd runtime type of a spec's runtime (`io.containerd.runc.v2` for none).
///
/// # Errors
///
/// A runtime the engine has no shim for.
pub fn runtime_type(runtime: Option<&str>) -> Result<&'static str, String> {
    match runtime.unwrap_or("runc") {
        "runc" | "runsc" => Ok("io.containerd.runc.v2"),
        "wasmtime" => Ok("io.containerd.wasmtime.v1"),
        other => Err(format!(
            "runtime {other:?} is not known to the containerd engine"
        )),
    }
}

/// runc's shim options (`containerd.runc.v1.Options`): the OCI runtime binary it runs.
#[derive(Clone, PartialEq, prost::Message)]
struct RuncOptions {
    #[prost(string, tag = "6")]
    binary_name: String,
}

/// The containerd runtime of a spec's runtime: its shim, and for `runsc` the binary
/// [`lifecycle::Layout::runsc`] behind runc's shim.
///
/// # Errors
///
/// A runtime the engine has no shim for.
pub fn runtime(
    runtime: Option<&str>,
    runsc: &Path,
) -> Result<containerd_client::services::v1::container::Runtime, String> {
    use prost::Message;
    let options = (runtime == Some("runsc")).then(|| prost_types::Any {
        type_url: "containerd.runc.v1.Options".into(),
        value: RuncOptions {
            binary_name: runsc.to_string_lossy().into_owned(),
        }
        .encode_to_vec(),
    });
    Ok(containerd_client::services::v1::container::Runtime {
        name: runtime_type(runtime)?.into(),
        options,
    })
}

/// containerd at a Unix socket, with the engine's own files (volumes, logs) below `root`.
#[derive(Debug, Clone)]
pub struct Containerd {
    socket: PathBuf,
    layout: lifecycle::Layout,
    /// The runner's pool of application networks (isolated networks take theirs from it too).
    pool: Option<SubnetPool>,
    /// One network change at a time (two networks never take one subnet).
    network_lock: std::sync::Arc<tokio::sync::Mutex<()>>,
    /// Directories searched for shims.
    shim_dirs: Vec<PathBuf>,
    /// The containers whose restart policy a task of the agent carries out.
    supervised: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// One start or removal of a container at a time (the runner's and its supervisor's).
    locks: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
    >,
}

/// containerd's own data: images and snapshots.
const DATA_DIR: &str = "/var/lib/containerd";

/// Where the host's init (tini) is installed (deploy/host/install-runner.sh).
pub const INIT: &str = "/usr/libexec/opngw/tini";

impl Containerd {
    #[must_use]
    pub fn new(socket: &Path, root: &Path) -> Self {
        Self {
            socket: socket.to_owned(),
            layout: lifecycle::Layout {
                root: root.to_owned(),
                init: INIT.into(),
                logger: std::env::current_exe()
                    .unwrap_or_else(|_| "/usr/local/bin/opngw-agent".into()),
                runsc: RUNSC.into(),
                networks: network::Networks {
                    root: root.to_owned(),
                    cni_bin: network::CNI_BIN.into(),
                },
            },
            network_lock: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            pool: None,
            shim_dirs: vec!["/usr/local/bin".into(), "/usr/bin".into()],
            supervised: std::sync::Arc::default(),
            locks: std::sync::Arc::default(),
        }
    }

    /// The lock of one container's lifecycle.
    fn lock(&self, id: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(id.to_owned())
            .or_default()
            .clone()
    }

    /// Removes a container after forgetting its restart policy (no supervisor starts it again).
    /// The gVisor probe as a container of its own root (the agent runs on the host).
    async fn probe_container(&self, name: &str, runtime: &str) -> Result<String, String> {
        let lock = self.lock(name);
        let _guard = lock.lock().await;
        probe::create(&self.client().await?, &self.layout, name, runtime).await
    }

    /// Reaps the container's task if it ended (Docker's state after an exit: the output
    /// written, the task gone), under the container's lock.
    async fn settle(&self, client: &containerd_client::Client, id: &str) -> Result<(), String> {
        let lock = self.lock(id);
        let _guard = lock.lock().await;
        lifecycle::reap(client, &self.layout, id).await
    }

    async fn remove_container(&self, id: &str, kill: bool) -> Result<(), String> {
        supervisor::forget(self, id);
        let lock = self.lock(id);
        let removed = {
            let _guard = lock.lock().await;
            lifecycle::remove(&self.client().await?, &self.layout, id, kill).await
        };
        if removed.is_ok() {
            self.locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(id);
        }
        removed
    }

    /// The runner's pool of application networks (`--tenant-subnets`).
    #[must_use]
    pub fn with_pool(mut self, pool: SubnetPool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// The agent binary containerd's shim starts as the log driver.
    #[must_use]
    pub fn with_logger(mut self, logger: &Path) -> Self {
        logger.clone_into(&mut self.layout.logger);
        self
    }

    async fn client(&self) -> Result<containerd_client::Client, String> {
        containerd_client::Client::from_path(&self.socket)
            .await
            .map_err(|e| {
                format!(
                    "cannot connect to containerd at {}: {e}",
                    self.socket.display()
                )
            })
    }
}

#[async_trait::async_trait]
impl ContainerEngine for Containerd {
    fn name(&self) -> &'static str {
        "containerd"
    }
    fn data_dirs(&self) -> Vec<PathBuf> {
        vec![self.layout.root.clone(), DATA_DIR.into()]
    }
    async fn version(&self) -> Result<String, String> {
        let version = self
            .client()
            .await?
            .version()
            .version(())
            .await
            .map_err(|s| format!("containerd version: {}", s.message()))?
            .into_inner();
        Ok(version.version)
    }
    async fn runtimes(&self) -> Result<Vec<String>, String> {
        Ok(SHIMS
            .iter()
            .filter(|(_, shim)| self.shim_dirs.iter().any(|d| d.join(shim).is_file()))
            .filter(|(runtime, _)| *runtime != "runsc" || self.layout.runsc.is_file())
            .map(|(runtime, _)| (*runtime).to_owned())
            .collect())
    }
    async fn has_image(&self, image: &str) -> Result<bool, String> {
        use containerd_client::services::v1::GetImageRequest;
        use tonic::Request;
        let request = containerd_client::with_namespace!(
            GetImageRequest {
                name: image.to_owned()
            },
            NAMESPACE
        );
        match self.client().await?.images().get(request).await {
            Ok(response) => Ok(response.into_inner().image.is_some()),
            Err(status) if status.code() == tonic::Code::NotFound => Ok(false),
            Err(status) => Err(format!("containerd image {image}: {}", status.message())),
        }
    }
    async fn pull(&self, image: &str, auth: Option<&Value>) -> Result<(), String> {
        images::pull(&self.client().await?, image, auth).await
    }
    async fn containers(&self) -> Result<Vec<Listed>, String> {
        lifecycle::list(&self.client().await?, &self.layout).await
    }
    async fn labeled(&self, label: &str) -> Result<Vec<HostContainer>, String> {
        lifecycle::labeled(&self.client().await?, &self.layout, label).await
    }
    async fn create(&self, name: &str, spec: &ContainerSpec) -> Result<String, String> {
        let restart = supervisor::Record::of(spec)?;
        let id = lifecycle::create(&self.client().await?, &self.layout, name, spec).await?;
        if let Some(record) = restart
            && let Err(error) = supervisor::write(self, &id, &record)
        {
            let _ = self.remove_container(&id, true).await;
            return Err(error);
        }
        Ok(id)
    }
    async fn create_sandbox_probe(&self, name: &str, runtime: &str) -> Result<String, String> {
        self.probe_container(name, runtime).await
    }
    async fn start(&self, id: &str) -> Result<(), String> {
        let lock = self.lock(id);
        let _guard = lock.lock().await;
        lifecycle::start(&self.client().await?, &self.layout, id).await?;
        // Started by the runner: supervised, its restart count back to 0 (as Docker does).
        if let Some(record) = supervisor::read(self, id) {
            let record = supervisor::Record {
                count: 0,
                started: true,
                ..record
            };
            supervisor::write(self, id, &record)?;
            supervisor::spawn(self, id);
        }
        Ok(())
    }
    async fn remove(&self, id: &str) -> Result<(), String> {
        self.remove_container(id, false).await
    }
    async fn kill_remove(&self, id: &str) -> Result<(), String> {
        self.remove_container(id, true).await
    }
    async fn supervise(&self) -> Result<(), String> {
        let client = self.client().await?;
        for id in supervisor::recorded(self) {
            if !lifecycle::container_exists(&client, &id).await? {
                supervisor::forget(self, &id);
                continue;
            }
            if supervisor::read(self, &id).is_some_and(|r| r.started) {
                supervisor::spawn(self, &id);
            }
        }
        Ok(())
    }
    async fn signal(&self, id: &str, signal: u8) -> Result<(), String> {
        lifecycle::signal(&self.client().await?, id, signal).await
    }
    async fn status(&self, id: &str) -> Result<(bool, Option<i64>), String> {
        let client = self.client().await?;
        self.settle(&client, id).await?;
        lifecycle::status(&client, &self.layout, id).await
    }
    async fn exit_code(&self, id: &str) -> Result<Option<i64>, String> {
        Ok(self.status(id).await?.1)
    }
    async fn inspect(&self, id: &str) -> Result<Value, String> {
        let client = self.client().await?;
        self.settle(&client, id).await?;
        inspect::inspect(self, &client, id).await
    }
    async fn logs(&self, id: &str, tail: u32) -> Result<Vec<LogEntry>, String> {
        if let Ok(client) = self.client().await {
            self.settle(&client, id).await?;
        }
        lifecycle::logs(&self.layout, id, tail)
    }
    async fn exec(
        &self,
        id: &str,
        user: &str,
        command: &[&str],
        out: &mut (dyn std::io::Write + Send),
    ) -> Result<(), String> {
        exec::exec(&self.client().await?, &self.layout, id, user, command, out).await
    }
    async fn exec_output(&self, id: &str, user: &str, command: &[&str]) -> Result<Vec<u8>, String> {
        let mut out = crate::docker::Bounded(Vec::new());
        self.exec(id, user, command, &mut out).await?;
        Ok(out.0)
    }
    async fn put_archive(&self, id: &str, path: &str, archive: &Path) -> Result<(), String> {
        let lock = self.lock(id);
        let _guard = lock.lock().await;
        let root = files::Root::open(&self.client().await?, &self.layout, id).await?;
        let (path, archive) = (path.to_owned(), archive.to_owned());
        let (root, put) = tokio::task::spawn_blocking(move || {
            let put = files::put(&root, &path, &archive);
            (root, put)
        })
        .await
        .map_err(|e| e.to_string())?;
        let closed = root.close().await;
        put.and(closed)
    }
    async fn get_archive_to(
        &self,
        id: &str,
        path: &str,
        dest: &Path,
        max: u64,
    ) -> Result<(), String> {
        let lock = self.lock(id);
        let _guard = lock.lock().await;
        let root = files::Root::open(&self.client().await?, &self.layout, id).await?;
        let (path, dest) = (path.to_owned(), dest.to_owned());
        let (root, got) = tokio::task::spawn_blocking(move || {
            let got = files::get(&root, &path, &dest, max);
            (root, got)
        })
        .await
        .map_err(|e| e.to_string())?;
        let closed = root.close().await;
        got.and(closed)
    }
    async fn ensure_network(&self, name: &str, pool: &SubnetPool) -> Result<(), String> {
        let _lock = self.network_lock.lock().await;
        self.layout.networks.ensure(name, *pool).map(|_| ())
    }
    async fn ensure_internal_network(
        &self,
        name: &str,
        label: &str,
    ) -> Result<std::net::IpAddr, String> {
        let _lock = self.network_lock.lock().await;
        self.layout.networks.ensure_internal(name, label).await
    }
    async fn ensure_isolated_network(&self, name: &str) -> Result<(), String> {
        let _lock = self.network_lock.lock().await;
        self.layout
            .networks
            .ensure_kind(
                name,
                self.pool
                    .ok_or("the runner has no pool of application networks")?,
                network::Kind::Isolated,
                None,
            )
            .map(drop)
    }
    async fn networks(&self) -> Result<Vec<String>, String> {
        Ok(self
            .layout
            .networks
            .list()?
            .into_iter()
            .map(|n| n.name)
            .collect())
    }
    async fn network(&self, name: &str) -> Result<Value, String> {
        self.layout
            .networks
            .get(name)?
            .map(|n| network::describe(&n))
            .ok_or_else(|| format!("network {name} not found"))
    }
    async fn connect(
        &self,
        network: &str,
        container: &str,
        aliases: &[String],
    ) -> Result<(), String> {
        let _lock = self.network_lock.lock().await;
        self.layout
            .networks
            .connect(container, network, aliases, None)
            .await
    }
    async fn connect_at(
        &self,
        network: &str,
        container: &str,
        address: std::net::Ipv4Addr,
    ) -> Result<(), String> {
        let _lock = self.network_lock.lock().await;
        self.layout
            .networks
            .connect(container, network, &[], Some(address))
            .await
    }
    async fn disconnect(&self, network: &str, container: &str) -> Result<(), String> {
        let _lock = self.network_lock.lock().await;
        self.layout.networks.disconnect(container, network).await
    }
    async fn attachments(
        &self,
        container: &str,
    ) -> Result<BTreeMap<String, (String, Vec<String>)>, String> {
        Ok(self
            .layout
            .networks
            .attachment(container)?
            .map_or_default(|a| {
                a.endpoints
                    .into_iter()
                    .map(|(name, e)| (name, (e.address, e.aliases)))
                    .collect()
            }))
    }
    async fn remove_network(&self, name: &str) -> Result<(), String> {
        let _lock = self.network_lock.lock().await;
        self.layout.networks.remove(name).await
    }
    async fn volumes(&self) -> Result<std::collections::BTreeSet<String>, String> {
        volumes::list(&self.layout.volumes())
    }
    async fn volume_usage(&self) -> Result<std::collections::BTreeMap<String, u64>, String> {
        let dir = self.layout.volumes();
        tokio::task::spawn_blocking(move || volumes::usage(&dir))
            .await
            .map_err(|e| e.to_string())?
    }
    async fn ensure_volume(&self, name: &str) -> Result<(), String> {
        volumes::ensure(&self.layout.volumes(), name)
    }
    async fn remove_volume(&self, name: &str) -> Result<(), String> {
        volumes::remove(&self.client().await?, &self.layout.volumes(), name).await
    }
}

#[cfg(test)]
mod e2e;
#[cfg(test)]
mod tests;
