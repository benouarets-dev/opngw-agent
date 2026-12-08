//! The container engine of a runner (opngw ADR-0169 addendum, stage B): what the runner asks of
//! the engine that runs its containers, and [`ContainerSpec`], the engine-neutral description of
//! one container.
//!
//! `ContainerSpec` covers exactly the container settings the runner uses and nothing else: a key
//! it does not know is an error, so no engine silently drops a hardening setting. For the Docker
//! Engine it maps one to one to the create body (`to_docker`), the same JSON the runner sent before
//! the engine interface existed (`from_docker(config).to_docker() == config`).

use std::collections::BTreeMap;
use std::path::Path;

use crate::docker::{Docker, HostContainer, Listed, LogEntry, SubnetPool};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One container: image, process, limits, security, mounts, network and publishing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ContainerSpec {
    pub image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<BTreeMap<String, String>>,
    /// Docker's `{"8080/tcp": {}}`.
    #[allow(clippy::zero_sized_map_values)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exposed_ports: Option<BTreeMap<String, Empty>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_disabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_config: Option<HostSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub networking_config: Option<NetworkingSpec>,
}

/// `{}` in the Docker API (exposed ports).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Empty {}

/// Limits, security, mounts and publishing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct HostSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub privileged: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub init: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readonly_rootfs: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_drop: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_add: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_opt: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_swap: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nano_cpus: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pids_limit: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ulimits: Option<Vec<Ulimit>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shm_size: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mounts: Option<Vec<MountSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmpfs: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port_bindings: Option<BTreeMap<String, Vec<PortBinding>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_policy: Option<RestartPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_config: Option<LogConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dns: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_remove: Option<bool>,
}

/// A volume or bind mount.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct MountSpec {
    /// `volume` or `bind`.
    #[serde(rename = "Type")]
    pub kind: String,
    pub source: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_options: Option<VolumeOptions>,
}

/// A directory of a volume instead of all of it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct VolumeOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subpath: Option<String>,
}

/// Where a container port is published.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct PortBinding {
    pub host_ip: String,
    pub host_port: String,
}

/// A resource limit of the container's processes (`nproc`, `nofile`, ...), Docker's `Ulimits`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Ulimit {
    pub name: String,
    pub soft: i64,
    pub hard: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct RestartPolicy {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_retry_count: Option<i64>,
}

/// Log driver and its options (rotation).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct LogConfig {
    #[serde(rename = "Type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<BTreeMap<String, String>>,
}

/// The network a container joins at creation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct NetworkingSpec {
    pub endpoints_config: BTreeMap<String, EndpointSpec>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct EndpointSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aliases: Option<Vec<String>>,
    #[serde(
        rename = "IPAMConfig",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ipam_config: Option<IpamConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IpamConfig {
    #[serde(rename = "IPv4Address")]
    pub ipv4_address: String,
}

impl ContainerSpec {
    /// The spec of a Docker create body.
    ///
    /// # Errors
    ///
    /// A setting the spec does not cover, or a value of the wrong type.
    pub fn from_docker(config: &Value) -> Result<Self, String> {
        serde_json::from_value(config.clone()).map_err(|e| format!("container spec: {e}"))
    }

    /// The Docker Engine's create body.
    #[must_use]
    pub fn to_docker(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// Checks the group a container of the runner runs with (opngw ADR-0169 addendum, B2b): an
/// explicit numeric `uid:gid` without the root group, or no user at all for a stated reason (the
/// image's own user, as for a tenant's application). Every builder's test calls it.
#[cfg(test)]
#[track_caller]
pub fn assert_group(config: &Value, unset_because: Option<&str>) {
    match config["User"].as_str().filter(|u| !u.is_empty()) {
        Some(user) => {
            let (uid, gid) = user
                .split_once(':')
                .unwrap_or_else(|| panic!("user {user:?} without a group"));
            assert!(uid.parse::<u32>().is_ok(), "user {user:?} is not numeric");
            let gid: u32 = gid
                .parse()
                .unwrap_or_else(|_| panic!("group of {user:?} is not numeric"));
            assert_ne!(gid, 0, "user {user:?} runs with the root group");
            assert!(unset_because.is_none(), "user {user:?} is set");
        }
        None => assert!(
            unset_because.is_some_and(|r| !r.trim().is_empty()),
            "a container without a user needs a reason"
        ),
    }
}

/// Checks that a Docker create body survives the spec unchanged (the Docker engine's parity).
#[cfg(test)]
#[track_caller]
pub fn assert_parity(config: &Value) {
    let spec = ContainerSpec::from_docker(config).unwrap();
    assert_eq!(
        &spec.to_docker(),
        config,
        "the spec changes the Docker configuration"
    );
    // No container of the runner may raise its limits or administer the host's kernel: with
    // these capabilities RLIMIT_NPROC, the process limit inside a gVisor sandbox, would not
    // hold. The Docker Engine's default set has neither; containerd's translation neither.
    let host = spec.host_config.clone().unwrap_or_default();
    assert_ne!(host.privileged, Some(true), "privileged");
    for forbidden in ["SYS_RESOURCE", "SYS_ADMIN", "ALL"] {
        assert!(
            !host
                .cap_add
                .iter()
                .flatten()
                .any(|c| c.trim_start_matches("CAP_") == forbidden),
            "CapAdd {forbidden}"
        );
    }
    let caps =
        crate::containerd::capabilities(host.cap_drop.as_deref(), host.cap_add.as_deref()).unwrap();
    assert!(
        !caps
            .iter()
            .any(|c| c == "CAP_SYS_RESOURCE" || c == "CAP_SYS_ADMIN"),
        "{caps:?}"
    );
    // RLIMIT_NPROC counts per real user over the whole host under runc: containers that share a
    // uid (65534) would share one count, and one at its limit would stop the others' forks. Only
    // gVisor's kernel counts it inside the sandbox; under runc the cgroup's pids.max alone
    // limits a container.
    if host.ulimits.iter().flatten().any(|u| u.name == "nproc") {
        assert_eq!(
            host.runtime.as_deref(),
            Some(crate::sandbox::RUNSC),
            "nproc outside gVisor"
        );
    }
}

/// What the runner asks of the engine that runs its containers (opngw ADR-0169 addendum, B1).
/// Errors are messages for the runner's report.
#[async_trait::async_trait]
pub trait ContainerEngine: std::fmt::Debug + Send + Sync {
    /// `docker` or `containerd`, as the runner reports it.
    fn name(&self) -> &'static str;
    /// Directories where the engine keeps its data on this host, watched for free space.
    fn data_dirs(&self) -> Vec<std::path::PathBuf> {
        Vec::new()
    }
    /// The engine's version, to check the connection.
    async fn version(&self) -> Result<String, String>;
    /// The OCI runtimes the engine knows (`runc`, `runsc`, …).
    async fn runtimes(&self) -> Result<Vec<String>, String>;

    // Images.
    async fn has_image(&self, image: &str) -> Result<bool, String>;
    /// The local image's id (`sha256:…`) for `image`, `None` when it is not present or the
    /// engine cannot tell (then nothing is restarted in place: opngw ADR-0086 addendum).
    async fn image_id(&self, _image: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    /// Pulls `image` with the registry login `auth` (never logged).
    async fn pull(&self, image: &str, auth: Option<&Value>) -> Result<(), String>;

    // Containers.
    /// All managed containers, also stopped ones.
    async fn containers(&self) -> Result<Vec<Listed>, String>;
    /// The containers with this label, managed or not.
    async fn labeled(&self, label: &str) -> Result<Vec<HostContainer>, String>;
    async fn create(&self, name: &str, spec: &ContainerSpec) -> Result<String, String>;
    /// Creates a container from the configuration the runner built (Docker's create body,
    /// checked by [`ContainerSpec::from_docker`]).
    async fn create_config(&self, name: &str, config: &Value) -> Result<String, String> {
        self.create(name, &ContainerSpec::from_docker(config)?)
            .await
    }
    async fn start(&self, id: &str) -> Result<(), String>;
    /// Creates the gVisor probe container `name` under `runtime` (opngw ADR-0169 §5), which
    /// prints [`crate::sandbox`]'s pass line only under gVisor's kernel. The Docker Engine runs
    /// the agent's own image (the agent runs in a container there).
    async fn create_sandbox_probe(&self, name: &str, runtime: &str) -> Result<String, String> {
        let image = crate::sandbox::own_image(self).await?;
        self.create_config(name, &crate::sandbox::probe_config(&image, runtime))
            .await
    }
    /// Carries out the restart policies of the containers the engine does not restart itself
    /// (containerd: the agent does, also for those that stopped while it was away); called
    /// once when the agent starts.
    async fn supervise(&self) -> Result<(), String> {
        Ok(())
    }
    /// Stops (with a grace period) and removes a container.
    async fn remove(&self, id: &str) -> Result<(), String>;
    /// Kills and removes a container at once.
    async fn kill_remove(&self, id: &str) -> Result<(), String>;
    async fn signal(&self, id: &str, signal: u8) -> Result<(), String>;
    /// Whether it runs, and its exit code once it stopped.
    async fn status(&self, id: &str) -> Result<(bool, Option<i64>), String>;
    async fn exit_code(&self, id: &str) -> Result<Option<i64>, String>;
    async fn inspect(&self, id: &str) -> Result<Value, String>;
    async fn logs(&self, id: &str, tail: u32) -> Result<Vec<LogEntry>, String>;
    async fn exec(
        &self,
        id: &str,
        user: &str,
        command: &[&str],
        out: &mut (dyn std::io::Write + Send),
    ) -> Result<(), String>;
    async fn exec_output(&self, id: &str, user: &str, command: &[&str]) -> Result<Vec<u8>, String>;
    /// Unpacks a tar archive at `path` in the container.
    async fn put_archive(&self, id: &str, path: &str, archive: &Path) -> Result<(), String>;
    /// Copies `path` out of the container as a tar archive of at most `max` bytes.
    async fn get_archive_to(
        &self,
        id: &str,
        path: &str,
        dest: &Path,
        max: u64,
    ) -> Result<(), String>;

    // Networks.
    async fn ensure_network(&self, name: &str, pool: &SubnetPool) -> Result<(), String>;
    async fn ensure_internal_network(
        &self,
        name: &str,
        label: &str,
    ) -> Result<std::net::IpAddr, String>;
    async fn ensure_isolated_network(&self, name: &str) -> Result<(), String>;
    async fn networks(&self) -> Result<Vec<String>, String>;
    async fn network(&self, name: &str) -> Result<Value, String>;
    async fn connect(
        &self,
        network: &str,
        container: &str,
        aliases: &[String],
    ) -> Result<(), String>;
    async fn connect_at(
        &self,
        network: &str,
        container: &str,
        address: std::net::Ipv4Addr,
    ) -> Result<(), String>;
    async fn disconnect(&self, network: &str, container: &str) -> Result<(), String>;
    /// The networks of a container: name → (address, aliases).
    async fn attachments(
        &self,
        container: &str,
    ) -> Result<BTreeMap<String, (String, Vec<String>)>, String>;
    async fn remove_network(&self, name: &str) -> Result<(), String>;

    // Volumes.
    async fn volumes(&self) -> Result<std::collections::BTreeSet<String>, String>;
    /// The space each volume uses, in bytes (measured: slow on large volumes).
    async fn volume_usage(&self) -> Result<std::collections::BTreeMap<String, u64>, String> {
        Ok(std::collections::BTreeMap::new())
    }
    async fn ensure_volume(&self, name: &str) -> Result<(), String>;
    async fn remove_volume(&self, name: &str) -> Result<(), String>;
}

/// The engine of a runner, shared by its tasks.
pub type Engine = std::sync::Arc<dyn ContainerEngine>;

/// Which engine runs a runner's containers (`--engine`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Docker,
    Containerd,
}

impl Kind {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Kind::Docker => "docker",
            Kind::Containerd => "containerd",
        }
    }

    /// # Errors
    ///
    /// Neither `docker` nor `containerd`.
    pub fn parse(name: &str) -> Result<Self, String> {
        match name {
            "docker" => Ok(Kind::Docker),
            "containerd" => Ok(Kind::Containerd),
            other => Err(format!(
                "unknown container engine {other:?} (docker or containerd)"
            )),
        }
    }
}

/// A kind of workload, as the runner reports the kinds its engine runs (`RuntimeInfo.workloads`,
/// opngw ADR-0169 addendum, B2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Workloads {
    /// Services, release steps and health checks of applications.
    Applications,
    /// Class and object hosts.
    ClassHosts,
    /// One-off containers such as the Stream transcoder.
    ContainerJobs,
    /// PostgreSQL instances, their backups, restores and queries.
    Postgres,
    /// Isolate hosts (workerd).
    Isolates,
    /// Browser sessions.
    Browser,
    /// Containers of Durable Objects.
    DurableContainers,
    /// Image builds.
    Builds,
}

impl Workloads {
    pub const ALL: [Workloads; 8] = [
        Workloads::Applications,
        Workloads::ClassHosts,
        Workloads::ContainerJobs,
        Workloads::Postgres,
        Workloads::Isolates,
        Workloads::Browser,
        Workloads::DurableContainers,
        Workloads::Builds,
    ];

    /// The word in `RuntimeInfo.workloads`.
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Workloads::Applications => "applications",
            Workloads::ClassHosts => "class-hosts",
            Workloads::ContainerJobs => "container-jobs",
            Workloads::Postgres => "postgres",
            Workloads::Isolates => "isolates",
            Workloads::Browser => "browser",
            Workloads::DurableContainers => "durable-containers",
            Workloads::Builds => "builds",
        }
    }
}

impl Kind {
    /// Whether this engine runs a kind of workload. The containerd engine gains them one merge
    /// at a time, each with its end-to-end tests (ADR-0169 addendum, B2).
    #[must_use]
    pub fn runs(self, workloads: Workloads) -> bool {
        match self {
            Kind::Docker => true,
            // Builds run in BuildKit, not in the engine.
            Kind::Containerd => {
                matches!(workloads, Workloads::Applications | Workloads::Builds)
            }
        }
    }

    /// What the runner reports in `RuntimeInfo.workloads`.
    #[must_use]
    pub fn workloads(self) -> Vec<String> {
        Workloads::ALL
            .into_iter()
            .filter(|w| self.runs(*w))
            .map(|w| w.word().to_owned())
            .collect()
    }

    /// Why a workload that needs `workloads` does not run here, for its tenant and the operator.
    #[must_use]
    pub fn refusal(self, workloads: Workloads) -> String {
        format!(
            "this runner ({}) does not run {} yet",
            self.name(),
            workloads.word()
        )
    }
}

/// The file in the state directory that keeps the engine a runner was enrolled with.
pub const RECORD: &str = "engine";

/// Checks the engine against the one recorded in `state_dir` and records it on first use. A
/// runner keeps its engine: its containers, volumes and networks live in that engine, so a change
/// goes through draining the runner and enrolling it again (opngw ADR-0169 addendum, requirement
/// 10), never through restarting it with another `--engine`.
///
/// # Errors
///
/// Another engine is recorded, or the record cannot be read or written.
pub fn check_record(state_dir: &Path, kind: Kind) -> Result<(), String> {
    let path = state_dir.join(RECORD);
    match std::fs::read_to_string(&path) {
        Ok(recorded) => {
            let recorded = recorded.trim();
            if recorded == kind.name() {
                Ok(())
            } else {
                Err(format!(
                    "this runner was enrolled with the {recorded} engine, not {}: drain it and \
                     enroll it again to change engines",
                    kind.name()
                ))
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(state_dir)
                .map_err(|e| format!("{}: {e}", state_dir.display()))?;
            std::fs::write(&path, format!("{}\n", kind.name()))
                .map_err(|e| format!("{}: {e}", path.display()))
        }
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}

/// Where a runner's engines are.
#[derive(Debug, Clone, Copy)]
pub struct Endpoints<'a> {
    /// The Docker Engine's API socket.
    pub docker: &'a Path,
    /// containerd's gRPC socket.
    pub containerd: &'a Path,
    /// The runner's state directory; the containerd engine keeps its state in `containerd/`.
    pub state_dir: &'a Path,
    /// The pool of application networks.
    pub pool: SubnetPool,
}

/// The engine of this runner. There is no fallback: an engine that is not available stops the
/// runner with the reason when it first connects (opngw ADR-0169 addendum, requirement 5).
#[must_use]
pub fn open(kind: Kind, at: &Endpoints<'_>) -> Engine {
    match kind {
        Kind::Docker => docker(at.docker),
        Kind::Containerd => std::sync::Arc::new(
            crate::containerd::Containerd::new(at.containerd, &at.state_dir.join("containerd"))
                .with_pool(at.pool),
        ),
    }
}

/// The Docker Engine at `socket`.
#[must_use]
pub fn docker(socket: &Path) -> Engine {
    std::sync::Arc::new(Docker::new(socket))
}

#[async_trait::async_trait]
impl ContainerEngine for Docker {
    fn name(&self) -> &'static str {
        "docker"
    }
    async fn version(&self) -> Result<String, String> {
        Docker::version(self).await
    }
    async fn runtimes(&self) -> Result<Vec<String>, String> {
        Docker::runtimes(self).await
    }
    async fn has_image(&self, image: &str) -> Result<bool, String> {
        Docker::has_image(self, image).await
    }
    async fn image_id(&self, image: &str) -> Result<Option<String>, String> {
        Docker::image_id(self, image).await
    }
    async fn pull(&self, image: &str, auth: Option<&Value>) -> Result<(), String> {
        Docker::pull(self, image, auth).await
    }
    async fn containers(&self) -> Result<Vec<Listed>, String> {
        Docker::containers(self).await
    }
    async fn labeled(&self, label: &str) -> Result<Vec<HostContainer>, String> {
        Docker::labeled(self, label).await
    }
    async fn create(&self, name: &str, spec: &ContainerSpec) -> Result<String, String> {
        Docker::create(self, name, &spec.to_docker()).await
    }
    async fn start(&self, id: &str) -> Result<(), String> {
        Docker::start(self, id).await
    }
    async fn remove(&self, id: &str) -> Result<(), String> {
        Docker::remove(self, id).await
    }
    async fn kill_remove(&self, id: &str) -> Result<(), String> {
        Docker::kill_remove(self, id).await
    }
    async fn signal(&self, id: &str, signal: u8) -> Result<(), String> {
        Docker::signal(self, id, signal).await
    }
    async fn status(&self, id: &str) -> Result<(bool, Option<i64>), String> {
        Docker::status(self, id).await
    }
    async fn exit_code(&self, id: &str) -> Result<Option<i64>, String> {
        Docker::exit_code(self, id).await
    }
    async fn inspect(&self, id: &str) -> Result<Value, String> {
        Docker::inspect(self, id).await
    }
    async fn logs(&self, id: &str, tail: u32) -> Result<Vec<LogEntry>, String> {
        Docker::logs(self, id, tail).await
    }
    async fn exec(
        &self,
        id: &str,
        user: &str,
        command: &[&str],
        out: &mut (dyn std::io::Write + Send),
    ) -> Result<(), String> {
        Docker::exec(self, id, user, command, out).await
    }
    async fn exec_output(&self, id: &str, user: &str, command: &[&str]) -> Result<Vec<u8>, String> {
        Docker::exec_output(self, id, user, command).await
    }
    async fn put_archive(&self, id: &str, path: &str, archive: &Path) -> Result<(), String> {
        Docker::put_archive(self, id, path, archive).await
    }
    async fn get_archive_to(
        &self,
        id: &str,
        path: &str,
        dest: &Path,
        max: u64,
    ) -> Result<(), String> {
        Docker::get_archive_to(self, id, path, dest, max).await
    }
    async fn ensure_network(&self, name: &str, pool: &SubnetPool) -> Result<(), String> {
        Docker::ensure_network(self, name, pool).await
    }
    async fn ensure_internal_network(
        &self,
        name: &str,
        label: &str,
    ) -> Result<std::net::IpAddr, String> {
        Docker::ensure_internal_network(self, name, label).await
    }
    async fn ensure_isolated_network(&self, name: &str) -> Result<(), String> {
        Docker::ensure_isolated_network(self, name).await
    }
    async fn networks(&self) -> Result<Vec<String>, String> {
        Docker::networks(self).await
    }
    async fn network(&self, name: &str) -> Result<Value, String> {
        Docker::network(self, name).await
    }
    async fn connect(
        &self,
        network: &str,
        container: &str,
        aliases: &[String],
    ) -> Result<(), String> {
        Docker::connect(self, network, container, aliases).await
    }
    async fn connect_at(
        &self,
        network: &str,
        container: &str,
        address: std::net::Ipv4Addr,
    ) -> Result<(), String> {
        Docker::connect_at(self, network, container, address).await
    }
    async fn disconnect(&self, network: &str, container: &str) -> Result<(), String> {
        Docker::disconnect(self, network, container).await
    }
    async fn attachments(
        &self,
        container: &str,
    ) -> Result<BTreeMap<String, (String, Vec<String>)>, String> {
        Docker::attachments(self, container).await
    }
    async fn remove_network(&self, name: &str) -> Result<(), String> {
        Docker::remove_network(self, name).await
    }
    async fn volumes(&self) -> Result<std::collections::BTreeSet<String>, String> {
        Docker::volumes(self).await
    }
    async fn volume_usage(&self) -> Result<std::collections::BTreeMap<String, u64>, String> {
        Docker::volume_usage(self).await
    }
    async fn ensure_volume(&self, name: &str) -> Result<(), String> {
        Docker::ensure_volume(self, name).await
    }
    async fn remove_volume(&self, name: &str) -> Result<(), String> {
        Docker::remove_volume(self, name).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "nproc outside gVisor")]
    fn a_process_rlimit_under_runc_fails_the_parity_check() {
        assert_parity(&serde_json::json!({
            "Image": "i", "User": "65534:65534",
            "HostConfig": { "Ulimits": [{ "Name": "nproc", "Soft": 64, "Hard": 64 }] }
        }));
    }

    #[test]
    fn a_runner_keeps_the_engine_it_was_enrolled_with() {
        let dir = std::env::temp_dir().join(format!("opngw-engine-record-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        check_record(&dir, Kind::Docker).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.join(RECORD)).unwrap(),
            "docker\n"
        );
        check_record(&dir, Kind::Docker).unwrap();
        let refused = check_record(&dir, Kind::Containerd).unwrap_err();
        assert!(refused.contains("enroll it again"), "{refused}");
        assert_eq!(
            std::fs::read_to_string(dir.join(RECORD)).unwrap(),
            "docker\n"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn endpoints() -> Endpoints<'static> {
        Endpoints {
            docker: Path::new("/nonexistent/docker.sock"),
            containerd: Path::new("/nonexistent/containerd.sock"),
            state_dir: Path::new("/nonexistent/state"),
            pool: SubnetPool::parse("10.234.0.0/16").unwrap(),
        }
    }

    #[tokio::test]
    async fn each_engine_is_the_one_chosen_and_none_falls_back_to_another() {
        assert_eq!(Kind::parse("containerd").unwrap(), Kind::Containerd);
        assert!(Kind::parse("podman").is_err());
        assert_eq!(open(Kind::Docker, &endpoints()).name(), "docker");
        let containerd = open(Kind::Containerd, &endpoints());
        assert_eq!(containerd.name(), "containerd");
        // Unreachable: an error, not the Docker Engine.
        assert!(containerd.version().await.is_err());
    }

    #[test]
    fn the_containerd_engine_runs_applications_and_builds_only_so_far() {
        assert_eq!(
            Kind::Docker.workloads(),
            [
                "applications",
                "class-hosts",
                "container-jobs",
                "postgres",
                "isolates",
                "browser",
                "durable-containers",
                "builds"
            ]
        );
        assert_eq!(Kind::Containerd.workloads(), ["applications", "builds"]);
        assert!(Kind::Containerd.runs(Workloads::Applications));
        assert!(!Kind::Containerd.runs(Workloads::Postgres));
        assert_eq!(
            Kind::Containerd.refusal(Workloads::Postgres),
            "this runner (containerd) does not run postgres yet"
        );
    }
}
