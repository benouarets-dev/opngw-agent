//! gVisor sandboxes (opngw ADR-0169): the runtime class of each workload, the probe that
//! verifies `runsc` on this host and what the runner reports about it.
//!
//! The control plane marks the workloads of sandboxed components with `runtime_class: runsc`.
//! This agent's `opngw-core` predates the field, so [`split_runtimes`] takes it out of the
//! signed assignment before it is parsed. A workload with `runsc` gets `HostConfig.Runtime =
//! "runsc"`; while the probe has not verified gVisor such a workload is refused, never started
//! with `runc`.
//!
//! The probe runs this agent's own image under `runsc` with `opngw-agent sandbox-probe`, which
//! passes only when the kernel it sees is gVisor's. It runs at start (so after every agent
//! update), every [`PROBE_INTERVAL`] and is reported with every [`RuntimeInfo`].

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde_json::{Value, json};

use crate::engine::Engine;

pub use opngw_proto::runner::RuntimeInfo;

/// The OCI runtime of gVisor.
pub const RUNSC: &str = "runsc";
/// How often the probe runs again (opngw ADR-0169 §5).
pub const PROBE_INTERVAL: Duration = Duration::from_hours(6);
/// How long a probe container may take.
const PROBE_TIMEOUT: Duration = Duration::from_secs(60);
/// The label of the probe container (not a managed container: reconciliation leaves it be).
const PROBE_LABEL: &str = "com.opngw.sandbox-probe";
/// The probe container's memory, without swap.
pub(crate) const PROBE_MEMORY: i64 = 64 << 20;
/// The probe container's processes (as for any workload, raised under gVisor by
/// [`gvisor_pids_limit`]).
pub(crate) const PROBE_PIDS: i64 = 32;

/// The most host processes and threads [`sentry_pids`] reserves for gVisor's own kernel.
pub const SENTRY_PIDS_MAX: i64 = 1024;

/// The host processes and threads gVisor's kernel itself takes in a container's cgroup on a host
/// with `cpus` CPUs: Go's threads and systrap's stub threads. Measured with gVisor 20261130.0:
/// about 20 + CPUs / 2 idle and 2.6 more per CPU under load; a fork bomb held at 64 processes
/// took at most 160, 217, 260, 262 and 260 host tasks on 2, 4, 8, 16 and 20 CPUs (30 runs), so
/// with [`gvisor_pids_limit`]'s three per process this leaves headroom.
#[must_use]
pub fn sentry_pids(cpus: usize) -> i64 {
    i64::try_from(cpus)
        .unwrap_or(i64::MAX)
        .saturating_mul(8)
        .saturating_add(64)
        .min(SENTRY_PIDS_MAX)
}

/// The cgroup's `pids.max` of a workload limited to `limit` processes under gVisor, the same for
/// both engines. Each process of the workload is two host tasks (a systrap stub process and its
/// thread), three while many contend for the CPUs (a fork bomb at its limit); its threads are
/// gVisor's; gVisor's kernel takes [`sentry_pids`]. Reaching the cgroup's limit ends the whole
/// sandbox (its kernel cannot clone), so [`apply`] also sets the workload's own limit inside it
/// (`RLIMIT_NPROC`): there a fork beyond the limit fails as under runc. gVisor does not show the
/// cgroup's limit inside (its `pids.max` reads `max`).
#[must_use]
pub fn gvisor_pids_limit(limit: i64, cpus: usize) -> i64 {
    limit.saturating_mul(3).saturating_add(sentry_pids(cpus))
}

/// The CPUs gVisor's kernel sizes itself for: the host's.
fn host_cpus() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

/// A container's `PidsLimit` under `runtime`: unchanged under runc, [`gvisor_pids_limit`] under
/// gVisor.
#[must_use]
pub fn pids_limit(runtime: &str, limit: i64) -> i64 {
    if runtime == RUNSC && limit > 0 {
        gvisor_pids_limit(limit, host_cpus())
    } else {
        limit
    }
}

/// The line the probe prints when it runs under gVisor.
const PROBE_PASSED: &str = "opngw-sandbox-probe: gvisor";

/// Runtime classes by workload id.
pub type Runtimes = BTreeMap<String, String>;

/// Takes `runtime_class` out of every workload of an assignment's JSON (opngw ADR-0169 §2).
///
/// # Errors
///
/// The JSON is not an assignment, or a runtime class is neither `runc` nor `runsc`.
pub fn split_runtimes(bytes: &[u8]) -> Result<(Vec<u8>, Runtimes), String> {
    let mut value: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let mut runtimes = Runtimes::new();
    let mut changed = false;
    if let Some(workloads) = value.get_mut("workloads").and_then(Value::as_array_mut) {
        for workload in workloads {
            let Some(object) = workload.as_object_mut() else {
                continue;
            };
            let Some(class) = object.remove("runtime_class") else {
                continue;
            };
            changed = true;
            let id = object
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            match class.as_str() {
                Some("runc") => {}
                Some(RUNSC) => {
                    runtimes.insert(id, RUNSC.to_owned());
                }
                _ => {
                    return Err(format!(
                        "workload {id}: runtime_class {class} is not runc or runsc"
                    ));
                }
            }
        }
    }
    if !changed {
        return Ok((bytes.to_vec(), runtimes));
    }
    let bytes = serde_json::to_vec(&value).map_err(|e| e.to_string())?;
    Ok((bytes, runtimes))
}

/// The label that records a container's runtime class; a container whose label differs from its
/// workload's class is replaced.
pub const RUNTIME_LABEL: &str = "com.opngw.runtime";

/// Puts a container under its workload's runtime: `HostConfig.Runtime` and [`RUNTIME_LABEL`].
///
/// # Errors
///
/// The workload needs gVisor and this host has not verified it: the container is not created.
pub fn apply(config: &mut Value, class: Option<&str>, status: &Status) -> Result<(), String> {
    let Some(class) = class.filter(|c| *c == RUNSC) else {
        return Ok(());
    };
    if !status.verified {
        return Err(format!(
            "the workload runs under gVisor and this runner has no verified gVisor sandbox{}; it is not started with runc",
            if status.error.is_empty() {
                String::new()
            } else {
                format!(" ({})", status.error)
            }
        ));
    }
    config["HostConfig"]["Runtime"] = json!(class);
    if let Some(limit) = config["HostConfig"]["PidsLimit"]
        .as_i64()
        .filter(|l| *l > 0)
    {
        config["HostConfig"]["PidsLimit"] = json!(pids_limit(class, limit));
        // Inside the sandbox the workload's own limit, per user (gVisor's kernel keeps it): a
        // fork beyond it fails there, before the cgroup's limit ends the whole sandbox.
        let mut ulimits: Vec<Value> = config["HostConfig"]["Ulimits"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        ulimits.retain(|u| u["Name"] != "nproc");
        ulimits.push(json!({ "Name": "nproc", "Soft": limit, "Hard": limit }));
        config["HostConfig"]["Ulimits"] = json!(ulimits);
    }
    if let Some(labels) = config["Labels"].as_object_mut() {
        labels.insert(RUNTIME_LABEL.to_owned(), json!(class));
    }
    Ok(())
}

/// Whether a container runs under the runtime its workload asks for.
#[must_use]
pub fn matches(labels: &BTreeMap<String, String>, class: Option<&str>) -> bool {
    let current = labels.get(RUNTIME_LABEL).map(String::as_str);
    current.filter(|c| *c == RUNSC) == class.filter(|c| *c == RUNSC)
}

/// The outcome of the last probe.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    /// The probe ran a container under gVisor and saw gVisor's kernel.
    pub verified: bool,
    /// Unix seconds of the last probe; 0 before the first.
    pub probed_at: i64,
    /// Why it failed; empty when it passed or gVisor is not configured.
    pub error: String,
}

/// The gVisor settings of this runner and the last probe.
#[derive(Debug, Clone)]
pub struct Sandbox {
    /// `--sandbox gvisor`: the operator installed gVisor (install.sh).
    pub configured: bool,
    /// The pinned gVisor release install.sh installed (`OPNGW_SANDBOX_VERSION`).
    pub version: String,
    status: Arc<RwLock<Status>>,
}

impl Sandbox {
    #[must_use]
    pub fn new(configured: bool, version: String) -> Self {
        Self {
            configured,
            version,
            status: Arc::default(),
        }
    }

    /// The last probe's outcome.
    #[must_use]
    pub fn status(&self) -> Status {
        self.status.read().map_or_default(|s| s.clone())
    }

    /// What the runner reports (opngw ADR-0169 §3).
    #[must_use]
    pub fn info(&self) -> RuntimeInfo {
        let status = self.status();
        let mut sandboxes = vec!["runc".to_owned()];
        if status.verified {
            sandboxes.push(RUNSC.to_owned());
        }
        RuntimeInfo {
            engine: "docker".into(),
            sandboxes,
            runsc_version: if self.configured {
                self.version.clone()
            } else {
                String::new()
            },
            probed_at: status.probed_at,
            probe_error: status.error,
            // What the engine runs: the runner sets it (engine::Kind::workloads).
            workloads: Vec::new(),
        }
    }

    /// Runs the probe now and keeps its outcome; logs a change.
    pub async fn probe(&self, docker: &Engine) {
        let before = self.status();
        let outcome = if self.configured {
            probe(docker).await
        } else {
            Err(String::new())
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
        let status = Status {
            verified: outcome.is_ok(),
            probed_at: now,
            error: outcome.err().unwrap_or_default(),
        };
        match (before.verified, status.verified) {
            (_, true) if !before.verified => {
                tracing::info!(version = self.version, "gVisor sandbox verified");
            }
            (true, false) => tracing::error!(
                error = status.error,
                "the gVisor sandbox is no longer verified; sandboxed workloads are not started"
            ),
            (false, false) if self.configured => {
                tracing::warn!(error = status.error, "gVisor sandbox probe failed");
            }
            _ => {}
        }
        if let Ok(mut current) = self.status.write() {
            *current = status;
        }
    }

    /// Probes at start and every [`PROBE_INTERVAL`].
    pub fn spawn(self, docker: Engine) {
        tokio::spawn(async move {
            loop {
                self.probe(&docker).await;
                tokio::time::sleep(PROBE_INTERVAL).await;
            }
        });
    }
}

/// Runs this agent's image under `runsc` and checks what it sees.
pub(crate) async fn probe(docker: &Engine) -> Result<(), String> {
    let runtimes = docker.runtimes().await?;
    if !runtimes.iter().any(|r| r == RUNSC) {
        return Err(if docker.name() == "containerd" {
            "the containerd engine has no runsc (/usr/local/bin/opngw-runsc); run \
             install-runner.sh --engine containerd --sandbox gvisor"
                .into()
        } else {
            "the Docker Engine has no runsc runtime; run ./install.sh --sandbox gvisor".into()
        });
    }
    let name = format!("opngw-sandbox-probe-{}", std::process::id());
    let _ = docker.kill_remove(&name).await;
    let id = docker.create_sandbox_probe(&name, RUNSC).await?;
    let result = async {
        docker.start(&id).await?;
        let started = tokio::time::Instant::now();
        loop {
            let (running, code) = docker.status(&id).await?;
            if !running {
                let logs = docker.logs(&id, 20).await.unwrap_or_default();
                let passed = logs.iter().any(|l| l.text.trim_end() == PROBE_PASSED);
                return match (code, passed) {
                    (Some(0), true) => Ok(()),
                    _ => Err(format!(
                        "the probe container did not see gVisor's kernel (exit {}){}",
                        code.map_or_else(|| "unknown".into(), |c| c.to_string()),
                        // Its last words, for the runner's report.
                        logs.last()
                            .map_or_else(String::new, |l| format!(": {}", l.text.trim_end()))
                    )),
                };
            }
            if started.elapsed() > PROBE_TIMEOUT {
                return Err("the probe container did not finish within 60 s".into());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    .await;
    let _ = docker.kill_remove(&id).await;
    result
}

/// The probe container under `runtime`: no network, no capabilities, read-only.
pub(crate) fn probe_config(image: &str, runtime: &str) -> Value {
    json!({
        "Image": image,
        "Entrypoint": ["/usr/local/bin/opngw-agent"],
        "Cmd": ["sandbox-probe"],
        "Labels": { PROBE_LABEL: "true" },
        "HostConfig": {
            "Runtime": runtime,
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "ReadonlyRootfs": true,
            "Memory": PROBE_MEMORY,
            "MemorySwap": PROBE_MEMORY,
            "PidsLimit": pids_limit(runtime, PROBE_PIDS),
        },
    })
}

/// The image of the container this agent runs in (its `HOSTNAME` is the container id).
pub(crate) async fn own_image<E: crate::engine::ContainerEngine + ?Sized>(
    docker: &E,
) -> Result<String, String> {
    let id = std::env::var("HOSTNAME").map_err(|_| "HOSTNAME is not set".to_owned())?;
    let inspected = docker.inspect(&id).await?;
    inspected["Image"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| "cannot find the runner's own image".into())
}

/// `opngw-agent sandbox-probe`: succeeds only under gVisor's kernel.
///
/// # Errors
///
/// The kernel is not gVisor's.
pub fn probe_command() -> Result<(), String> {
    let version = std::fs::read_to_string("/proc/version").map_err(|e| e.to_string())?;
    if is_gvisor(&version) {
        println!("{PROBE_PASSED}");
        Ok(())
    } else {
        Err(format!("not gVisor: {}", version.trim()))
    }
}

fn is_gvisor(version: &str) -> bool {
    version.to_ascii_lowercase().contains("gvisor")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_classes_leave_the_assignment_before_it_is_parsed() {
        let json = br#"{"version":3,"workloads":[{"id":"a","runtime_class":"runsc"},{"id":"b","runtime_class":"runc"},{"id":"c"}]}"#;
        let (bytes, runtimes) = split_runtimes(json).unwrap();
        assert_eq!(runtimes.get("a").map(String::as_str), Some(RUNSC));
        assert_eq!(runtimes.len(), 1);
        assert!(!String::from_utf8(bytes).unwrap().contains("runtime_class"));
        let bad = br#"{"workloads":[{"id":"a","runtime_class":"kata"}]}"#;
        assert!(split_runtimes(bad).is_err());
        let plain = br#"{"version":1,"workloads":[{"id":"x"}]}"#;
        assert_eq!(split_runtimes(plain).unwrap().0, plain.to_vec());
    }

    #[test]
    fn gvisors_kernel_gets_its_share_of_the_pids_on_top_of_the_workloads() {
        // A fork bomb held at 64 processes: at most 160, 260 and 260 host tasks on 2, 8, 20 CPUs.
        for (cpus, peak) in [(2, 160), (8, 260), (20, 260)] {
            assert!(gvisor_pids_limit(64, cpus) > peak + 32, "{cpus} CPUs");
        }
        assert_eq!(sentry_pids(1), 72);
        assert_eq!(sentry_pids(20), 224);
        // A host with many cores gets the cap, not thousands more per sandbox.
        assert_eq!(sentry_pids(100), 864);
        assert_eq!(sentry_pids(128), SENTRY_PIDS_MAX);
        assert_eq!(sentry_pids(4096), SENTRY_PIDS_MAX);
        assert_eq!(gvisor_pids_limit(64, 100), 3 * 64 + 8 * 100 + 64);
        assert_eq!(pids_limit("runc", 64), 64);
        assert_eq!(pids_limit(RUNSC, 64), gvisor_pids_limit(64, host_cpus()));
        assert_eq!(pids_limit(RUNSC, 0), 0);
    }

    #[test]
    fn a_sandboxed_workload_never_starts_without_a_verified_sandbox() {
        let mut config = json!({ "HostConfig": {}, "Labels": {} });
        let unverified = Status {
            error: "no runsc".into(),
            ..Status::default()
        };
        let err = apply(&mut config, Some(RUNSC), &unverified).unwrap_err();
        assert!(
            err.contains("not started with runc") && err.contains("no runsc"),
            "{err}"
        );
        assert_eq!(config["HostConfig"].get("Runtime"), None);
        apply(&mut config, None, &unverified).unwrap();
        let verified = Status {
            verified: true,
            ..Status::default()
        };
        config["HostConfig"]["PidsLimit"] = json!(64);
        apply(&mut config, Some(RUNSC), &verified).unwrap();
        assert_eq!(config["HostConfig"]["Runtime"], RUNSC);
        assert_eq!(
            config["HostConfig"]["PidsLimit"],
            gvisor_pids_limit(64, host_cpus())
        );
        assert_eq!(config["Labels"][RUNTIME_LABEL], RUNSC);
    }

    #[test]
    fn a_container_on_another_runtime_is_replaced() {
        let mut labels = BTreeMap::new();
        assert!(matches(&labels, None));
        assert!(!matches(&labels, Some(RUNSC)));
        labels.insert(RUNTIME_LABEL.to_owned(), RUNSC.to_owned());
        assert!(matches(&labels, Some(RUNSC)));
        assert!(!matches(&labels, None));
    }

    #[test]
    fn sandbox_settings_keep_the_docker_configuration() {
        crate::engine::assert_parity(&probe_config("agent@sha256:abc", RUNSC));
        crate::engine::assert_group(
            &probe_config("agent@sha256:abc", RUNSC),
            Some("the agent's own image; the probe only reads /proc/version and exits"),
        );
        let workload = opngw_core::workload::Workload {
            id: "web".into(),
            image: "app@sha256:abc".into(),
            port: Some(8080),
            publish: true,
            ..Default::default()
        };
        let mut config = crate::reconcile::container_config(
            &workload,
            0,
            "10.0.0.5",
            &std::collections::HashMap::new(),
        );
        let _ = crate::reconcile::trust(&mut config, b"-----BEGIN CERTIFICATE-----");
        let verified = Status {
            verified: true,
            ..Status::default()
        };
        apply(&mut config, Some(RUNSC), &verified).unwrap();
        config["HostConfig"]["Dns"] = json!(["10.234.0.254"]);
        crate::engine::assert_parity(&config);
    }

    #[test]
    fn the_probe_knows_gvisors_kernel() {
        assert!(is_gvisor(
            "Linux version 4.19.0-gvisor #1 SMP Sun Jan 10 15:06:54 PST 2016"
        ));
        assert!(!is_gvisor("Linux version 6.17.0-41-generic (buildd@lcy02)"));
    }

    #[test]
    fn the_report_lists_runsc_only_when_verified() {
        let sandbox = Sandbox::new(true, "release-20261130.0".into());
        let info = sandbox.info();
        assert_eq!(info.sandboxes, vec!["runc".to_owned()]);
        assert_eq!(info.runsc_version, "release-20261130.0");
        if let Ok(mut s) = sandbox.status.write() {
            s.verified = true;
        }
        assert_eq!(
            sandbox.info().sandboxes,
            vec!["runc".to_owned(), RUNSC.to_owned()]
        );
        assert_eq!(Sandbox::new(false, "x".into()).info().runsc_version, "");
    }
}
