//! The isolate hosts of a runner (opngw ADR-0086): one workerd process per tenant, run as a
//! hardened container, with every isolate of the tenant's assigned environments.
//!
//! A change to a tenant's isolates (deployment, secret, sleep, wake) makes a new generation: a
//! new container with the new config, created in the background (its archive can take long on a
//! stalling disk, and the runner keeps probing and reporting meanwhile). It serves once its health
//! socket answers and every isolate's socket accepts connections; the previous generation serves
//! until then and stays until the gateways no longer route to it (the control plane's answer to
//! the runner's report says which addresses they route to) and [`DRAIN`] has passed since, at
//! most [`MAX_DRAIN`] after the new one first answered; then it is removed (stopped with a grace
//! period). When the new generation fails, the previous one keeps serving the previous versions
//! and the new ones are reported failed. A
//! serving generation whose health socket stops answering for [`WATCHDOG`] (a runaway request
//! blocks workerd's event loop) is replaced.
//!
//! Warm hosts (opngw ADR-0086 addendum): an isolate of a sleeping environment stays in the
//! assignment, `asleep`. It stays loaded in its host, unrouted (the gateway's pool is empty), and
//! is reported ready, so waking it needs no generation. A host whose isolates have all been asleep
//! for [`Settings::host_idle`] is removed; such a group gets no new host until one wakes.
//!
//! Durable Objects (opngw ADR-0091): an environment with Durable Object namespaces gets a host of
//! its own (an object host) with its storage directory from the `objects` volume. workerd keeps
//! one instance per object only inside one process, so an object host's generations never
//! overlap: the old one stops before the new one starts. Its namespaces' alarms are workerd's;
//! the runner keeps the host running (or starts it) while one is due soon, also when every
//! isolate of the environment sleeps.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use opngw_core::workload::{Workload, repository};
use opngw_proto::runner::runner_client::RunnerClient;
use opngw_proto::runner::{Container, SecretsRequest};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tonic::transport::Channel;

use crate::docker::HostContainer;
use crate::engine::Engine;
use crate::workerd::{self, Isolate};

/// Label of every isolate host container.
pub const HOST: &str = "com.opngw.isolate-host";

/// Wakes the runner's loop when an isolate host stops (Docker's `die` and `oom` events), so a
/// host killed for its memory is started again within a second instead of at the next pass.
pub static STOPPED: std::sync::LazyLock<tokio::sync::Notify> =
    std::sync::LazyLock::new(tokio::sync::Notify::new);
const GROUP: &str = "com.opngw.isolate-group";
const SPEC: &str = "com.opngw.isolate-spec";
/// `{"<workload>": <container port>}` of the isolates a generation serves.
pub const SERVES: &str = "com.opngw.isolates";
/// `{"<workload>": "<fingerprint>"}`: which version of each isolate a generation runs.
const FINGERPRINTS: &str = "com.opngw.isolate-fingerprints";
/// Network of the hosts: the internet, no environment network, no traffic between hosts.
pub const NETWORK: &str = "opngw-isolates";
const DEFAULT_CPU_MILLIS: u32 = 100;
/// Memory of the workerd process itself on top of its isolates: its base and the native share for
/// the requests in flight the gateways let through (opngw ADR-0086 addendum 2026-12-08).
const BASE_MEMORY: u64 = opngw_core::manifest::ISOLATE_HOST_BASE_MEMORY
    + opngw_core::manifest::ISOLATE_HOST_NATIVE_MEMORY;
const PIDS_LIMIT: i64 = 256;
/// How long a previous generation keeps running once no gateway routes to it (requests in flight
/// finish).
const DRAIN: Duration = Duration::from_secs(30);
/// The longest a previous generation keeps running once its successor has answered, also when
/// the gateways' routes are not confirmed (a safety net, with a warning).
const MAX_DRAIN: Duration = Duration::from_mins(10);
/// A failed restore of Durable Objects is tried again after this (opngw ADR-0092).
const RESTORE_RETRY: Duration = Duration::from_mins(1);
const WATCHDOG: Duration = Duration::from_secs(10);
const PROBE: Duration = Duration::from_secs(2);
const PROBE_FAST: Duration = Duration::from_millis(250);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// A host whose creation failed is created again after this (its isolates are reported failed
/// meanwhile).
const CREATE_RETRY: Duration = Duration::from_secs(30);

/// How tenants share workerd processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum Sharing {
    /// One process per tenant: tenants never share a process (the default).
    #[default]
    Tenant,
    /// One process for every tenant: densest, for an installation with one owner.
    Host,
}

/// Settings of the runner's isolate hosts.
#[derive(Debug, Clone)]
pub struct Settings {
    /// The `opngw-workerd` image, pinned by digest; without it the runner takes no isolates.
    pub image: Option<String>,
    pub sharing: Sharing,
    /// The bindings proxy's socket directory: the Docker volume and where the runner mounts it.
    pub sockets: Option<Sockets>,
    /// How long a host stays warm after all its isolates went to sleep.
    pub host_idle: Duration,
    /// Where Durable Objects are kept; without it environments with Durable Objects fail.
    pub objects: Option<Objects>,
    /// Prepared host directories, one per spec (opngw ADR-0086 addendum 2026-12-08): mounted
    /// read-only as the host's configuration directory instead of copying an archive into each
    /// new container. Without it the archive is copied as before.
    pub specs: Option<Specs>,
}

/// The volume that holds the runner's state directory, and the directory of prepared host
/// directories in it: `<subpath>/<spec>/` is mounted into a host as `/etc/opngw-workerd`. On the
/// volume of the bundles, so a prepared directory hard-links their files (no copy).
#[derive(Debug, Clone)]
pub struct Specs {
    pub volume: String,
    /// Relative to the volume's root and to the runner's state directory.
    pub subpath: String,
}

/// The `objects` volume (opngw ADR-0091): `<tenant>/<application>/<environment>/` per object
/// host.
#[derive(Debug, Clone)]
pub struct Objects {
    pub volume: String,
    /// The volume in the runner's file system.
    pub local: PathBuf,
}

/// Marks a prepared host directory as complete.
const PREPARED: &str = ".prepared";

/// Sets the permission bits (`0o644` files, `0o755` directories): workerd runs as nobody.
fn readable(path: &std::path::Path, mode: u32) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// User and group of workerd in a host container.
const WORKERD_USER: u32 = 65534;
/// A host whose isolates all sleep is started this long before its earliest alarm.
const ALARM_LEAD: Duration = Duration::from_secs(5);

/// Parses a host idle time: whole seconds, minutes or hours (`90s`, `30m`, `2h`), or `0`.
///
/// # Errors
///
/// Anything else.
pub fn parse_host_idle(value: &str) -> Result<Duration, String> {
    let value = value.trim();
    if value == "0" {
        return Ok(Duration::ZERO);
    }
    let (number, unit) = value.split_at(value.len().saturating_sub(1));
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        _ => return Err(format!("{value:?}: a number with s, m or h, or 0")),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(seconds))
        .filter(|s| *s <= 7 * 24 * 3600)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{value:?}: a number with s, m or h, at most a week"))
}

/// Where the bindings proxy puts one socket per environment, `<tenant>/<network>.sock`.
#[derive(Debug, Clone)]
pub struct Sockets {
    pub volume: String,
    /// Subdirectory of the volume.
    pub subdir: String,
    /// The same directory in the runner's file system.
    pub local: PathBuf,
}

/// An isolate workload of the assignment.
#[derive(Debug, Clone)]
pub struct Desired {
    pub workload: Workload,
    pub isolate: Isolate,
}

/// The group (process) an isolate goes to: its environment's object host when the environment
/// has Durable Objects, else its tenant's host (or the one shared host) of its heap class. Hosts
/// of a class above the smallest have `~<class MiB>` in their group (opngw ADR-0086 addendum
/// 2026-12-08); an object host keeps all isolates of its environment in one process.
fn group(sharing: Sharing, workload: &Workload) -> String {
    if !workerd::described_objects(&workload.env).is_empty() {
        return format!("{OBJECTS_GROUP}{}", workload.network);
    }
    let base = match sharing {
        Sharing::Tenant => workload.tenant.clone(),
        Sharing::Host => "shared".to_owned(),
    };
    match class(workload) {
        opngw_core::manifest::ISOLATE_MIN_MEMORY => base,
        class => format!("{base}~{}", class >> 20),
    }
}

/// An isolate's memory budget: its `resources.memory`, at least the smallest budget.
fn budget(workload: &Workload) -> u64 {
    opngw_core::manifest::isolate_budget(workload.memory_bytes)
}

/// The heap class of an isolate's budget.
fn class(workload: &Workload) -> u64 {
    opngw_core::manifest::isolate_heap_class(budget(workload))
}

/// The V8 heap of a host's isolates (one flag per process), from the largest class among them.
fn heap_mib<'a>(workloads: impl IntoIterator<Item = &'a Workload>) -> u64 {
    let class = workloads
        .into_iter()
        .map(class)
        .max()
        .unwrap_or(opngw_core::manifest::ISOLATE_MIN_MEMORY);
    opngw_core::manifest::isolate_heap_mib(class)
}

/// The desired isolates by the host group they share.
fn groups(sharing: Sharing, desired: &[Desired]) -> BTreeMap<String, Vec<&Desired>> {
    let mut groups: BTreeMap<String, Vec<&Desired>> = BTreeMap::new();
    for d in desired {
        groups
            .entry(group(sharing, &d.workload))
            .or_default()
            .push(d);
    }
    groups
}

/// Prefix of an object host's group.
const OBJECTS_GROUP: &str = "objects-";

/// The directory of an environment's Durable Objects in the `objects` volume.
fn objects_subdir(workload: &Workload) -> String {
    format!(
        "{}/{}/{}",
        workload.tenant, workload.application, workload.environment
    )
}

/// A generation's container as the runner sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Generation {
    id: String,
    group: String,
    spec: String,
    state: String,
    /// Workload → host port (none while the container is stopped).
    serves: BTreeMap<String, u16>,
    /// Every workload of the generation, also when it is stopped.
    members: Vec<String>,
    /// Workload → the fingerprint of the version it runs.
    fingerprints: BTreeMap<String, String>,
    health: Option<u16>,
}

fn generation(c: &HostContainer) -> Option<Generation> {
    let serves: BTreeMap<String, u16> =
        serde_json::from_str(c.labels.get(SERVES)?).unwrap_or_default();
    Some(Generation {
        id: c.id.clone(),
        group: c.labels.get(GROUP)?.clone(),
        spec: c.labels.get(SPEC)?.clone(),
        state: c.state.clone(),
        members: serves.keys().cloned().collect(),
        serves: serves
            .into_iter()
            .filter_map(|(w, port)| Some((w, *c.ports.get(&port)?)))
            .collect(),
        fingerprints: c
            .labels
            .get(FINGERPRINTS)
            .and_then(|f| serde_json::from_str(f).ok())
            .unwrap_or_default(),
        health: c.ports.get(&workerd::HEALTH_PORT).copied(),
    })
}

/// Health of one generation.
#[derive(Debug, Clone, Copy)]
struct Health {
    checked: Instant,
    /// Since when it answers (reset when it stops).
    ready_since: Option<Instant>,
    /// The last answer; `None` before the first.
    last_ok: Option<Instant>,
    /// The first answer (never reset): bounds how long a previous generation drains.
    first_ok: Option<Instant>,
    /// Ever answered.
    served: bool,
    /// The container runs (a stopped one is not waited for).
    running: bool,
}

/// A host's files and container settings, ready to create.
#[derive(Debug, Clone)]
struct Plan {
    spec: String,
    /// workerd runs with `--experimental` (Worker Loaders, opngw ADR-0135 §1).
    experimental: bool,
    archive: Archive,
    serves: BTreeMap<String, u16>,
    fingerprints: BTreeMap<String, String>,
    memory: u64,
    cpu_millis: u32,
    /// Volume subdirectory with the tenant's sockets, if any isolate has bindings.
    sockets: Option<String>,
    /// Subdirectory of the `objects` volume of an object host (opngw ADR-0091).
    objects: Option<String>,
    /// A restore of the object host's Durable Objects, applied before it starts (opngw
    /// ADR-0092).
    restore: Option<crate::objects_backup::Restore>,
    /// Durable Object classes moved here from other applications, applied after `restore`
    /// (opngw ADR-0134 §2).
    imports: Vec<crate::objects_backup::Restore>,
    /// The directories of the object host's namespaces (their `uniqueKey`s), made by the runner
    /// before it starts (opngw ADR-0092 addendum).
    namespaces: Vec<String>,
}

/// Runs the runner's isolate hosts.
pub struct Hosts {
    pub settings: Settings,
    pub docker: Engine,
    pub publish: String,
    pub state_dir: PathBuf,
    pub auth: BTreeMap<String, Value>,
    pub control: RunnerClient<Channel>,
    pub token: Arc<RwLock<String>>,
    /// Image pulls in the background (shared with the container reconcile).
    pub pulls: crate::pulls::Pulls,
    health: HashMap<String, Health>,
    /// Secret values by workload id and revision.
    secrets: HashMap<String, (String, BTreeMap<String, String>)>,
    /// The isolates' identities (opngw ADR-0162 addendum 2026-12-08), given to each worker as
    /// text bindings; a renewal changes the host's configuration and starts a new generation.
    identities: crate::identity::Identities,
    /// Whether the last pass started a generation: it is listed, and probed, only in the next
    /// pass, which must come at the fast pace (a woken environment's cold start, ADR-0085).
    created: bool,
    /// Whether a previous generation waits for its drain (set by the last pass).
    draining: bool,
    /// SHA-256 of host archives by [`Archive::key`]: a large asset bundle is read once to
    /// fingerprint it, not on every pass.
    archive_sums: HashMap<String, String>,
    /// Groups whose isolates all sleep, and since when (this runner's pass that saw it first).
    asleep_since: HashMap<String, Instant>,
    /// Where restores of Durable Objects come from (opngw ADR-0092): the control plane's channel
    /// (for the backup bucket), the `objects` volume's lock, and where their outcomes go.
    backups: Option<(
        Channel,
        crate::objects_backup::Lock,
        Arc<crate::objects_backup::RestoreReports>,
    )>,
    /// Restores that failed, by id: when and why; tried again after [`RESTORE_RETRY`].
    restore_failed: HashMap<String, (Instant, String)>,
    /// Generations being created in the background, by group.
    creating: HashMap<String, Creating>,
    /// The last failed creation of each group: its spec, why and when.
    create_failed: HashMap<String, (String, String, Instant)>,
    /// The control plane's last answer: which addresses every gateway routes to (`None` while
    /// unknown).
    routed: Option<BTreeSet<String>>,
    /// Since when no gateway routes to a generation, by container id.
    unrouted_since: HashMap<String, Instant>,
    /// Hosts killed because they stopped answering, by container id, until they start again.
    stalled: HashSet<String>,
    /// The restarts of each group's current generation (opngw ADR-0086 addendum 2026-12-08):
    /// its spec and the latest restart, reported with its isolates until the spec changes.
    restarts: HashMap<String, (String, Restarted)>,
}

/// When a host last stopped while serving and was started again (or replaced), why, how often.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Restarted {
    /// Unix seconds.
    at: i64,
    /// `memory`, `heap`, `crashed` or `stalled`.
    reason: &'static str,
    count: u32,
}

/// Why a serving host stopped, as far as its state and output tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// Killed for its memory limit.
    Memory,
    /// workerd aborted because an isolate reached its V8 heap limit.
    Heap,
    /// Exited otherwise.
    Crashed,
}

/// A generation being created in the background.
struct Creating {
    spec: String,
    task: tokio::task::JoinHandle<Result<(), String>>,
}

impl std::fmt::Debug for Hosts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hosts")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl Hosts {
    #[must_use]
    pub fn new(
        settings: Settings,
        docker: Engine,
        publish: String,
        state_dir: PathBuf,
        auth: BTreeMap<String, Value>,
        control: RunnerClient<Channel>,
        token: Arc<RwLock<String>>,
    ) -> Self {
        Self {
            settings,
            docker,
            publish,
            state_dir,
            auth,
            control,
            token,
            pulls: crate::pulls::Pulls::default(),
            health: HashMap::new(),
            secrets: HashMap::new(),
            identities: crate::identity::Identities::default(),
            created: false,
            draining: false,
            archive_sums: HashMap::new(),
            asleep_since: HashMap::new(),
            backups: None,
            restore_failed: HashMap::new(),
            creating: HashMap::new(),
            stalled: HashSet::new(),
            restarts: HashMap::new(),
            create_failed: HashMap::new(),
            routed: None,
            unrouted_since: HashMap::new(),
        }
    }

    /// Takes the control plane's answer to a report: which addresses the gateways route to.
    pub fn routes_acknowledged(&mut self, ack: &crate::classhosts::ReportAck) {
        self.routed = ack
            .routes_known
            .then(|| ack.routed.iter().cloned().collect());
    }

    /// Whether a previous generation waits for the gateways to route away from it (the runner
    /// then reports every pass, for the answer).
    #[must_use]
    pub fn awaits_routes(&self) -> bool {
        self.draining
    }

    /// Restores Durable Objects from the runner's backup bucket before an object host starts
    /// (opngw ADR-0092) and reports each outcome to `reports`.
    #[must_use]
    pub fn with_backups(
        mut self,
        channel: Channel,
        lock: crate::objects_backup::Lock,
        reports: Arc<crate::objects_backup::RestoreReports>,
    ) -> Self {
        self.backups = Some((channel, lock, reports));
        self
    }

    /// Whether a generation waits for its first answer (the runner then passes faster).
    #[must_use]
    pub fn is_starting(&self) -> bool {
        starting(self.created, &self.health) || !self.creating.is_empty()
    }

    /// Whether the group's generation waits for its background creation: one in flight for
    /// this spec (its container may be listed, not started yet), or a failed one within
    /// [`CREATE_RETRY`] (its isolates are reported failed). A creation in flight for an older
    /// spec is given up; its container, if any, goes as an older one that never ran.
    fn creation_waits(
        &mut self,
        group: &str,
        plan: &Plan,
        missing: bool,
        failed: &mut BTreeMap<String, String>,
    ) -> bool {
        if let Some(creating) = self.creating.get(group) {
            if creating.spec == plan.spec {
                return true;
            }
            if let Some(creating) = self.creating.remove(group) {
                creating.task.abort();
                let _ = std::fs::remove_file(
                    self.state_dir
                        .join(format!(".isolates-{}.tar", creating.spec)),
                );
            }
        }
        if missing
            && let Some((spec, error, at)) = self.create_failed.get(group)
            && *spec == plan.spec
        {
            for workload in plan.serves.keys() {
                failed.entry(workload.clone()).or_insert(error.clone());
            }
            return at.elapsed() < CREATE_RETRY;
        }
        false
    }

    /// Takes the outcomes of the background creations that ended.
    async fn finished_creations(&mut self) {
        let ended: Vec<String> = self
            .creating
            .iter()
            .filter(|(_, c)| c.task.is_finished())
            .map(|(group, _)| group.clone())
            .collect();
        for group in ended {
            let Some(creating) = self.creating.remove(&group) else {
                continue;
            };
            match creating
                .task
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r)
            {
                Ok(()) => {
                    self.created = true;
                    self.create_failed.remove(&group);
                }
                Err(error) => {
                    tracing::warn!(group, %error, "isolate host not created");
                    self.create_failed
                        .insert(group, (creating.spec, error, Instant::now()));
                }
            }
        }
    }

    /// One pass: probe, plan, create and remove generations; the report entries of the isolate
    /// workloads and the errors.
    pub async fn reconcile(&mut self, desired: &[Desired]) -> (Vec<Container>, Vec<String>) {
        let mut errors = Vec::new();
        let listed = match self.docker.labeled(HOST).await {
            Ok(listed) => listed,
            Err(error) => return (Vec::new(), vec![error]),
        };
        let generations: Vec<Generation> = listed.iter().filter_map(generation).collect();
        self.created = false;
        self.probe(&generations).await;
        self.finished_creations().await;
        let mut failed: BTreeMap<String, String> = BTreeMap::new();
        let groups = self.groups(desired);
        let mut current: BTreeMap<String, String> = BTreeMap::new();
        let mut pending: BTreeSet<String> = BTreeSet::new();
        let mut stopped: BTreeSet<String> = BTreeSet::new();
        if !groups.is_empty()
            && let Err(error) = self.docker.ensure_isolated_network(NETWORK).await
        {
            errors.push(error);
        }
        self.asleep_since
            .retain(|name, _| groups.contains_key(name));
        for (name, members) in &groups {
            if self.cold(name, members, &generations) {
                continue;
            }
            let plan = match self.plan(members, &mut failed).await {
                Ok(Some(plan)) => plan,
                Ok(None) => continue,
                // A bundle image still being pulled: the group's generations stay as they are.
                Err(error) if crate::pulls::is_pulling(&error) => {
                    pending.insert(name.clone());
                    continue;
                }
                Err(error) => {
                    for d in members {
                        failed.entry(d.workload.id.clone()).or_insert(error.clone());
                    }
                    continue;
                }
            };
            current.insert(name.clone(), plan.spec.clone());
            let existing = generations
                .iter()
                .find(|g| g.group == *name && g.spec == plan.spec);
            if self.creation_waits(name, &plan, existing.is_none(), &mut failed) {
                continue;
            }
            if existing.is_none() && plan.objects.is_some() {
                self.stop_object_host(name, &generations, &mut stopped, &mut errors)
                    .await;
            }
            match existing {
                None => match self.create(name, &plan).await {
                    Ok(()) => {}
                    Err(error) => {
                        errors.push(format!("isolate host {name}: {error}"));
                        for workload in plan.serves.keys() {
                            failed.entry(workload.clone()).or_insert(error.clone());
                        }
                    }
                },
                Some(g) if g.state != "running" => {
                    self.stopped(name, g, &mut failed, &mut errors).await;
                }
                Some(g) if self.stalled(&g.id) => self.kill_stalled(name, g, &mut errors).await,
                Some(_) => {}
            }
        }
        self.track_routes(&generations, &current);
        for g in generations
            .iter()
            .filter(|g| !stopped.contains(&g.id) && !pending.contains(&g.group))
        {
            if self.retire(g, &generations, &current) {
                self.health.remove(&g.id);
                if let Err(error) = self.docker.remove(&g.id).await {
                    errors.push(error);
                }
            }
        }
        self.prune_prepared(&generations, &current);
        self.forget_restarts(&generations, &current);
        let report = self.report(desired, &generations, &current, &failed);
        let present: BTreeSet<&str> = generations.iter().map(|g| g.id.as_str()).collect();
        self.health.retain(|id, _| present.contains(id.as_str()));
        (report, errors)
    }

    /// The desired isolates by the host group they share.
    fn groups<'a>(&self, desired: &'a [Desired]) -> BTreeMap<String, Vec<&'a Desired>> {
        groups(self.settings.sharing, desired)
    }

    /// Stops every generation of an object host before its next one starts: workerd keeps one
    /// instance per object only inside one process (opngw ADR-0091).
    async fn stop_object_host(
        &mut self,
        name: &str,
        generations: &[Generation],
        stopped: &mut BTreeSet<String>,
        errors: &mut Vec<String>,
    ) {
        for g in generations.iter().filter(|g| g.group == name) {
            tracing::info!(
                group = name,
                "stopping the object host before its next generation"
            );
            self.health.remove(&g.id);
            stopped.insert(g.id.clone());
            if let Err(error) = self.docker.remove(&g.id).await {
                errors.push(error);
            }
        }
    }

    /// Whether a group stays without a host: all its isolates sleep, and it has no running host
    /// or they have slept for the host idle time. Its generations are then retired.
    fn cold(&mut self, name: &str, members: &[&Desired], generations: &[Generation]) -> bool {
        if !members.iter().all(|d| d.isolate.asleep) {
            self.asleep_since.remove(name);
            return false;
        }
        let since = *self
            .asleep_since
            .entry(name.to_owned())
            .or_insert_with(Instant::now);
        let running = generations
            .iter()
            .any(|g| g.group == name && g.state == "running");
        // Alarms of Durable Objects fire in the host, also while the environment sleeps: keep it
        // while one is due within the idle time, start it shortly before one (ADR-0091).
        if let Some(alarm) = self.next_alarm(members) {
            let until = alarm
                .duration_since(std::time::SystemTime::now())
                .unwrap_or(Duration::ZERO);
            let window = if running {
                self.settings.host_idle.max(ALARM_LEAD)
            } else {
                ALARM_LEAD
            };
            if until <= window {
                return false;
            }
        }
        if running && since.elapsed() >= self.settings.host_idle {
            tracing::info!(
                group = name,
                "every isolate of the host sleeps; stopping it"
            );
            return true;
        }
        !running
    }

    /// The earliest alarm of an object host's namespaces (workerd keeps them in each namespace's
    /// `metadata.sqlite`, table `_cf_ALARM`, in nanoseconds).
    fn next_alarm(&self, members: &[&Desired]) -> Option<std::time::SystemTime> {
        let objects = self.settings.objects.as_ref()?;
        let first = members.first()?;
        if workerd::described_objects(&first.workload.env).is_empty() {
            return None;
        }
        let dir = objects.local.join(objects_subdir(&first.workload));
        std::fs::read_dir(dir)
            .ok()?
            .filter_map(Result::ok)
            // Not what a restore replaced (`.opngw-replaced.<namespace>`).
            .filter(|entry| !entry.file_name().to_string_lossy().starts_with('.'))
            .filter_map(|entry| earliest_alarm(&entry.path().join("metadata.sqlite")))
            .min()
    }

    fn ready(&self, id: &str) -> bool {
        self.health.get(id).is_some_and(|h| h.ready_since.is_some())
    }

    fn stalled(&self, id: &str) -> bool {
        self.health.get(id).is_some_and(|h| {
            h.served
                && h.ready_since.is_none()
                && h.last_ok.is_some_and(|at| at.elapsed() >= WATCHDOG)
        })
    }

    /// Notes since when no gateway routes to each previous generation (one whose group runs
    /// another spec now) and whether one waits for that.
    fn track_routes(&mut self, generations: &[Generation], current: &BTreeMap<String, String>) {
        let previous: Vec<&Generation> = generations
            .iter()
            .filter(|g| g.state == "running" && current.get(&g.group).is_some_and(|s| *s != g.spec))
            .collect();
        self.draining = !previous.is_empty();
        self.unrouted_since
            .retain(|id, _| previous.iter().any(|g| g.id == *id));
        let Some(routed) = &self.routed else {
            return;
        };
        for g in previous {
            let addressed = g
                .serves
                .values()
                .any(|port| routed.contains(&format!("{}:{port}", self.publish)));
            if addressed {
                self.unrouted_since.remove(&g.id);
            } else {
                self.unrouted_since
                    .entry(g.id.clone())
                    .or_insert_with(Instant::now);
            }
        }
    }

    /// Whether a generation goes: its group has no isolates anymore, it is an older one that
    /// stopped, or the generation of the current spec is ready and no gateway has routed to this
    /// one for [`DRAIN`]. Without that confirmation it stays, at most [`MAX_DRAIN`] after its
    /// successor first answered (then it goes with a warning).
    fn retire(
        &self,
        g: &Generation,
        generations: &[Generation],
        current: &BTreeMap<String, String>,
    ) -> bool {
        let Some(spec) = current.get(&g.group) else {
            return true;
        };
        if *spec == g.spec {
            return false;
        }
        if g.state != "running" {
            return true;
        }
        generations.iter().any(|n| {
            if n.group != g.group || n.spec != *spec {
                return false;
            }
            let Some(h) = self.health.get(&n.id) else {
                return false;
            };
            let drained = h.ready_since.is_some()
                && self
                    .unrouted_since
                    .get(&g.id)
                    .is_some_and(|since| since.elapsed() >= DRAIN);
            if drained {
                return true;
            }
            // The safety net: running and first answered MAX_DRAIN ago (its health may flap on
            // a stalling disk, or the gateways' routes stay unconfirmed).
            let overdue = h.running && h.first_ok.is_some_and(|first| first.elapsed() >= MAX_DRAIN);
            if overdue {
                tracing::warn!(
                    event = "isolate_host_drain_unconfirmed",
                    group = g.group,
                    spec = g.spec,
                    "previous isolate host removed without the gateways' confirmation"
                );
            }
            overdue
        })
    }

    async fn probe(&mut self, generations: &[Generation]) {
        let now = Instant::now();
        for g in generations {
            let entry = self.health.entry(g.id.clone()).or_insert(Health {
                checked: now.checked_sub(PROBE).unwrap_or(now),
                ready_since: None,
                last_ok: None,
                first_ok: None,
                served: false,
                running: false,
            });
            let pace = if entry.served && entry.ready_since.is_some() {
                PROBE
            } else {
                PROBE_FAST
            };
            entry.running = g.state == "running";
            if !entry.running {
                entry.ready_since = None;
                continue;
            }
            if entry.checked.elapsed() < pace {
                continue;
            }
            let Some(port) = g.health else {
                continue;
            };
            let address = format!("{}:{port}", self.publish);
            let mut ok = crate::docker::probe(&address, "/", PROBE_TIMEOUT, None)
                .await
                .is_ok();
            // Ready once every isolate's socket accepts connections as well, not only the
            // health socket: the generation takes over all of them at once.
            for isolate in g.serves.values() {
                if !ok {
                    break;
                }
                let address = format!("{}:{isolate}", self.publish);
                ok = tokio::time::timeout(PROBE_TIMEOUT, tokio::net::TcpStream::connect(&address))
                    .await
                    .is_ok_and(|r| r.is_ok());
            }
            let entry = self.health.get_mut(&g.id).unwrap_or_else(|| unreachable!());
            entry.checked = Instant::now();
            if ok {
                entry.last_ok = Some(Instant::now());
                entry.first_ok.get_or_insert(Instant::now());
                entry.ready_since.get_or_insert(Instant::now());
                entry.served = true;
            } else {
                entry.ready_since = None;
            }
        }
    }

    /// The files and settings of a group's next generation; `None` when no isolate of the group
    /// can run (each one is in `failed`).
    #[allow(clippy::too_many_lines)] // one host's config, files and limits, in order
    async fn plan(
        &mut self,
        members: &[&Desired],
        failed: &mut BTreeMap<String, String>,
    ) -> Result<Option<Plan>, String> {
        let mut members: Vec<&Desired> = members.to_vec();
        members.sort_by(|a, b| a.workload.id.cmp(&b.workload.id));
        // An object host: its environment's Durable Object namespaces and where they are kept.
        let described = members
            .first()
            .map_or_else(Vec::new, |d| workerd::described_objects(&d.workload.env));
        let objects = if described.is_empty() {
            None
        } else if self.settings.objects.is_none() {
            for d in &members {
                failed.insert(
                    d.workload.id.clone(),
                    "this runner keeps no Durable Objects (--objects-volume)".into(),
                );
            }
            return Ok(None);
        } else {
            members.first().map(|d| objects_subdir(&d.workload))
        };
        let restore = objects.as_ref().and_then(|_| {
            members
                .iter()
                .find_map(|d| crate::objects_backup::requested(&d.workload.env))
        });
        let imports = if objects.is_some() {
            members
                .iter()
                .map(|d| crate::objects_backup::imports(&d.workload.env))
                .find(|i| !i.is_empty())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let namespaces: Vec<String> = match (&objects, members.first()) {
            (Some(_), Some(first)) => described
                .iter()
                .map(|o| {
                    o.unique_key.clone().unwrap_or_else(|| {
                        workerd::unique_key(
                            &first.workload.application,
                            &first.workload.environment,
                            &o.class_name,
                        )
                    })
                })
                .collect(),
            _ => Vec::new(),
        };
        let mut workers = Vec::new();
        let mut files: Vec<(String, PathBuf)> = Vec::new();
        let mut memory = BASE_MEMORY;
        let mut cpu_millis = 0u32;
        let mut tenants = BTreeSet::new();
        let mut fingerprints = BTreeMap::new();
        for d in &members {
            let w = &d.workload;
            let prepared = match self.prepare(d).await {
                Ok(prepared) => prepared,
                // The whole group waits for the image (its generations stay as they are).
                Err(error) if crate::pulls::is_pulling(&error) => return Err(error),
                Err(error) => {
                    failed.insert(w.id.clone(), error);
                    continue;
                }
            };
            let (modules, bundle, text, extras) = prepared;
            let mut runtime = workerd::Runtime::from_env(&w.env).with_secrets(&text);
            match runtime_extras(&extras, &mut runtime, &w.id) {
                Ok(assets) => files.extend(assets),
                Err(error) => {
                    failed.insert(w.id.clone(), error);
                    continue;
                }
            }
            let mut text = text;
            if let Some(identity) = self.identities.texts(&w.id) {
                text.extend(identity);
            }
            let (text, bindings) = workerd::Worker::environment(&w.env, text);
            if !bindings.is_empty() && self.settings.sockets.is_none() {
                failed.insert(
                    w.id.clone(),
                    "this runner has no bindings proxy for isolates".into(),
                );
                continue;
            }
            let index = u16::try_from(workers.len()).map_err(|_| "too many isolates")?;
            let dir = format!("w/{}", w.id);
            for (name, source) in bundle {
                files.push((format!("{dir}/{name}"), source));
            }
            memory += budget(w);
            cpu_millis = cpu_millis.saturating_add(w.cpu_millis.unwrap_or(DEFAULT_CPU_MILLIS));
            if !bindings.is_empty() {
                tenants.insert(w.tenant.clone());
            }
            let socket = match self.settings.sharing {
                Sharing::Tenant => format!("{}.sock", w.network),
                Sharing::Host => format!("{}/{}.sock", w.tenant, w.network),
            };
            fingerprints.insert(w.id.clone(), workerd::fingerprint(w, &d.isolate));
            workers.push(workerd::Worker {
                name: w.id.clone(),
                port: workerd::FIRST_PORT + index,
                dir,
                modules,
                isolate: d.isolate.clone(),
                text,
                bindings,
                network: w.network.clone(),
                socket,
                namespaces: described
                    .iter()
                    .filter(|o| o.component == w.component)
                    .map(|o| workerd::Namespace {
                        class_name: o.class_name.clone(),
                        unique_key: o.unique_key.clone().unwrap_or_else(|| {
                            workerd::unique_key(&w.application, &w.environment, &o.class_name)
                        }),
                    })
                    .collect(),
                objects: Vec::new(),
                runtime,
            });
        }
        if workers.is_empty() {
            return Ok(None);
        }
        // Every isolate of the environment binds every namespace whose class an isolate of
        // this generation defines (a failed one's namespaces are left out).
        let defined: Vec<workerd::ObjectBinding> = described
            .iter()
            .filter_map(|o| {
                let definer = members
                    .iter()
                    .find(|d| d.workload.component == o.component)
                    .filter(|d| workers.iter().any(|w| w.name == d.workload.id))?;
                Some(workerd::ObjectBinding {
                    name: o.name.clone(),
                    class_name: o.class_name.clone(),
                    service: definer.workload.id.clone(),
                })
            })
            .collect();
        for worker in &mut workers {
            worker.objects.clone_from(&defined);
        }
        let heap = heap_mib(
            members
                .iter()
                .filter(|d| workers.iter().any(|w| w.name == d.workload.id))
                .map(|d| &d.workload),
        );
        let host = workerd::Host {
            workers,
            objects: objects.is_some(),
            heap_mib: Some(heap),
        };
        let config = workerd::render(&host);
        let experimental = host.experimental();
        let archive = Archive {
            config,
            bindings: !tenants.is_empty(),
            files,
        };
        let archive_sum = self.archive_sum(&archive).await?;
        let sockets = match (self.settings.sharing, tenants.first()) {
            (_, None) => None,
            (Sharing::Tenant, Some(tenant)) => Some(tenant.clone()),
            (Sharing::Host, Some(_)) => Some(String::new()),
        };
        let serves = host
            .workers
            .iter()
            .map(|w| (w.name.clone(), w.port))
            .collect();
        let shape = json!({
            "image": self.settings.image,
            "memory": memory,
            "cpu": cpu_millis,
            "sockets": sockets,
            "objects": objects,
            "restore": restore.as_ref().map(|r| &r.id),
            "imports": imports.iter().map(|r| &r.id).collect::<Vec<_>>(),
            "archive": archive_sum,
            // A new version whose bundle is byte for byte the old one's (a rebuild) still gets
            // a generation of its own: the report names the version a generation runs.
            "fingerprints": fingerprints,
        });
        let spec = workerd::hex(
            ring::digest::digest(&ring::digest::SHA256, shape.to_string().as_bytes()).as_ref(),
        )[..16]
            .to_owned();
        Ok(Some(Plan {
            spec,
            experimental,
            archive,
            serves,
            fingerprints,
            memory,
            cpu_millis,
            sockets,
            objects,
            restore,
            imports,
            namespaces,
        }))
    }

    /// SHA-256 of `archive`'s bytes (part of the spec, so a host is recreated when they
    /// change): computed by streaming it once per [`Archive::key`] (bundle files sit under
    /// their image digest and never change), then remembered.
    async fn archive_sum(&mut self, archive: &Archive) -> Result<String, String> {
        let key = archive.key();
        if let Some(sum) = self.archive_sums.get(&key) {
            return Ok(sum.clone());
        }
        let content = archive.clone();
        let sum = tokio::task::spawn_blocking(move || {
            let sink = content.write(Sha256Writer(ring::digest::Context::new(
                &ring::digest::SHA256,
            )))?;
            Ok::<_, String>(workerd::hex(sink.0.finish().as_ref()))
        })
        .await
        .map_err(|e| e.to_string())??;
        if self.archive_sums.len() >= 256 {
            self.archive_sums.clear();
        }
        self.archive_sums.insert(key, sum.clone());
        Ok(sum)
    }

    /// Modules, files and secret values of one isolate.
    async fn prepare(
        &mut self,
        d: &Desired,
    ) -> Result<
        (
            Vec<workerd::Module>,
            Vec<(String, PathBuf)>,
            BTreeMap<String, String>,
            PathBuf,
        ),
        String,
    > {
        d.isolate.check()?;
        let dir = self.bundle(&d.workload.image).await?;
        let modules = workerd::modules(&dir, &d.isolate.main)?;
        let extras = self.extras(&d.workload.image).await?;
        let files = modules
            .iter()
            .map(|m| {
                let path = dir.join(&m.name);
                if path.is_file() {
                    Ok((m.name.clone(), path))
                } else {
                    Err(format!("bundle: {} is missing", m.name))
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let secrets = self.secret_values(&d.workload).await?;
        Ok((modules, files, secrets, extras))
    }

    /// `/opngw` of a Workers project's bundle image (opngw ADR-0122 §4): copied out once next to
    /// the bundle (`bundles/<digest>.opngw`, empty for images without it).
    async fn extras(&self, image: &str) -> Result<PathBuf, String> {
        let digest = pinned_digest(image)?;
        let dir = self
            .state_dir
            .join("bundles")
            .join(format!("{digest}.opngw"));
        if dir.is_dir() {
            return Ok(dir);
        }
        // `bundle` pulled the image already.
        match self
            .copy_out(
                image,
                "extras",
                "/opngw",
                &dir,
                (EXTRAS_FILES, EXTRAS_BYTES),
            )
            .await
        {
            Ok(()) => {}
            Err(error) if error.starts_with("too_large:") => return Err(error),
            // An image without /opngw (not built by the wrangler preset).
            Err(error) if error.starts_with(NO_PATH) => {
                std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            }
            Err(error) => return Err(format!("bundle /opngw: {error}")),
        }
        Ok(dir)
    }

    /// `path` of `image` copied onto disk at `dir` through a stopped container: the archive
    /// streams into a file next to it and is unpacked from there into `<dir>.partial`, renamed
    /// into place when complete. Memory stays bounded whatever the bundle's size (an asset
    /// bundle can hold 20 000 files and 512 MiB); `limits` (files, bytes) cap the disk use, an
    /// error starting with `too_large:` past them. A missing `path` fails with [`NO_PATH`].
    async fn copy_out(
        &self,
        image: &str,
        kind: &str,
        path: &str,
        dir: &std::path::Path,
        (max_files, max_bytes): (usize, u64),
    ) -> Result<(), String> {
        let digest = pinned_digest(image)?;
        let bundles = self.state_dir.join("bundles");
        std::fs::create_dir_all(&bundles).map_err(|e| e.to_string())?;
        // A container of this name left behind by an attempt that was cancelled between create
        // and remove would block every later one (409 Conflict). Created, never started: the
        // image may have no command at all.
        let name = format!("opngw-{kind}-{}", &digest[..16]);
        let _ = self.docker.remove(&name).await;
        let id = self
            .docker
            .create_config(&name, &bundle_config(image))
            .await?;
        let base = dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_owned();
        let archive = bundles.join(format!(".{base}.tar"));
        // The archive is a little larger than its files: a header per file, padding per block.
        let headroom = u64::try_from(max_files)
            .unwrap_or(u64::MAX)
            .saturating_mul(1024);
        let copied = self
            .docker
            .get_archive_to(
                &id,
                path,
                &archive,
                max_bytes.saturating_add(headroom).saturating_add(16 << 20),
            )
            .await;
        let _ = self.docker.remove(&id).await;
        if let Err(error) = copied {
            let _ = std::fs::remove_file(&archive);
            return Err(
                if error.contains("Could not find the file") || error.contains("404") {
                    format!("{NO_PATH}: {error}")
                } else {
                    error
                },
            );
        }
        let partial = bundles.join(format!(".{base}.partial"));
        let target = dir.to_owned();
        tokio::task::spawn_blocking(move || {
            let _ = std::fs::remove_dir_all(&partial);
            let result = std::fs::File::open(&archive)
                .map_err(|e| e.to_string())
                .and_then(|file| {
                    crate::tar::extract(
                        std::io::BufReader::new(file),
                        &partial,
                        max_files,
                        max_bytes,
                    )
                })
                .and_then(|()| std::fs::rename(&partial, &target).map_err(|e| e.to_string()));
            let _ = std::fs::remove_file(&archive);
            if result.is_err() {
                let _ = std::fs::remove_dir_all(&partial);
            }
            result
        })
        .await
        .map_err(|e| e.to_string())?
    }

    /// Signs missing and expiring identities of the isolates (opngw ADR-0162 addendum); before
    /// [`Self::reconcile`], which gives them to the workers.
    pub async fn refresh_identities(&mut self, desired: &[Desired]) {
        let assigned: BTreeSet<&str> = desired.iter().map(|d| d.workload.id.as_str()).collect();
        self.identities.retain(&assigned);
        let due = self.identities.due(desired.iter().map(|d| &d.workload));
        if !due.is_empty() {
            let token = self.token.read().await.clone();
            self.identities.sign(&mut self.control, &token, &due).await;
        }
    }

    async fn secret_values(&mut self, w: &Workload) -> Result<BTreeMap<String, String>, String> {
        if w.secrets.is_empty() {
            return Ok(BTreeMap::new());
        }
        if let Some((revision, values)) = self.secrets.get(&w.id)
            && *revision == w.secret_revision
        {
            return Ok(values.clone());
        }
        let request = crate::run::authorized(
            SecretsRequest {
                workload: w.id.clone(),
            },
            &self.token.read().await,
        )?;
        let values: BTreeMap<String, String> = self
            .control
            .clone()
            .secrets(request)
            .await
            .map_err(|status| format!("secrets: {}", status.message()))?
            .into_inner()
            .values
            .into_iter()
            .collect();
        self.secrets
            .insert(w.id.clone(), (w.secret_revision.clone(), values.clone()));
        Ok(values)
    }

    /// The bundle of an image: `/worker` copied out once into the state directory.
    async fn bundle(&self, image: &str) -> Result<PathBuf, String> {
        // `name@sha256:…` (assignments) or an image id `sha256:…`.
        let digest = pinned_digest(image)?;
        let dir = self.state_dir.join("bundles").join(&digest);
        if dir.is_dir() {
            return Ok(dir);
        }
        // A bundle whose preparation ended the runner (out of memory) before is not tried again
        // for a while: the runner keeps serving every other isolate (no crash loop) and reports
        // this one failed.
        if !self.docker.has_image(image).await? {
            let registry = repository(image)
                .split('/')
                .next()
                .unwrap_or_default()
                .to_owned();
            let auth = self.auth.get(&registry).map(|login| {
                json!({
                    "username": login["username"],
                    "password": login["password"],
                    "serveraddress": registry,
                })
            });
            self.pulls
                .ensure(&self.docker, image, auth, "isolate bundle")
                .await?;
        }
        let attempts = Attempts::new(&self.state_dir.join("bundles"), &digest);
        attempts.begin()?;
        let copied = self
            .copy_out(
                image,
                "bundle",
                "/worker",
                &dir,
                (workerd::MAX_FILES, workerd::MAX_BYTES),
            )
            .await
            .map_err(|e| {
                if e.starts_with(NO_PATH) {
                    format!("the bundle image has no /worker: {e}")
                } else {
                    e
                }
            });
        attempts.end();
        copied?;
        Ok(dir)
    }

    /// Prepares a group's next generation (its Durable Objects restored first) and creates and
    /// starts its container in the background ([`Self::finished_creations`] takes the outcome).
    async fn create(&mut self, group: &str, plan: &Plan) -> Result<(), String> {
        let image = self
            .settings
            .image
            .clone()
            .ok_or("this runner has no workerd image (--workerd-image)")?;
        if let (Some(subdir), Some(sockets)) = (&plan.sockets, &self.settings.sockets)
            && !subdir.is_empty()
        {
            std::fs::create_dir_all(sockets.local.join(subdir)).map_err(|e| e.to_string())?;
        }
        let objects = match (&plan.objects, &self.settings.objects) {
            (Some(subdir), Some(objects)) => Some((objects.local.join(subdir), subdir.as_str())),
            _ => None,
        };
        if let Some((dir, subdir)) = objects {
            objects_dir(&dir)?;
            if let Some(restore) = &plan.restore {
                self.restore_objects(&dir, subdir, restore).await?;
            }
            for import in &plan.imports {
                self.restore_objects(&dir, subdir, import).await?;
            }
            for namespace in &plan.namespaces {
                crate::objects_backup::namespace_dir(&dir.join(namespace))?;
            }
        }
        let mut config = host_config(
            group,
            plan,
            &image,
            &self.publish,
            (
                self.settings.sockets.as_ref(),
                self.settings.objects.as_ref(),
            ),
        );
        // The shared view of the internal resolver (opngw ADR-0118 addendum 2026-12-06).
        crate::internal_dns::configure_shared(&mut config);
        if let Some(specs) = &self.settings.specs
            && let Some(mounts) = config["HostConfig"]["Mounts"].as_array_mut()
        {
            // The prepared directory of this spec, read-only, as the configuration directory.
            mounts.push(json!({
                "Type": "volume",
                "Source": specs.volume,
                "Target": workerd::CONFIG_DIR,
                "ReadOnly": true,
                "VolumeOptions": { "Subpath": format!("{}/{}", specs.subpath, plan.spec) },
            }));
        }
        let build = HostBuild {
            docker: self.docker.clone(),
            image,
            name: format!("opngw-isolates-{}-{}", short(group), &plan.spec[..12]),
            config,
            archive: plan.archive.clone(),
            path: self.state_dir.join(format!(".isolates-{}.tar", plan.spec)),
            prepared: self
                .settings
                .specs
                .as_ref()
                .map(|specs| self.state_dir.join(&specs.subpath).join(&plan.spec)),
            group: group.to_owned(),
            spec: plan.spec.clone(),
            isolates: plan.serves.len(),
        };
        self.creating.insert(
            group.to_owned(),
            Creating {
                spec: plan.spec.clone(),
                task: tokio::spawn(build.run()),
            },
        );
        Ok(())
    }

    /// Puts a backup in place of an object host's Durable Objects, once per restore; the host's
    /// previous generation has stopped (opngw ADR-0092).
    async fn restore_objects(
        &mut self,
        dir: &std::path::Path,
        subdir: &str,
        restore: &crate::objects_backup::Restore,
    ) -> Result<(), String> {
        if !crate::objects_backup::pending(dir, restore) {
            return Ok(());
        }
        if let Some((at, error)) = self.restore_failed.get(&restore.id)
            && at.elapsed() < RESTORE_RETRY
        {
            return Err(error.clone());
        }
        let result = self.restore_now(dir, subdir, restore).await;
        match &result {
            Ok(_) => self.restore_failed.remove(&restore.id),
            Err(error) => self
                .restore_failed
                .insert(restore.id.clone(), (Instant::now(), error.clone())),
        };
        // The control plane learns the outcome at once: an applied restore is archived, a failed
        // one fails the deployment that carries it instead of letting it wait for its timeout.
        if let Some((_, _, reports)) = &self.backups {
            reports.push(crate::objects_backup::restore_report(
                subdir,
                &restore.id,
                result.clone(),
            ));
        }
        result.map(|_| ())
    }

    async fn restore_now(
        &self,
        dir: &std::path::Path,
        subdir: &str,
        restore: &crate::objects_backup::Restore,
    ) -> Result<usize, String> {
        let (channel, lock, _) = self
            .backups
            .as_ref()
            .ok_or("this runner restores no Durable Objects")?;
        let bucket = crate::pgbackup::target(channel, &self.token)
            .await
            .ok_or("restore of Durable Objects: the control plane gave no backup bucket")?;
        let _guard = lock.lock().await;
        let started = Instant::now();
        let files = crate::objects_backup::restore(
            bucket.as_ref(),
            (dir, &crate::objects_backup::prefix(subdir)),
            restore,
        )
        .await
        .map_err(|e| format!("restore of Durable Objects: {e}"))?;
        tracing::info!(
            environment = subdir,
            backup = restore.backup,
            files,
            ms = started.elapsed().as_millis(),
            "Durable Objects restored"
        );
        Ok(files)
    }

    /// A generation that stopped: one that served before (a crash, e.g. out of memory) is
    /// started again as it is, else replaced; one that never answered stays as the failure's
    /// evidence until the spec changes.
    async fn stopped(
        &mut self,
        group: &str,
        g: &Generation,
        failed: &mut BTreeMap<String, String>,
        errors: &mut Vec<String>,
    ) {
        if self.health.get(&g.id).is_some_and(|h| h.served) {
            let stalled = self.stalled.remove(&g.id);
            let (restarted, stop) = self.restart(group, g, stalled, errors).await;
            let reason = match (stalled, stop) {
                (true, _) => "stalled",
                // workerd's abort does not name the isolate: every isolate of the host is a
                // candidate (opngw ADR-0086 addendum 2026-12-08), the culprit when it is alone.
                (false, Stop::Heap) => "heap",
                (false, Stop::Memory) => "memory",
                (false, Stop::Crashed) => "crashed",
            };
            self.record_restart(group, &g.spec, reason);
            if !restarted {
                self.health.remove(&g.id);
                let _ = self.docker.remove(&g.id).await;
            }
        } else {
            let message = self.exit_message(&g.id).await;
            for workload in &g.members {
                failed.entry(workload.clone()).or_insert(message.clone());
            }
        }
    }

    /// Kills a host that stopped answering instead of removing it: the next pass starts it again
    /// in place (seconds) like any serving host that stopped.
    async fn kill_stalled(&mut self, name: &str, g: &Generation, errors: &mut Vec<String>) {
        tracing::warn!(
            event = "isolate_host_stalled",
            group = name,
            "isolate host stopped answering; restarting it"
        );
        errors.push(format!(
            "isolate host {name} stopped answering and was restarted"
        ));
        self.stalled.insert(g.id.clone());
        if self.docker.signal(&g.id, 9).await.is_err() {
            self.health.remove(&g.id);
            self.record_restart(name, &g.spec, "stalled");
            let _ = self.docker.kill_remove(&g.id).await;
        }
    }

    /// A new generation (another spec) starts without restarts; gone hosts are not stalled.
    fn forget_restarts(&mut self, generations: &[Generation], current: &BTreeMap<String, String>) {
        self.restarts
            .retain(|group, (spec, _)| current.get(group) == Some(&*spec));
        let present: BTreeSet<&str> = generations.iter().map(|g| g.id.as_str()).collect();
        self.stalled.retain(|id| present.contains(id.as_str()));
    }

    /// Counts a restart of a group's generation of `spec`; another spec starts counting anew.
    fn record_restart(&mut self, group: &str, spec: &str, reason: &'static str) {
        let at = time::OffsetDateTime::now_utc().unix_timestamp();
        let count = match self.restarts.get(group) {
            Some((s, r)) if s == spec => r.count.saturating_add(1),
            _ => 1,
        };
        self.restarts.insert(
            group.to_owned(),
            (spec.to_owned(), Restarted { at, reason, count }),
        );
    }

    /// Removes prepared host directories no generation, current spec or creation uses.
    fn prune_prepared(&self, generations: &[Generation], current: &BTreeMap<String, String>) {
        let Some(specs) = &self.settings.specs else {
            return;
        };
        let dir = self.state_dir.join(&specs.subpath);
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let used: BTreeSet<&str> = generations
            .iter()
            .map(|g| g.spec.as_str())
            .chain(current.values().map(String::as_str))
            .chain(self.creating.values().map(|c| c.spec.as_str()))
            .collect();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.starts_with('.') && !used.contains(name.as_str()) {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    /// Starts a generation that served and stopped again as it is (opngw ADR-0086 addendum
    /// 2026-12-08): its spec is the current one, which hashes the archive, the memory and the
    /// image reference, and its image is still the one the reference names locally, so nothing
    /// is packed or copied again and it answers within seconds instead of a rebuild's minute.
    /// An out-of-memory kill is never silent: `isolate_host_oom` (warning) names the group, the
    /// limit and the isolates, and the runner's report names it. A host killed because it
    /// stalled was reported then. Answers whether it started again (else: replace it, another
    /// image or the start failed) and why it stopped.
    async fn restart(
        &mut self,
        group: &str,
        g: &Generation,
        stalled: bool,
        errors: &mut Vec<String>,
    ) -> (bool, Stop) {
        let info = match self.docker.inspect(&g.id).await {
            Ok(info) => info,
            Err(error) => {
                tracing::warn!(group, %error, "stopped isolate host not inspected; replacing it");
                return (false, Stop::Crashed);
            }
        };
        let stop = self.stop_cause(&g.id, &info, stalled).await;
        let (heap, oom) = (stop == Stop::Heap, stop != Stop::Crashed);
        let exit_code = info["State"]["ExitCode"].as_i64();
        let limit_mib = info["HostConfig"]["Memory"].as_u64().map(|b| b >> 20);
        // In the runner's report too (its error), so the control plane shows it.
        if !stalled {
            errors.push(if heap {
                format!(
                    "isolate host {group} ran out of memory (an isolate reached its V8 heap \
                     limit) and was started again"
                )
            } else if oom {
                format!(
                    "isolate host {group} ran out of memory ({} MiB) and was started again",
                    limit_mib.unwrap_or_default()
                )
            } else {
                format!(
                    "isolate host {group} stopped (exit code {exit_code:?}) and was started again"
                )
            });
        }
        if oom {
            tracing::warn!(
                event = "isolate_host_oom",
                group,
                spec = %g.spec,
                cause = if heap { "v8_heap" } else { "memory_limit" },
                limit_mib,
                isolates = ?g.members,
                "isolate host ran out of memory and was killed"
            );
        } else if !stalled {
            tracing::warn!(
                event = "isolate_host_crashed",
                group,
                spec = %g.spec,
                exit_code,
                isolates = ?g.members,
                "isolate host stopped"
            );
        }
        let current = match &self.settings.image {
            Some(image) => self.docker.image_id(image).await.ok().flatten(),
            None => None,
        };
        if current.is_none() || info["Image"].as_str() != current.as_deref() {
            tracing::info!(
                group,
                "the stopped isolate host's image changed; replacing it"
            );
            return (false, stop);
        }
        let started = Instant::now();
        match self.docker.start(&g.id).await {
            Ok(()) => {
                // It has to answer again before it counts as ready, and the next passes come at
                // the fast pace so its isolates are reported (and routed) again within a second
                // of its first answer, not with the next regular report.
                self.health.remove(&g.id);
                self.created = true;
                tracing::info!(
                    event = "isolate_host_restarted",
                    group,
                    spec = %g.spec,
                    oom,
                    start_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "isolate host started again in place"
                );
                (true, stop)
            }
            Err(error) => {
                tracing::warn!(group, %error, "isolate host not started again; replacing it");
                (false, stop)
            }
        }
    }

    /// Why a host stopped: killed for its memory limit, aborted by workerd at an isolate's V8
    /// heap limit (out of memory too, not a crash; opngw ADR-0086 addendum 2026-12-08), or
    /// otherwise. A host killed because it stalled is neither.
    async fn stop_cause(&self, id: &str, info: &serde_json::Value, stalled: bool) -> Stop {
        if stalled {
            return Stop::Crashed;
        }
        if info["State"]["OOMKilled"].as_bool().unwrap_or(false) {
            return Stop::Memory;
        }
        // Only this run's output: a host started again keeps that of its earlier runs.
        let rfc3339 = |t: &str| {
            time::OffsetDateTime::parse(t, &time::format_description::well_known::Rfc3339).ok()
        };
        let started_at = info["State"]["StartedAt"].as_str().and_then(rfc3339);
        let heap = self.docker.logs(id, 40).await.is_ok_and(|lines| {
            let run: Vec<_> = lines
                .into_iter()
                .filter(|l| match (started_at, rfc3339(&l.time)) {
                    (Some(start), Some(at)) => at >= start,
                    _ => true,
                })
                .collect();
            v8_heap_exhausted(&run)
        });
        if heap { Stop::Heap } else { Stop::Crashed }
    }

    async fn exit_message(&self, id: &str) -> String {
        let lines = self.docker.logs(id, 5).await.unwrap_or_default();
        let last = lines
            .iter()
            .rev()
            .map(|l| l.text.trim().to_owned())
            .find(|t| !t.is_empty())
            .unwrap_or_default();
        format!(
            "the isolate host stopped: {}",
            last.chars().take(400).collect::<String>()
        )
    }

    /// One entry per isolate workload: the serving generation's address once ready, else its
    /// state.
    fn report(
        &self,
        desired: &[Desired],
        generations: &[Generation],
        current: &BTreeMap<String, String>,
        failed: &BTreeMap<String, String>,
    ) -> Vec<Container> {
        let mut out = Vec::with_capacity(desired.len());
        for d in desired {
            let w = &d.workload;
            let fingerprint = workerd::fingerprint(w, &d.isolate);
            let name = group(self.settings.sharing, w);
            let spec = current.get(&name);
            // The current generation once it answers, else an older ready one that has it.
            let serving = generations
                .iter()
                .filter(|g| g.group == name && g.serves.contains_key(&w.id) && self.ready(&g.id))
                .max_by_key(|g| Some(&g.spec) == spec);
            let restarted = self
                .restarts
                .get(&name)
                .filter(|(s, _)| Some(s) == spec)
                .map(|(_, r)| r);
            let entry = |state: &str, address: String, message: String| Container {
                workload: w.id.clone(),
                replica: 0,
                state: state.to_owned(),
                fingerprint: fingerprint.clone(),
                address,
                exit_code: None,
                message,
                restarted_at: restarted.map(|r| r.at),
                restart_reason: restarted.map_or_else(String::new, |r| r.reason.to_owned()),
                restarts: restarted.map_or(0, |r| r.count),
                isolate_host: name.clone(),
                restart_exit_code: None,
                heap_used_peak_bytes: 0,
                heap_limit_bytes: 0,
            };
            // The version a ready generation runs; an unchanged isolate keeps serving from it
            // while a generation with another tenant isolate's broken version fails.
            let served = serving.map(|g| {
                let version = g.fingerprints.get(&w.id).cloned().unwrap_or_default();
                (g.serves[&w.id], version)
            });
            let current = served.as_ref().is_some_and(|(_, v)| *v == fingerprint);
            if d.isolate.asleep && served.is_none() && !failed.contains_key(&w.id) {
                // Asleep without a host: nothing runs, as for a sleeping container.
                continue;
            }
            if let Some(message) = failed.get(&w.id).filter(|_| !current) {
                out.push(entry(
                    "failed",
                    String::new(),
                    message.chars().take(512).collect(),
                ));
                // The previous version keeps serving from its generation: a second entry, so
                // its address stays routed while the deployment is judged by the new version.
                if let Some((port, version)) = served {
                    out.push(Container {
                        replica: 1,
                        fingerprint: version,
                        ..entry("healthy", format!("{}:{port}", self.publish), String::new())
                    });
                }
            } else if let Some((port, version)) = served {
                out.push(Container {
                    fingerprint: version,
                    ..entry("healthy", format!("{}:{port}", self.publish), String::new())
                });
            } else {
                out.push(entry("starting", String::new(), String::new()));
            }
        }
        out
    }
}

/// The log lines of an isolate workload from the hosts that serve it (opngw ADR-0086).
pub async fn logs(
    docker: &Engine,
    workload: &str,
    tail: u32,
) -> Result<Vec<opngw_proto::runner::LogLine>, String> {
    let mut lines = Vec::new();
    for host in docker.labeled(HOST).await? {
        let serves: BTreeMap<String, u16> = host
            .labels
            .get(SERVES)
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        if !serves.contains_key(workload) {
            continue;
        }
        // The host's log holds every isolate's lines (and workerd's own): read more.
        for entry in docker
            .logs(&host.id, tail.saturating_mul(4).min(4000))
            .await?
        {
            if let Some((error, text)) = workerd::log_line(&entry.text, workload) {
                lines.push(opngw_proto::runner::LogLine {
                    replica: 0,
                    stream: if error { "stderr" } else { "stdout" }.to_owned(),
                    time: entry.time,
                    text,
                });
            }
        }
    }
    let skip = lines
        .len()
        .saturating_sub(usize::try_from(tail).unwrap_or(usize::MAX));
    Ok(lines.split_off(skip))
}

/// The first 12 characters of a group (a tenant id), for container names.
/// A generation's container to create and start, apart from the runner's pass.
struct HostBuild {
    docker: Engine,
    image: String,
    name: String,
    config: Value,
    archive: Archive,
    /// Where the archive is written before it is copied into the container.
    path: PathBuf,
    /// The prepared directory the host mounts instead (`None`: copy the archive).
    prepared: Option<PathBuf>,
    group: String,
    spec: String,
    isolates: usize,
}

impl HostBuild {
    async fn run(self) -> Result<(), String> {
        let Self {
            docker,
            image,
            name,
            config,
            archive,
            path,
            prepared,
            group,
            spec,
            isolates,
        } = self;
        if !docker.has_image(&image).await? {
            tracing::info!(image, "pulling workerd");
            docker.pull(&image, None).await?;
        }
        if let Some(dir) = prepared {
            // Once per spec: a rebuild of the same spec (after a crash or a stall) finds it.
            tokio::task::spawn_blocking(move || archive.prepare(&dir))
                .await
                .map_err(|e| e.to_string())??;
            let id = docker.create_config(&name, &config).await?;
            if let Err(error) = docker.start(&id).await {
                let _ = docker.remove(&id).await;
                return Err(error);
            }
            tracing::info!(group, spec, isolates, "isolate host started");
            return Ok(());
        }
        let id = docker.create_config(&name, &config).await?;
        let written = {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                let file = std::fs::File::create(&path).map_err(|e| e.to_string())?;
                let mut out = archive.write(std::io::BufWriter::new(file))?;
                std::io::Write::flush(&mut out).map_err(|e| e.to_string())
            })
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r)
        };
        if let Err(error) = written {
            let _ = std::fs::remove_file(&path);
            let _ = docker.remove(&id).await;
            return Err(error);
        }
        let copied = docker.put_archive(&id, "/etc", &path).await;
        let _ = std::fs::remove_file(&path);
        if let Err(error) = copied {
            let _ = docker.remove(&id).await;
            return Err(error);
        }
        if let Err(error) = docker.start(&id).await {
            let _ = docker.remove(&id).await;
            return Err(error);
        }
        tracing::info!(group, spec, isolates, "isolate host started");
        Ok(())
    }
}

/// A group for a container name: 12 characters of its tenant (or object host), then the class.
fn short(group: &str) -> String {
    let (base, class) = group.split_once('~').unwrap_or((group, ""));
    let mut short: String = base
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(12)
        .collect();
    if !class.is_empty() {
        short.push('c');
        short.push_str(class);
    }
    short
}

/// The container of a generation: workerd as nobody without capabilities, its own network,
/// limits for the sum of its isolates, the sockets of its tenant read-only.
/// A container that never runs, to copy a bundle out of its image.
pub(crate) fn bundle_config(image: &str) -> Value {
    json!({
        "Image": image,
        "Entrypoint": ["/opngw-never-runs"],
        "Labels": { "com.opngw.bundle": "true" },
        "NetworkDisabled": true,
    })
}

fn host_config(
    group: &str,
    plan: &Plan,
    image: &str,
    publish: &str,
    (sockets, objects): (Option<&Sockets>, Option<&Objects>),
) -> Value {
    let mut ports: Vec<u16> = plan.serves.values().copied().collect();
    ports.push(workerd::HEALTH_PORT);
    let exposed: serde_json::Map<String, Value> = ports
        .iter()
        .map(|p| (format!("{p}/tcp"), json!({})))
        .collect();
    let bindings: serde_json::Map<String, Value> = ports
        .iter()
        .map(|p| {
            (
                format!("{p}/tcp"),
                json!([{ "HostIp": publish, "HostPort": "" }]),
            )
        })
        .collect();
    let mut mounts = Vec::new();
    if let (Some(subdir), Some(sockets)) = (&plan.sockets, sockets) {
        let path = [sockets.subdir.as_str(), subdir.as_str()]
            .iter()
            .filter(|p| !p.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join("/");
        let mut mount = json!({
            "Type": "volume",
            "Source": sockets.volume,
            "Target": workerd::SOCKETS_DIR,
            "ReadOnly": true,
        });
        if !path.is_empty() {
            mount["VolumeOptions"] = json!({ "Subpath": path });
        }
        mounts.push(mount);
    }
    if let (Some(subdir), Some(objects)) = (&plan.objects, objects) {
        // The environment's Durable Objects, read-write, mounted into this host only.
        mounts.push(json!({
            "Type": "volume",
            "Source": objects.volume,
            "Target": workerd::OBJECTS_DIR,
            "ReadOnly": false,
            "VolumeOptions": { "Subpath": subdir },
        }));
    }
    let serves = serde_json::to_string(&plan.serves).unwrap_or_default();
    json!({
        "Image": image,
        "Entrypoint": ["/usr/local/bin/workerd"],
        "Cmd": if plan.experimental {
            json!(["serve", "--experimental", format!("{}/config.capnp", workerd::CONFIG_DIR)])
        } else {
            json!(["serve", format!("{}/config.capnp", workerd::CONFIG_DIR)])
        },
        "User": "65534:65534",
        "WorkingDir": "/",
        "Labels": {
            HOST: "true",
            GROUP: group,
            SPEC: plan.spec,
            SERVES: serves,
            FINGERPRINTS: serde_json::to_string(&plan.fingerprints).unwrap_or_default(),
        },
        "ExposedPorts": exposed,
        "HostConfig": {
            "PortBindings": bindings,
            "NetworkMode": NETWORK,
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "PidsLimit": PIDS_LIMIT,
            "Memory": plan.memory,
            "MemorySwap": plan.memory,
            "NanoCpus": u64::from(plan.cpu_millis) * 1_000_000,
            "Tmpfs": { "/tmp": "size=16m,mode=1777" },
            "Mounts": mounts,
            "RestartPolicy": { "Name": "no" },
            "LogConfig": { "Type": "json-file", "Config": { "max-size": "10m", "max-file": "3" } },
        },
    })
}

/// Creates an object host's directory for workerd, which runs as nobody and writes the objects'
/// files itself: owned by nobody, or (a runner without `CAP_CHOWN`, as in the Compose file)
/// writable for everyone — only the environment's object host mounts it.
fn objects_dir(dir: &std::path::Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    if std::os::unix::fs::chown(dir, Some(WORKERD_USER), Some(WORKERD_USER)).is_err() {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o777))
            .map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    Ok(())
}

/// The earliest alarm in a namespace's `metadata.sqlite`, read-only; `None` without one.
///
/// workerd deletes `-wal` and `-shm` when it closes the database (its host stopped); a read-only
/// connection would have to create them then, which the runner may not (a directory of workerd's
/// user, or one it guards, opngw ADR-0092), so a closed file is read as immutable (it changes
/// only after workerd opened it).
pub(crate) fn earliest_alarm(path: &std::path::Path) -> Option<std::time::SystemTime> {
    use rusqlite::OpenFlags;
    if !path.is_file() {
        return None;
    }
    let with = |suffix: &str| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        std::path::PathBuf::from(name).exists()
    };
    let connection = if with("-wal") || with("-shm") {
        crate::objects_backup::read_only(path)
    } else {
        rusqlite::Connection::open_with_flags(
            crate::objects_backup::uri(path, "immutable=1"),
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_URI,
        )
    }
    .ok()?;
    let nanos: Option<i64> = connection
        .query_row("SELECT MIN(scheduled_time) FROM _cf_ALARM", [], |row| {
            row.get(0)
        })
        .ok()?;
    let nanos = u64::try_from(nanos?).ok()?;
    std::time::UNIX_EPOCH.checked_add(Duration::from_nanos(nanos))
}

/// Whether the runner passes at the fast pace for isolate hosts: right after it started a
/// generation, and while a running generation has not answered yet.
fn starting(created: bool, health: &HashMap<String, Health>) -> bool {
    created || health.values().any(|h| h.running && !h.served)
}

/// Most files and bytes of a bundle image's `/opngw` (assets: Cloudflare's 20 000 files).
const EXTRAS_FILES: usize = 20_100;
const EXTRAS_BYTES: u64 = 512 << 20;

/// Reads `/opngw` of a bundle (opngw ADR-0122 §5) into the isolate's runtime: the assets
/// manifest, D1 migrations and a Next.js cache to populate; returns the asset files for the
/// host's archive under `a/<worker>` and the populate values under `p/<worker>` (where they are
/// on disk: the archive streams them, they are never all in memory).
fn runtime_extras(
    dir: &std::path::Path,
    runtime: &mut workerd::Runtime,
    worker: &str,
) -> Result<Vec<(String, PathBuf)>, String> {
    let prefix = format!("a/{worker}");
    let read_json = |name: &str| -> Result<Option<serde_json::Value>, String> {
        match std::fs::read(dir.join(name)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("bundle /opngw/{name}: {e}")),
            Err(_) => Ok(None),
        }
    };
    runtime.d1 = read_json("d1.json")?;
    runtime.assets = read_json("assets.json")?;
    runtime.populate = read_json("populate.json")?;
    let mut files = populate_files(dir, runtime.populate.as_ref(), worker)?;
    let Some(assets) = &runtime.assets else {
        return Ok(files);
    };
    let listed = assets
        .get("files")
        .and_then(serde_json::Value::as_object)
        .ok_or("bundle /opngw/assets.json lists no files")?;
    for path in listed.keys() {
        let relative = path.trim_start_matches('/');
        if relative.is_empty()
            || relative
                .split('/')
                .any(|p| p.is_empty() || p == "." || p == "..")
        {
            return Err(format!("asset {path:?} has an unusable path"));
        }
        let source = dir.join("assets").join(relative);
        if !source.is_file() {
            return Err(format!("asset {path}: not in the bundle"));
        }
        files.push((format!("{prefix}/{relative}"), source));
    }
    Ok(files)
}

/// The value files of a Next.js cache to populate (`/opngw/populate/<n>`, named by
/// `/opngw/populate.json`) for the host's archive under `p/<worker>`.
fn populate_files(
    dir: &std::path::Path,
    populate: Option<&serde_json::Value>,
    worker: &str,
) -> Result<Vec<(String, PathBuf)>, String> {
    let mut files = Vec::new();
    let Some(populate) = populate else {
        return Ok(files);
    };
    for store in ["kv", "r2"] {
        let entries = populate
            .get(store)
            .and_then(|s| s.get("entries"))
            .and_then(serde_json::Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        for entry in entries {
            let file = entry
                .get("file")
                .and_then(serde_json::Value::as_str)
                .filter(|f| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()))
                .ok_or("bundle /opngw/populate.json names an unusable file")?;
            let source = dir.join("populate").join(file);
            if !source.is_file() {
                return Err(format!("populate value {file}: not in the bundle"));
            }
            files.push((format!("p/{worker}/{file}"), source));
        }
    }
    Ok(files)
}

/// The files of an isolate host (`/etc/opngw-workerd`): its configuration, the bindings shims
/// when an isolate has bindings, and bundle and asset files by where they are on disk.
#[derive(Debug, Clone, Default)]
struct Archive {
    config: String,
    bindings: bool,
    files: Vec<(String, PathBuf)>,
}

impl Archive {
    /// Writes the tar archive, streaming each file from disk.
    fn write<W: std::io::Write>(&self, out: W) -> Result<W, String> {
        let mut writer = crate::tar::Writer::new(out);
        writer.directory("opngw-workerd/")?;
        writer.bytes("opngw-workerd/config.capnp", self.config.as_bytes())?;
        if self.bindings {
            writer.bytes(
                &format!("opngw-workerd/{}", workerd::BINDINGS_FILE),
                workerd::BINDINGS_JS.as_bytes(),
            )?;
            writer.bytes(
                &format!("opngw-workerd/{}", workerd::CLOUDFLARE_FILE),
                workerd::CLOUDFLARE_JS.as_bytes(),
            )?;
        }
        let mut dirs = BTreeSet::new();
        for (path, _) in &self.files {
            let mut prefix = String::new();
            let parts: Vec<&str> = path.split('/').collect();
            for part in &parts[..parts.len().saturating_sub(1)] {
                prefix = if prefix.is_empty() {
                    (*part).to_owned()
                } else {
                    format!("{prefix}/{part}")
                };
                if dirs.insert(prefix.clone()) {
                    writer.directory(&format!("opngw-workerd/{prefix}/"))?;
                }
            }
        }
        for (path, source) in &self.files {
            writer.file(&format!("opngw-workerd/{path}"), source)?;
        }
        writer.finish()
    }

    /// Lays the archive out as a directory at `dir` (the host's configuration directory),
    /// unless a complete one is there: files hard-linked from their sources (copied where that
    /// fails), readable by workerd. Built beside it and renamed into place, so a host never
    /// mounts half a directory.
    fn prepare(&self, dir: &std::path::Path) -> Result<(), String> {
        if dir.join(PREPARED).is_file() {
            return Ok(());
        }
        let parent = dir.parent().ok_or("no parent directory")?;
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        let name = dir
            .file_name()
            .ok_or("no directory name")?
            .to_string_lossy();
        let building = parent.join(format!(".{name}.building"));
        let _ = std::fs::remove_dir_all(&building);
        let result = (|| {
            let write = |path: &str, bytes: &[u8]| -> Result<(), String> {
                let target = building.join(path);
                std::fs::write(&target, bytes).map_err(|e| format!("{path}: {e}"))?;
                readable(&target, 0o644)
            };
            std::fs::create_dir_all(&building).map_err(|e| e.to_string())?;
            readable(&building, 0o755)?;
            write("config.capnp", self.config.as_bytes())?;
            if self.bindings {
                write(workerd::BINDINGS_FILE, workerd::BINDINGS_JS.as_bytes())?;
                write(workerd::CLOUDFLARE_FILE, workerd::CLOUDFLARE_JS.as_bytes())?;
            }
            for (path, source) in &self.files {
                let target = building.join(path);
                if let Some(up) = target.parent() {
                    std::fs::create_dir_all(up).map_err(|e| e.to_string())?;
                    let mut at = up;
                    while at != building.as_path() {
                        readable(at, 0o755)?;
                        at = at.parent().ok_or("outside the directory")?;
                    }
                }
                if std::fs::hard_link(source, &target).is_err() {
                    std::fs::copy(source, &target).map_err(|e| format!("{path}: {e}"))?;
                }
                readable(&target, 0o644)?;
            }
            std::fs::write(building.join(PREPARED), b"").map_err(|e| e.to_string())?;
            let _ = std::fs::remove_dir_all(dir);
            std::fs::rename(&building, dir).map_err(|e| e.to_string())
        })();
        if result.is_err() {
            let _ = std::fs::remove_dir_all(&building);
        }
        result
    }

    /// What the archive's bytes follow from: the configuration, the shims and which file goes
    /// where (the sources are content-addressed by image digest).
    fn key(&self) -> String {
        let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
        ctx.update(self.config.as_bytes());
        ctx.update(&[0, u8::from(self.bindings)]);
        for (path, source) in &self.files {
            ctx.update(path.as_bytes());
            ctx.update(&[0]);
            ctx.update(source.as_os_str().as_encoded_bytes());
            ctx.update(&[0]);
        }
        workerd::hex(ctx.finish().as_ref())
    }
}

/// A writer that only hashes.
struct Sha256Writer(ring::digest::Context);

impl std::io::Write for Sha256Writer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The start of the error of [`Hosts::copy_out`] for a path the image lacks.
const NO_PATH: &str = "not in the image";

/// The digest of an image pinned by digest (`name@sha256:…` or an image id `sha256:…`).
fn pinned_digest(image: &str) -> Result<String, String> {
    image
        .rsplit_once("sha256:")
        .map(|(_, d)| d.to_owned())
        .filter(|d| d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| "the bundle image is not pinned by digest".to_owned())
}

/// Preparations of a bundle that ended without an outcome (the runner stopped, e.g. killed out
/// of memory): `bundles/.<digest>.attempts` counts them; it is removed when one finishes.
struct Attempts(PathBuf);

/// Unfinished preparations after which a bundle is refused, and for how long.
const MAX_ATTEMPTS: u32 = 3;
const ATTEMPTS_BACKOFF: Duration = Duration::from_hours(1);

impl Attempts {
    fn new(bundles: &std::path::Path, digest: &str) -> Self {
        Self(bundles.join(format!(".{digest}.attempts")))
    }

    /// Counts one more attempt, or refuses one after [`MAX_ATTEMPTS`] unfinished ones within
    /// [`ATTEMPTS_BACKOFF`].
    fn begin(&self) -> Result<(), String> {
        let recent = std::fs::metadata(&self.0)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|at| at.elapsed().ok())
            .is_some_and(|age| age < ATTEMPTS_BACKOFF);
        let count = if recent {
            std::fs::read_to_string(&self.0)
                .ok()
                .and_then(|t| t.trim().parse::<u32>().ok())
                .unwrap_or(0)
        } else {
            0
        };
        if count >= MAX_ATTEMPTS {
            return Err(format!(
                "too_large: preparing this bundle stopped the runner {count} times (out of \
                 memory?); not tried again for an hour"
            ));
        }
        if let Some(parent) = self.0.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::write(&self.0, (count + 1).to_string()).map_err(|e| e.to_string())
    }

    /// The attempt ended with an outcome (success or an error the runner reports).
    fn end(&self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Whether workerd's last output says an isolate reached its V8 heap limit (it then aborts the
/// whole process: `V8 fatal error; location = Reached heap limit` or `Ineffective mark-compacts
/// near heap limit`, `JavaScript heap out of memory`).
fn v8_heap_exhausted(lines: &[crate::docker::LogEntry]) -> bool {
    lines.iter().any(|l| {
        l.text.contains("V8 fatal error")
            && (l.text.contains("heap out of memory") || l.text.contains("heap limit"))
    })
}

#[cfg(test)]
mod tests;
