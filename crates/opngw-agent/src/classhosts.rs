//! Class hosts (opngw ADR-0121 §2): the Durable Object classes of a container component run in
//! one more container of the component's image, `OPNGW_OBJECT_HOST=1`, as user 65534 with its
//! environment's directory of the `objects` volume. One per environment and component, never
//! two at once: a new version stops the old one before it starts. The bindings proxy delivers the
//! objects' events to it (`bindings_rpc::objects`), so the runner tells the proxy where it is, and
//! the control plane how it is doing (`RunnerReport.object_hosts`).
//!
//! While its environment sleeps (opngw ADR-0085) the component's workload stays assigned,
//! `asleep`: no replica runs, and the class host runs only while it is needed. It stops after
//! the idle time without activity (the environment fell asleep, it started, the proxy delivered
//! an event) and starts again before an alarm of its objects is due or when the proxy asks for
//! it (an event for one of its objects, over a datagram socket in the proxy's directory), as
//! workerd's object hosts do (opngw ADR-0121 §2).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use opngw_core::workload::{Workload, repository};
use opngw_proto::runner::SecretsRequest;
use opngw_proto::runner::runner_client::RunnerClient;
use serde_json::{Value, json};
use tokio::sync::{RwLock, watch};
use tonic::transport::Channel;

use crate::bindings::ObjectHost;
use crate::engine::Engine;
use crate::run::authorized;

/// Label of every class host container.
pub const LABEL: &str = "com.opngw.class-host";
const WORKLOAD: &str = "com.opngw.class-host.workload";
const FINGERPRINT: &str = "com.opngw.class-host.fingerprint";
/// Where a class host keeps its objects (the SDK's default).
pub const OBJECTS_DIR: &str = "/var/lib/opngw-objects";
/// User and group of a class host, as of workerd (opngw ADR-0092's guarded directories).
const USER: u32 = 65534;
/// A class host that did not register its classes is asked again this often.
const PROBE: Duration = Duration::from_millis(500);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// A failed restore is tried again after this (as in workerd's object hosts).
const RESTORE_RETRY: Duration = Duration::from_mins(1);
/// A stopped class host of a sleeping environment starts this long before an alarm is due: the
/// cold start of its runtime and a pass of the runner (opngw ADR-0121 §8).
const ALARM_LEAD: Duration = Duration::from_secs(15);
/// A class host of a sleeping environment runs at least this long after it started or was asked
/// for, whatever the idle time.
const MIN_AWAKE: Duration = Duration::from_secs(10);
/// The runner passes at its fast pace while a class host started this recently and has not
/// registered its classes.
const STARTUP: Duration = Duration::from_mins(1);
/// The socket in the bindings proxy's directory on which it asks for class hosts.
pub(crate) const WAKE_SOCKET: &str = "object-wake.sock";
/// The proxy tells the runner of events for a running class host of a sleeping environment at
/// most this often (each one is activity that keeps it).
const ACTIVITY_EVERY: Duration = Duration::from_secs(5);

/// The class hosts' addresses in their environments' networks, by `<application>/<environment>`;
/// the bindings sync writes them for the proxy.
pub static ADDRESSES: LazyLock<watch::Sender<BTreeMap<String, Vec<ObjectHost>>>> =
    LazyLock::new(|| watch::channel(BTreeMap::new()).0);

/// The environments' own PostgreSQL instances (opngw ADR-0068) in their networks, by
/// `<application>/<environment>`: the proxy passes an isolate's PostgreSQL connection for such a
/// database straight to it, unpooled like a container's (opngw ADR-0121 §11).
pub static INSTANCES: LazyLock<
    watch::Sender<BTreeMap<String, Vec<crate::bindings::PostgresInstance>>>,
> = LazyLock::new(|| watch::channel(BTreeMap::new()).0);

/// The proxy's directory (its configuration file's), set once when it starts.
static PROXY_DIR: OnceLock<PathBuf> = OnceLock::new();
/// The proxy's last activity datagram per class host, `<application>/<environment>/<component>`.
static TOLD: LazyLock<Mutex<HashMap<String, Instant>>> = LazyLock::new(Default::default);
/// The runner's side: the proxy's requests not taken by a pass yet, and when they came.
static WAKES: LazyLock<Mutex<HashMap<String, Instant>>> = LazyLock::new(Default::default);
/// Notified when the proxy asks for a class host: the runner passes at once.
pub static WOKEN: LazyLock<tokio::sync::Notify> = LazyLock::new(tokio::sync::Notify::new);

/// Remembers the proxy's directory (the configuration file's).
pub(crate) fn set_dir(dir: &Path) {
    let _ = PROXY_DIR.set(dir.to_path_buf());
}

/// The proxy's side: an event for an object of `component`'s class host in `environment`
/// (`<application>/<environment>`), whose environment sleeps. A stopped host (`running` false) is
/// asked for every time; a running one's activity at most every [`ACTIVITY_EVERY`]. Never
/// blocks and never fails: a lost datagram costs the event (it waits, then fails) or an early
/// stop, never data.
pub(crate) fn wake(environment: &str, component: &str, running: bool) {
    let Some(dir) = PROXY_DIR.get() else {
        return;
    };
    let key = format!("{environment}/{component}");
    if running {
        let mut told = TOLD
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if told
            .get(&key)
            .is_some_and(|at| at.elapsed() < ACTIVITY_EVERY)
        {
            return;
        }
        told.insert(key, Instant::now());
    }
    let datagram = json!({ "environment": environment, "component": component }).to_string();
    if let Ok(socket) = std::os::unix::net::UnixDatagram::unbound() {
        let _ = socket.set_nonblocking(true);
        let _ = socket.send_to(datagram.as_bytes(), dir.join(WAKE_SOCKET));
    }
}

/// `<application>/<environment>/<component>` of a datagram of [`wake`].
fn wake_key(datagram: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(datagram).ok()?;
    let (application, environment) = value["environment"].as_str()?.split_once('/')?;
    let component = value["component"].as_str()?;
    [application, environment, component]
        .iter()
        .all(|part| !part.is_empty() && !part.contains('/'))
        .then(|| format!("{application}/{environment}/{component}"))
}

/// The runner's side: takes the proxy's requests on `<dir>/object-wake.sock` for the next pass
/// and wakes the runner; runs until the process ends.
pub async fn receive_wakes(dir: PathBuf) {
    let path = dir.join(WAKE_SOCKET);
    let _ = std::fs::remove_file(&path);
    let socket = match tokio::net::UnixDatagram::bind(&path) {
        Ok(socket) => socket,
        Err(error) => {
            tracing::warn!(socket = %path.display(), %error, "class hosts of sleeping environments start only for alarms");
            return;
        }
    };
    let mut buffer = vec![0u8; 1024];
    loop {
        let Ok(n) = socket.recv(&mut buffer).await else {
            continue;
        };
        if let Some(key) = wake_key(&buffer[..n]) {
            WAKES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(key, Instant::now());
            WOKEN.notify_one();
        }
    }
}

/// The requests that came since the last pass.
fn take_wakes() -> HashMap<String, Instant> {
    std::mem::take(
        &mut *WAKES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    )
}

/// Strips `asleep` from the container workloads of an assignment's JSON (the pinned
/// `opngw-core` does not know it on containers): the ids of those that sleep, whose class hosts
/// run only while needed (opngw ADR-0121 §2). Isolates keep theirs for
/// [`crate::workerd::split_assignment`].
///
/// # Errors
///
/// The JSON is not an assignment, or an `asleep` is not a boolean.
pub fn split_asleep(bytes: &[u8]) -> Result<(Vec<u8>, BTreeSet<String>), String> {
    let mut value: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let mut asleep = BTreeSet::new();
    let mut changed = false;
    if let Some(workloads) = value.get_mut("workloads").and_then(Value::as_array_mut) {
        for workload in workloads {
            let Some(object) = workload.as_object_mut() else {
                continue;
            };
            if object.contains_key("isolate") {
                continue;
            }
            let Some(flag) = object.remove("asleep") else {
                continue;
            };
            changed = true;
            let id = object
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            match flag {
                Value::Bool(true) => {
                    asleep.insert(id);
                }
                Value::Bool(false) => {}
                _ => return Err(format!("workload {id}: asleep is not a boolean")),
            }
        }
    }
    if !changed {
        return Ok((bytes.to_vec(), asleep));
    }
    let bytes = serde_json::to_vec(&value).map_err(|e| e.to_string())?;
    Ok((bytes, asleep))
}

// `RunnerReport` with its `object_hosts` (field 4, opngw ADR-0121 §16); a control plane before
// it ignores them.
pub use opngw_proto::runner::{ObjectHostReport, RunnerReport as Report};

const REPORT: &str = "/opngw.runner.v1.Runner/Report";

/// The control plane's answer to a report (`RunnerReportResponse`, opngw ADR-0086 addendum
/// 2026-12-07): which of the reported addresses every gateway routes to. A control plane before
/// it answers with neither (`routes_known` false).
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct ReportAck {
    #[prost(string, repeated, tag = "1")]
    pub routed: Vec<String>,
    #[prost(bool, tag = "2")]
    pub routes_known: bool,
}

/// Sends a report with its object hosts; returns the control plane's answer.
///
/// # Errors
///
/// The call failed.
pub async fn send(
    channel: Channel,
    request: tonic::Request<Report>,
) -> Result<ReportAck, tonic::Status> {
    let mut client = tonic::client::Grpc::new(channel);
    client
        .ready()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    client
        .unary(
            request,
            tonic::codegen::http::uri::PathAndQuery::from_static(REPORT),
            tonic_prost::ProstCodec::<Report, ReportAck>::default(),
        )
        .await
        .map(tonic::Response::into_inner)
}

/// A namespace whose class a container component hosts (from `OPNGW_BINDINGS`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    pub class_name: String,
    pub unique_key: String,
}

/// The container namespaces of a workload's environment whose class its component defines.
#[must_use]
pub fn namespaces(workload: &Workload) -> Vec<Namespace> {
    workload
        .env
        .get("OPNGW_BINDINGS")
        .and_then(|text| serde_json::from_str::<BTreeMap<String, Value>>(text).ok())
        .unwrap_or_default()
        .into_values()
        .filter(|v| {
            v.get("kind").and_then(Value::as_str) == Some("durable_object")
                && v.get("runtime").and_then(Value::as_str) == Some("container")
                && v.get("component").and_then(Value::as_str) == Some(workload.component.as_str())
        })
        .filter_map(|v| {
            let field = |k: &str| v.get(k).and_then(Value::as_str).map(str::to_owned);
            let namespace = Namespace {
                class_name: field("class_name")?,
                unique_key: field("unique_key")?,
            };
            plain(&namespace.unique_key).then_some(namespace)
        })
        .collect()
}

/// A unique key is one path component of plain characters.
fn plain(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 255
        && !key.starts_with('.')
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'$'))
}

/// The environment's directory in the `objects` volume, as workerd's object hosts have it.
#[must_use]
pub fn subdir(workload: &Workload) -> String {
    format!(
        "{}/{}/{}",
        workload.tenant, workload.application, workload.environment
    )
}

/// What a class host's SDK answered on `GET /.opngw/v1/objects`.
#[derive(Debug, Clone, Default)]
struct Registry {
    language: String,
    version: String,
    classes: Vec<String>,
}

/// One class host the runner knows of.
#[derive(Debug, Default)]
struct Known {
    /// The invocation token of its environment (the SDK checks it).
    token: String,
    registry: Option<Registry>,
    probed: Option<Instant>,
    message: String,
    /// When this runner started it (its cold start is logged once it registered its classes).
    created: Option<Instant>,
}

/// The runner's class hosts.
pub struct ClassHosts {
    docker: Engine,
    subnets: crate::docker::SubnetPool,
    objects: Option<crate::isolates::Objects>,
    publish: String,
    auth: BTreeMap<String, Value>,
    control: RunnerClient<Channel>,
    token: Arc<RwLock<String>>,
    /// By container id.
    known: HashMap<String, Known>,
    /// The backups' channel (bucket), the `objects` volume's lock and where restore outcomes go
    /// (opngw ADR-0092).
    backups: Option<(
        Channel,
        crate::objects_backup::Lock,
        Arc<crate::objects_backup::RestoreReports>,
    )>,
    /// Restores that failed, by id, and when (tried again after a minute).
    restore_failed: HashMap<String, (Instant, String)>,
    /// How long a class host of a sleeping environment runs after its last activity.
    idle: Duration,
    /// The last activity of the class hosts of sleeping environments, by workload id.
    active: HashMap<String, Instant>,
    /// What the SDKs of stopped class hosts registered, by workload id (reported while asleep).
    slept: HashMap<String, Registry>,
    /// The runtime class of each workload and this host's gVisor (opngw ADR-0169): a sandboxed
    /// component's class host runs under `runsc` too, or not at all.
    pub runtimes: Arc<crate::sandbox::Runtimes>,
    pub sandbox: Option<crate::sandbox::Sandbox>,
}

/// The class host's fingerprint: the workload's, and its runtime when that is gVisor, so a
/// change of the runtime replaces the class host.
fn class_fingerprint(workload: &Workload, runtimes: &crate::sandbox::Runtimes) -> String {
    match runtimes.get(&workload.id) {
        Some(class) => format!("{}+{class}", workload.fingerprint()),
        None => workload.fingerprint(),
    }
}

impl ClassHosts {
    #[must_use]
    pub fn new(
        docker: Engine,
        subnets: crate::docker::SubnetPool,
        objects: Option<crate::isolates::Objects>,
        publish: String,
        auth: BTreeMap<String, Value>,
        control: RunnerClient<Channel>,
        token: Arc<RwLock<String>>,
    ) -> Self {
        Self {
            docker,
            subnets,
            objects,
            publish,
            auth,
            control,
            token,
            known: HashMap::new(),
            backups: None,
            restore_failed: HashMap::new(),
            idle: Duration::from_mins(30),
            active: HashMap::new(),
            slept: HashMap::new(),
            runtimes: Arc::default(),
            sandbox: None,
        }
    }

    /// How long a class host of a sleeping environment runs after its last activity.
    #[must_use]
    pub fn with_idle(mut self, idle: Duration) -> Self {
        self.idle = idle;
        self
    }

    /// Whether a class host started recently and has not registered its classes yet: the runner
    /// passes at its fast pace meanwhile, so it is reachable as soon as it answers.
    #[must_use]
    pub fn is_starting(&self) -> bool {
        self.known
            .values()
            .any(|k| k.registry.is_none() && k.created.is_some_and(|at| at.elapsed() < STARTUP))
    }

    /// Restores Durable Objects before a class host starts, as workerd's object hosts do (opngw
    /// ADR-0092), and reports the outcomes to `reports`.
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

    /// Stops the class hosts of other versions and of workloads no longer assigned: before
    /// workerd's object hosts start (a restore of the environment may follow) and before a new
    /// one starts (one instance per object, opngw ADR-0121 §3).
    pub async fn stop_outdated(&mut self, workloads: &[Workload]) -> Vec<String> {
        let mut errors = Vec::new();
        let Ok(listed) = self.docker.labeled(LABEL).await else {
            return errors;
        };
        let mut kept = std::collections::BTreeSet::new();
        for container in listed {
            let workload = container.labels.get(WORKLOAD).cloned().unwrap_or_default();
            let fingerprint = container
                .labels
                .get(FINGERPRINT)
                .cloned()
                .unwrap_or_default();
            let wanted = workloads.iter().any(|w| {
                w.id == workload
                    && w.port.is_some()
                    && class_fingerprint(w, &self.runtimes) == fingerprint
                    && !namespaces(w).is_empty()
            });
            if wanted && kept.insert(workload.clone()) {
                continue;
            }
            tracing::info!(workload, "stopping a class host");
            if let Err(error) = self.docker.remove(&container.id).await {
                errors.push(format!("{workload}: {error}"));
            }
            self.known.remove(&container.id);
        }
        errors
    }

    /// Brings the class hosts in line with the container workloads of the assignment (isolates
    /// are not among them; `asleep` are those of sleeping environments); returns their reports
    /// and the errors of this pass.
    pub async fn reconcile(
        &mut self,
        workloads: &[Workload],
        asleep: &BTreeSet<String>,
    ) -> (Vec<ObjectHostReport>, Vec<String>) {
        let mut errors = Vec::new();
        let desired: Vec<(&Workload, Vec<Namespace>)> = workloads
            .iter()
            .filter(|w| w.port.is_some())
            .map(|w| (w, namespaces(w)))
            .filter(|(_, n)| !n.is_empty())
            .collect();
        errors.extend(self.stop_outdated(workloads).await);
        let listed = match self.docker.labeled(LABEL).await {
            Ok(listed) => listed,
            Err(error) => return (Vec::new(), vec![error]),
        };
        let current: HashMap<String, crate::docker::HostContainer> = listed
            .into_iter()
            .filter_map(|c| Some((c.labels.get(WORKLOAD)?.clone(), c)))
            .collect();
        let mut reports = Vec::new();
        let mut addresses: BTreeMap<String, Vec<ObjectHost>> = BTreeMap::new();
        let wakes = take_wakes();
        self.active
            .retain(|id, _| asleep.contains(id) && desired.iter().any(|(w, _)| &w.id == id));
        self.slept
            .retain(|id, _| desired.iter().any(|(w, _)| &w.id == id));
        for (workload, namespaces) in &desired {
            let env_key = format!("{}/{}", workload.application, workload.environment);
            let woken = wakes
                .get(&format!("{env_key}/{}", workload.component))
                .copied();
            let sleeping = asleep.contains(&workload.id);
            let (report, host) = self
                .host(
                    workload,
                    namespaces,
                    current.get(&workload.id),
                    (sleeping, woken),
                    &mut errors,
                )
                .await;
            if let Some(host) = host {
                addresses.entry(env_key).or_default().push(host);
            }
            reports.push(report);
        }
        ADDRESSES.send_if_modified(|current| {
            if *current == addresses {
                false
            } else {
                *current = addresses;
                true
            }
        });
        (reports, errors)
    }

    /// One class host brought in line: its report, and its entry for the proxy (`None`: the
    /// proxy has none; an empty address: it starts or sleeps). `sleeping`: whether its
    /// environment sleeps, and the proxy's request of this pass if there was one.
    async fn host(
        &mut self,
        workload: &Workload,
        namespaces: &[Namespace],
        existing: Option<&crate::docker::HostContainer>,
        (sleeping, woken): (bool, Option<Instant>),
        errors: &mut Vec<String>,
    ) -> (ObjectHostReport, Option<ObjectHost>) {
        let classes: Vec<String> = namespaces.iter().map(|n| n.class_name.clone()).collect();
        // Not ready yet (starting, or asleep): the proxy holds events for it meanwhile.
        let pending = ObjectHost {
            component: workload.component.clone(),
            address: String::new(),
            asleep: sleeping,
        };
        let mut report = ObjectHostReport {
            application: workload.application.clone(),
            environment: workload.environment.clone(),
            component: workload.component.clone(),
            runtime: "container".into(),
            state: "starting".into(),
            classes: classes.clone(),
            ..ObjectHostReport::default()
        };
        if sleeping {
            if !self.wanted_asleep(workload, namespaces, existing.is_some(), woken) {
                self.stop_asleep(workload, existing, &mut report, errors)
                    .await;
                return (report, Some(pending));
            }
        } else {
            self.active.remove(&workload.id);
        }
        let Some(container) = existing.cloned() else {
            return match self.create(workload, namespaces).await {
                Ok(()) => (report, Some(pending)),
                Err(error) => {
                    tracing::warn!(workload = workload.id, error, "class host not started");
                    report.state = "failed".into();
                    report.message = error.chars().take(1024).collect();
                    errors.push(format!("{}: {error}", workload.id));
                    (report, None)
                }
            };
        };
        if container.state != "running" {
            if container.state == "exited" || container.state == "dead" {
                report.state = "failed".into();
                report.message = "the class host stopped; it is started again".into();
                let _ = self.docker.start(&container.id).await;
                return (report, None);
            }
            return (report, Some(pending));
        }
        self.probe(workload, &container).await;
        let host = match self
            .running(workload, &container, &classes, &mut report)
            .await
        {
            Some(mut host) => {
                host.asleep = sleeping;
                Some(host)
            }
            None => (report.state == "starting").then_some(pending),
        };
        (report, host)
    }

    /// Stops the class host of a sleeping environment (if it runs) and reports it asleep with
    /// what its SDK registered.
    async fn stop_asleep(
        &mut self,
        workload: &Workload,
        existing: Option<&crate::docker::HostContainer>,
        report: &mut ObjectHostReport,
        errors: &mut Vec<String>,
    ) {
        if let Some(container) = existing {
            tracing::info!(
                workload = workload.id,
                "class host idle while its environment sleeps; stopping it"
            );
            if let Err(error) = self.docker.remove(&container.id).await {
                errors.push(format!("{}: {error}", workload.id));
            }
            if let Some(registry) = self
                .known
                .remove(&container.id)
                .and_then(|known| known.registry)
            {
                self.slept.insert(workload.id.clone(), registry);
            }
        }
        report.state = "asleep".into();
        if let Some(registry) = self.slept.get(&workload.id) {
            report.language.clone_from(&registry.language);
            report.sdk_version.clone_from(&registry.version);
            report.classes.clone_from(&registry.classes);
        }
    }

    /// A running class host's report from its registry, and its address once every class of its
    /// namespaces is registered.
    async fn running(
        &mut self,
        workload: &Workload,
        container: &crate::docker::HostContainer,
        classes: &[String],
        report: &mut ObjectHostReport,
    ) -> Option<ObjectHost> {
        let known = self.known.entry(container.id.clone()).or_default();
        let Some(registry) = &known.registry else {
            report.message.clone_from(&known.message);
            return None;
        };
        report.language.clone_from(&registry.language);
        report.sdk_version.clone_from(&registry.version);
        report.classes.clone_from(&registry.classes);
        let missing: Vec<&str> = classes
            .iter()
            .filter(|c| !registry.classes.contains(c))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            report.state = "failed".into();
            report.message = format!(
                "class {} is not registered (registered: {})",
                missing.join(", "),
                registry.classes.join(", ")
            );
            return None;
        }
        report.state = "running".into();
        Some(ObjectHost {
            component: workload.component.clone(),
            address: self.address(workload, container).await?,
            asleep: false,
        })
    }

    /// Whether the class host of a sleeping environment runs now: the proxy asked for it in
    /// this pass, an alarm of its objects is due soon, or it runs and its last activity (the
    /// environment fell asleep, it started, the proxy's last event) is younger than the idle time.
    fn wanted_asleep(
        &mut self,
        workload: &Workload,
        namespaces: &[Namespace],
        running: bool,
        woken: Option<Instant>,
    ) -> bool {
        let alarm = self.next_alarm(workload, namespaces);
        let last = self
            .active
            .entry(workload.id.clone())
            .or_insert_with(Instant::now);
        if let Some(at) = woken
            && at > *last
        {
            *last = at;
        }
        let wanted = woken.is_some()
            || alarm.is_some_and(|at| {
                let until = at
                    .duration_since(SystemTime::now())
                    .unwrap_or(Duration::ZERO);
                until
                    <= if running {
                        self.idle.max(ALARM_LEAD)
                    } else {
                        ALARM_LEAD
                    }
            })
            || (running && last.elapsed() < self.idle.max(MIN_AWAKE));
        if wanted && !running {
            // Starting counts as activity: it runs at least MIN_AWAKE (or the idle time).
            *last = Instant::now();
            tracing::info!(
                workload = workload.id,
                reason = if woken.is_some() { "event" } else { "alarm" },
                "starting the class host of a sleeping environment"
            );
        }
        wanted
    }

    /// The earliest alarm of a class host's namespaces (`<unique key>/metadata.sqlite`, as
    /// workerd keeps them, opngw ADR-0121 §5).
    fn next_alarm(&self, workload: &Workload, namespaces: &[Namespace]) -> Option<SystemTime> {
        let objects = self.objects.as_ref()?;
        let dir = objects.local.join(subdir(workload));
        namespaces
            .iter()
            .filter_map(|n| {
                crate::isolates::earliest_alarm(&dir.join(&n.unique_key).join("metadata.sqlite"))
            })
            .min()
    }

    /// Where the environments' own PostgreSQL instances are, for the proxy (their databases from
    /// `OPNGW_BINDINGS`, their addresses in the environments' networks).
    pub async fn postgres_instances(&self, workloads: &[Workload]) {
        let mut found: BTreeMap<String, Vec<crate::bindings::PostgresInstance>> = BTreeMap::new();
        let instances: Vec<&Workload> = workloads.iter().filter(|w| w.postgres_backup).collect();
        if !instances.is_empty()
            && let Ok(listed) = self.docker.containers().await
        {
            for instance in instances {
                let env_key = format!("{}/{}", instance.application, instance.environment);
                let database = workloads
                    .iter()
                    .filter(|w| {
                        w.application == instance.application
                            && w.environment == instance.environment
                    })
                    .find_map(|w| {
                        let described: BTreeMap<String, Value> =
                            serde_json::from_str(w.env.get("OPNGW_BINDINGS")?).ok()?;
                        let entry = described.get(&instance.component)?;
                        (entry.get("kind")?.as_str()? == "postgres")
                            .then(|| entry.get("database")?.as_str().map(str::to_owned))?
                    });
                let container = listed.iter().find(|c| {
                    c.state == "running"
                        && c.labels.get("com.opngw.workload").map(String::as_str)
                            == Some(instance.id.as_str())
                });
                let (Some(database), Some(container), Some(port)) =
                    (database, container, instance.port)
                else {
                    continue;
                };
                let network = crate::reconcile::network_name(instance);
                let Ok(attached) = self.docker.attachments(&container.id).await else {
                    continue;
                };
                if let Some(ip) = attached
                    .get(&network)
                    .and_then(|(a, _)| a.split('/').next().map(str::to_owned))
                    .filter(|ip| !ip.is_empty())
                {
                    found
                        .entry(env_key)
                        .or_default()
                        .push(crate::bindings::PostgresInstance {
                            database,
                            address: format!("{ip}:{port}"),
                            resource: instance.component.clone(),
                        });
                }
            }
        }
        INSTANCES.send_if_modified(|current| {
            if *current == found {
                false
            } else {
                *current = found;
                true
            }
        });
    }

    /// The class host's address in its environment's network.
    async fn address(
        &self,
        workload: &Workload,
        container: &crate::docker::HostContainer,
    ) -> Option<String> {
        let network = crate::reconcile::network_name(workload);
        let attached = self.docker.attachments(&container.id).await.ok()?;
        let (address, _) = attached.get(&network)?;
        let ip = address.split('/').next().filter(|ip| !ip.is_empty())?;
        Some(format!("{ip}:{}", workload.port?))
    }

    /// Asks a running class host for its classes, until it answered.
    async fn probe(&mut self, workload: &Workload, container: &crate::docker::HostContainer) {
        let known = self.known.entry(container.id.clone()).or_default();
        if known.registry.is_some() || known.probed.is_some_and(|at| at.elapsed() < PROBE) {
            return;
        }
        known.probed = Some(Instant::now());
        if known.token.is_empty() {
            match secrets(&self.control, &self.token, workload).await {
                Ok(values) => {
                    known.token = values
                        .get("OPNGW_INVOCATION_TOKEN")
                        .cloned()
                        .unwrap_or_default();
                }
                Err(error) => {
                    known.message = error;
                    return;
                }
            }
        }
        let Some(port) = workload.port.and_then(|p| container.ports.get(&p).copied()) else {
            known.message = "the class host's port is not published".into();
            return;
        };
        let address = format!("{}:{port}", self.publish);
        match registry(&address, &known.token).await {
            Ok(registry) => {
                let cold_start_ms = known
                    .created
                    .map(|at| u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX));
                tracing::info!(
                    workload = workload.id,
                    language = registry.language,
                    classes = registry.classes.join(","),
                    cold_start_ms,
                    "class host ready"
                );
                known.registry = Some(registry);
                known.message.clear();
            }
            Err(error) => {
                known.message = format!("waiting for the SDK's class registry: {error}");
            }
        }
    }

    /// Creates and starts a workload's class host.
    async fn create(
        &mut self,
        workload: &Workload,
        namespaces: &[Namespace],
    ) -> Result<(), String> {
        let objects = self
            .objects
            .clone()
            .ok_or("this runner keeps no Durable Objects (--objects-volume)")?;
        let dir = objects.local.join(subdir(workload));
        environment_dir(&dir)?;
        if let Some(restore) = crate::objects_backup::requested(&workload.env) {
            self.restore(&dir, &subdir(workload), &restore).await?;
        }
        // Classes moved here from other applications (opngw ADR-0134 §2).
        for import in crate::objects_backup::imports(&workload.env) {
            self.restore(&dir, &subdir(workload), &import).await?;
        }
        for namespace in namespaces {
            crate::objects_backup::namespace_dir(&dir.join(&namespace.unique_key))?;
        }
        self.docker
            .ensure_network(&crate::reconcile::network_name(workload), &self.subnets)
            .await?;
        if !self.docker.has_image(&workload.image).await? {
            let registry = repository(&workload.image)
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
            self.docker.pull(&workload.image, auth.as_ref()).await?;
        }
        let secrets = secrets(&self.control, &self.token, workload).await?;
        let mut config = config(
            workload,
            &self.publish,
            &secrets,
            &objects,
            &subdir(workload),
        );
        config["Labels"][FINGERPRINT] = json!(class_fingerprint(workload, &self.runtimes));
        let status = self
            .sandbox
            .as_ref()
            .map_or_default(crate::sandbox::Sandbox::status);
        crate::sandbox::apply(
            &mut config,
            self.runtimes.get(&workload.id).map(String::as_str),
            &status,
        )?;
        crate::internal_dns::configure(
            &self.docker,
            &crate::reconcile::network_name(workload),
            &mut config,
        )
        .await;
        let name = format!(
            "opngw-{}-objects-{}",
            workload.id,
            &workload.fingerprint()[..12]
        );
        let id = self.docker.create_config(&name, &config).await?;
        self.docker.start(&id).await?;
        self.known.insert(
            id,
            Known {
                token: secrets
                    .get("OPNGW_INVOCATION_TOKEN")
                    .cloned()
                    .unwrap_or_default(),
                created: Some(Instant::now()),
                ..Known::default()
            },
        );
        tracing::info!(workload = workload.id, "class host started");
        Ok(())
    }
}

impl ClassHosts {
    /// Puts a backup in place of the environment's objects once per restore (the class host is
    /// stopped; workerd's object host of the same environment may have done it already).
    async fn restore(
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
        let (channel, lock, reports) = self
            .backups
            .clone()
            .ok_or("this runner restores no Durable Objects")?;
        let result = async {
            let bucket = crate::pgbackup::target(&channel, &self.token)
                .await
                .ok_or("restore of Durable Objects: the control plane gave no backup bucket")?;
            let _guard = lock.lock().await;
            crate::objects_backup::restore(
                bucket.as_ref(),
                (dir, &crate::objects_backup::prefix(subdir)),
                restore,
            )
            .await
            .map_err(|e| format!("restore of Durable Objects: {e}"))
        }
        .await;
        match &result {
            Ok(files) => {
                tracing::info!(
                    environment = subdir,
                    backup = restore.backup,
                    files,
                    "Durable Objects restored"
                );
                self.restore_failed.remove(&restore.id);
            }
            Err(error) => {
                self.restore_failed
                    .insert(restore.id.clone(), (Instant::now(), error.clone()));
            }
        }
        reports.push(crate::objects_backup::restore_report(
            subdir,
            &restore.id,
            result.clone(),
        ));
        result.map(drop)
    }
}

/// The class host's container: the component's own configuration (image, command, variables,
/// secrets, limits, network) as user 65534 with a read-only root file system, the environment's
/// objects mounted, `OPNGW_OBJECT_HOST=1`, its port published on the runner's private address
/// (the runner asks for its classes there), no route and no alias of the component.
#[must_use]
pub fn config<S: std::hash::BuildHasher>(
    workload: &Workload,
    publish: &str,
    secrets: &HashMap<String, String, S>,
    objects: &crate::isolates::Objects,
    subdir: &str,
) -> Value {
    let mut config = crate::reconcile::container_config(workload, 0, publish, secrets);
    if let Some(env) = config["Env"].as_array_mut() {
        env.push(json!("OPNGW_OBJECT_HOST=1"));
        env.push(json!(format!("OPNGW_OBJECTS_DIR={OBJECTS_DIR}")));
    }
    config["User"] = json!(format!("{USER}:{USER}"));
    config["Labels"] = json!({
        LABEL: "true",
        WORKLOAD: workload.id,
        FINGERPRINT: workload.fingerprint(),
        "com.opngw.tenant": workload.tenant,
        "com.opngw.application": workload.application,
        "com.opngw.environment": workload.environment,
        "com.opngw.component": workload.component,
    });
    let network = crate::reconcile::network_name(workload);
    config["NetworkingConfig"] = json!({
        "EndpointsConfig": { network: { "Aliases": [format!("{}-objects", workload.component)] } }
    });
    let host = &mut config["HostConfig"];
    if let Some(port) = workload.port {
        host["PortBindings"] =
            json!({ format!("{port}/tcp"): [{ "HostIp": publish, "HostPort": "" }] });
    }
    host["ReadonlyRootfs"] = json!(true);
    host["Tmpfs"] = json!({ "/tmp": "rw,nosuid,nodev,size=64m,mode=1777" });
    if let Some(mounts) = host["Mounts"].as_array_mut() {
        mounts.push(json!({
            "Type": "volume",
            "Source": objects.volume,
            "Target": OBJECTS_DIR,
            "ReadOnly": false,
            "VolumeOptions": { "Subpath": subdir },
        }));
    }
    config
}

/// An environment's directory: owned by the class host's user, or writable for everyone when the
/// runner may not change owners (only that environment's hosts mount it).
fn environment_dir(dir: &std::path::Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    if std::os::unix::fs::chown(dir, Some(USER), Some(USER)).is_err() {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o777))
            .map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    Ok(())
}

async fn secrets(
    control: &RunnerClient<Channel>,
    token: &RwLock<String>,
    workload: &Workload,
) -> Result<HashMap<String, String>, String> {
    if workload.secrets.is_empty() {
        return Ok(HashMap::new());
    }
    let request = authorized(
        SecretsRequest {
            workload: workload.id.clone(),
        },
        &token.read().await,
    )?;
    Ok(control
        .clone()
        .secrets(request)
        .await
        .map_err(|status| format!("secrets: {}", status.message()))?
        .into_inner()
        .values)
}

/// `GET /.opngw/v1/objects` of a class host.
async fn registry(address: &str, token: &str) -> Result<Registry, String> {
    let stream = tokio::time::timeout(PROBE_TIMEOUT, tokio::net::TcpStream::connect(address))
        .await
        .map_err(|_| "no answer".to_owned())?
        .map_err(|e| e.to_string())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = Request::builder()
        .method(Method::GET)
        .uri("/.opngw/v1/objects")
        .header("host", address)
        .header("authorization", format!("Bearer {token}"))
        .body(Empty::<Bytes>::new())
        .map_err(|e| e.to_string())?;
    let response = tokio::time::timeout(PROBE_TIMEOUT, sender.send_request(request))
        .await
        .map_err(|_| "no answer".to_owned())?
        .map_err(|e| e.to_string())?;
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    if !status.is_success() {
        return Err(format!("status {status}"));
    }
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| "no JSON".to_owned())?;
    let text = |v: &Value| v.as_str().unwrap_or_default().chars().take(64).collect();
    Ok(Registry {
        language: text(&value["sdk"]["language"]),
        version: text(&value["sdk"]["version"]),
        classes: value["classes"].as_array().map_or_else(Vec::new, |c| {
            c.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workload() -> Workload {
        let bindings = json!({
            "counters": { "kind": "durable_object", "class_name": "Counter", "component": "api",
                "runtime": "container", "unique_key": "app-production-Counter" },
            "rooms": { "kind": "durable_object", "class_name": "Room", "component": "chat",
                "runtime": "isolate", "unique_key": "app-production-Room" },
            "other": { "kind": "durable_object", "class_name": "Other", "component": "jobs",
                "runtime": "container", "unique_key": "app-production-Other" },
            "files": { "kind": "bucket" },
        });
        Workload {
            id: "w1".into(),
            tenant: "t1".into(),
            application: "app".into(),
            environment: "production".into(),
            component: "api".into(),
            image: format!("ghcr.io/acme/api@sha256:{}", "a".repeat(64)),
            port: Some(8080),
            network: "app-production".into(),
            env: BTreeMap::from([
                ("OPNGW_BINDINGS".to_owned(), bindings.to_string()),
                (
                    "OPNGW_BINDINGS_URL".to_owned(),
                    "http://opngw-bindings".to_owned(),
                ),
                ("OPNGW_INVOCATION_TOKEN".to_owned(), "forged".to_owned()),
            ]),
            ..Workload::default()
        }
    }

    /// Sleeping containers lose `asleep` before the pinned core parses them (it denies unknown
    /// fields); isolates keep theirs for `workerd::split_assignment` (opngw ADR-0121 §2).
    #[test]
    fn sleeping_containers_are_taken_out_of_the_assignment() {
        let bytes = br#"{"version":3,"workloads":[{"id":"a","asleep":true},{"id":"b","asleep":false},{"id":"c"},{"id":"d","isolate":{},"asleep":true}]}"#;
        let (rest, asleep) = split_asleep(bytes).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(asleep.into_iter().collect::<Vec<_>>(), ["a"]);
        let value: Value = serde_json::from_slice(&rest).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            value["workloads"],
            json!([{"id":"a"},{"id":"b"},{"id":"c"},{"id":"d","isolate":{},"asleep":true}])
        );
        let untouched = br#"{"version":1,"workloads":[{"id":"c"}]}"#;
        assert_eq!(
            split_asleep(untouched).map(|(b, _)| b),
            Ok(untouched.to_vec())
        );
        assert!(split_asleep(br#"{"workloads":[{"id":"x","asleep":1}]}"#).is_err());
    }

    /// The proxy's wake datagrams name one class host; anything else is dropped.
    #[test]
    fn wake_datagrams_name_a_class_host() {
        assert_eq!(
            wake_key(br#"{"environment":"app/production","component":"api"}"#).as_deref(),
            Some("app/production/api")
        );
        for bad in [
            &br#"{"environment":"app","component":"api"}"#[..],
            br#"{"environment":"app/production","component":""}"#,
            br#"{"environment":"a/b/c","component":"api"}"#,
            b"not json",
        ] {
            assert_eq!(wake_key(bad), None);
        }
    }

    #[test]
    fn a_component_hosts_its_container_namespaces_only() {
        assert_eq!(
            namespaces(&workload()),
            vec![Namespace {
                class_name: "Counter".into(),
                unique_key: "app-production-Counter".into(),
            }]
        );
        let mut chat = workload();
        chat.component = "chat".into();
        assert_eq!(namespaces(&chat), []);
        assert!(!plain("../x") && !plain(".hidden") && plain("a-b_C$"));
    }

    #[test]
    fn the_container_is_the_components_own_as_nobody_with_its_objects() {
        let objects = crate::isolates::Objects {
            volume: "opngw_objects".into(),
            local: std::path::PathBuf::from("/var/lib/opngw-objects"),
        };
        let secrets = HashMap::from([("OPNGW_INVOCATION_TOKEN".to_owned(), "t0k".to_owned())]);
        let mut w = workload();
        w.secrets = BTreeMap::from([(
            "OPNGW_INVOCATION_TOKEN".to_owned(),
            "opngw-invocation-token".to_owned(),
        )]);
        w.env.remove("OPNGW_INVOCATION_TOKEN");
        let config = config(&w, "10.233.0.1", &secrets, &objects, &subdir(&w));
        crate::engine::assert_parity(&config);
        crate::engine::assert_group(&config, None);
        assert_eq!(config["User"], "65534:65534");
        let env: Vec<&str> = config["Env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(env.contains(&"OPNGW_OBJECT_HOST=1"), "{env:?}");
        assert!(env.contains(&"OPNGW_INVOCATION_TOKEN=t0k"), "{env:?}");
        assert_eq!(config["Labels"][LABEL], "true");
        assert!(config["Labels"].get("com.opngw.workload").is_none());
        assert_eq!(
            config["NetworkingConfig"]["EndpointsConfig"]["opngw-app-production"]["Aliases"],
            json!(["api-objects"])
        );
        let host = &config["HostConfig"];
        assert_eq!(host["ReadonlyRootfs"], true);
        assert_eq!(host["PortBindings"]["8080/tcp"][0]["HostIp"], "10.233.0.1");
        let mount = host["Mounts"].as_array().unwrap().last().unwrap();
        assert_eq!(mount["Target"], OBJECTS_DIR);
        assert_eq!(mount["VolumeOptions"]["Subpath"], "t1/app/production");
    }
}
