//! `opngw-agent run`: the runner node (M18, ADR-0053). Receives signed assignments from the
//! control plane, keeps the managed Docker containers in line with them and reports their state.
//!
//! Static stability: the last verified assignment is kept in the state directory, so a restarted
//! runner keeps its containers while the control plane is unreachable. Nothing is changed before
//! a verified assignment exists.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use opngw_core::workload::{Assignment, Workload, WorkloadKind, repository};
use opngw_proto::runner::runner_client::RunnerClient;
use opngw_proto::runner::{
    BuildJob, BuildReport, BuildsRequest, Container, LogAnswer, LogLine, LogQuery, RunnerReport,
    SecretsRequest, WatchRequest,
};
use opngw_proto::sync::RotateRequest;
use opngw_proto::sync::sync_client::SyncClient;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde_json::{Value, json};
use tokio::sync::{RwLock, watch};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::docker::{FINGERPRINT, Listed, REPLICA, WORKLOAD};
use crate::engine::{Engine, Workloads};
use crate::reconcile::{self, Action, Observed};

/// Set for a component that serves mutual TLS with its identity (opngw ADR-0162 §3).
const MTLS_VARIABLE: &str = "OPNGW_MTLS";
const ASSIGNMENT_FILE: &str = "assignment.json";
const SIGNATURE_FILE: &str = "assignment.sig";
/// How often containers are checked and reported without a new assignment.
const TICK: Duration = Duration::from_secs(10);
/// How long a new container must be ready before the one it replaces is removed; covers the
/// next report and the gateway update.
const DRAIN: Duration = Duration::from_secs(30);
/// How often a PostgreSQL instance that is not ready yet is asked again.
const POSTGRES_PROBE: Duration = Duration::from_secs(5);
/// A container that has not passed its readiness check yet is probed this often during its
/// first [`STARTUP`], and the runner reconciles and reports at this pace meanwhile, so a woken
/// environment gets traffic within a fraction of a second of being ready (opngw ADR-0085).
const FAST: Duration = Duration::from_millis(250);
const STARTUP: Duration = Duration::from_secs(60);
const ROTATE: Duration = Duration::from_secs(3600);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// The optional features this agent has, in every report (`RunnerReport.capabilities`): the
/// control plane sends what needs one only to runners that report it.
pub const CAPABILITIES: &[&str] = &[crate::pgquery::QUERY_CLAIMS];

/// The agent's optional features this runner offers: Query steps only where its engine runs
/// PostgreSQL.
fn capabilities(engine: crate::engine::Kind) -> Vec<String> {
    CAPABILITIES
        .iter()
        .filter(|c| **c != crate::pgquery::QUERY_CLAIMS || engine.runs(Workloads::Postgres))
        .map(|c| (*c).to_owned())
        .collect()
}

/// The class hosts of `workloads` on an engine that does not run class hosts: each reported as
/// failed with the reason, for the console, and in the runner's errors.
fn unrun_class_hosts(
    workloads: &[Workload],
    engine: crate::engine::Kind,
) -> (Vec<crate::classhosts::ObjectHostReport>, Vec<String>) {
    let reason = engine.refusal(Workloads::ClassHosts);
    workloads
        .iter()
        .filter(|w| w.port.is_some())
        .filter_map(|w| {
            let namespaces = crate::classhosts::namespaces(w);
            (!namespaces.is_empty()).then(|| {
                (
                    crate::classhosts::ObjectHostReport {
                        application: w.application.clone(),
                        environment: w.environment.clone(),
                        component: w.component.clone(),
                        runtime: "container".into(),
                        state: "failed".into(),
                        classes: namespaces.into_iter().map(|n| n.class_name).collect(),
                        message: reason.clone(),
                        ..Default::default()
                    },
                    format!("{}: {reason}", w.id),
                )
            })
        })
        .unzip()
}

/// Settings of `opngw-agent run`.
#[derive(Debug)]
pub struct Options {
    pub endpoint: String,
    pub ca: PathBuf,
    pub state_dir: PathBuf,
    pub docker_socket: PathBuf,
    /// containerd's gRPC socket, for the containerd engine.
    pub containerd_socket: PathBuf,
    /// The container engine (opngw ADR-0169 addendum, B).
    pub engine: crate::engine::Kind,
    /// Private address published ports are bound to (where the gateway reaches the runner).
    pub publish_address: IpAddr,
    /// Address pool of application networks (ADR-0072).
    pub tenant_subnets: crate::docker::SubnetPool,
    /// Image repositories the runner pulls from (prefixes of `registry/path`).
    pub allow_registries: Vec<String>,
    /// JSON file `{ "<registry>": { "username": "…", "password": "…" } }`.
    pub registry_auth: Option<PathBuf>,
    /// `BuildKit` for image builds (ADR-0058); without it the runner takes no builds.
    pub builder: Option<crate::build::Builder>,
    /// The shared bindings proxy of this host (opngw ADR-0083).
    pub bindings: Option<crate::bindsync::Proxy>,
    /// workerd hosts for isolate components (opngw ADR-0086).
    pub isolates: crate::isolates::Settings,
    /// How long a class host of a sleeping environment runs after its last activity (opngw
    /// ADR-0121 §2).
    pub class_host_idle: Duration,
    /// Image of the browser sessions (opngw ADR-0130).
    pub browser_image: String,
    /// The internal DNS resolver of this host (opngw ADR-0118).
    pub dns: Option<crate::internal_dns::Settings>,
    /// gVisor on this host (opngw ADR-0169).
    pub sandbox: crate::sandbox::Sandbox,
}

/// Isolate settings by workload id.
type Isolates = BTreeMap<String, crate::workerd::Isolate>;

/// Container workloads of sleeping environments that host Durable Object classes (opngw
/// ADR-0121 §2): no replica runs, only their class host while it is needed.
type Asleep = BTreeSet<String>;

/// Where the parts of a verified assignment besides its workloads go: the isolates' settings,
/// what is retired and the sleeping containers.
type Companions = (
    watch::Sender<Arc<Isolates>>,
    watch::Sender<Arc<crate::volumes::Retired>>,
    watch::Sender<Arc<Asleep>>,
    watch::Sender<Arc<crate::sandbox::Runtimes>>,
);

/// What a verified assignment carries: the workloads, the isolates' settings, what is retired
/// (opngw ADR-0120 addendum), the sleeping containers and the runtime classes (opngw ADR-0169).
type Opened = (
    Assignment,
    Isolates,
    crate::volumes::Retired,
    Asleep,
    crate::sandbox::Runtimes,
);

/// Verified assignments: the bytes and the parsed form.
struct Verifier {
    key: Vec<u8>,
}

impl Verifier {
    /// The verified assignment, the isolate settings of its workloads (opngw ADR-0086) and the
    /// retired volumes (opngw ADR-0120 addendum).
    fn open(&self, bytes: &[u8], signature: &[u8]) -> Result<Opened, String> {
        UnparsedPublicKey::new(&ED25519, &self.key)
            .verify(bytes, signature)
            .map_err(|_| "invalid assignment signature".to_owned())?;
        let bytes = crate::internal_dns::split_zone(bytes)?;
        let (bytes, runtimes) = crate::sandbox::split_runtimes(&bytes)?;
        let (bytes, retired) = crate::volumes::split_retired(&bytes)?;
        let (bytes, asleep) = crate::classhosts::split_asleep(&bytes)?;
        let (rest, isolates) = crate::workerd::split_assignment(&bytes)?;
        Ok((
            crate::workerd::parse_assignment(&rest, &isolates)?,
            isolates,
            retired,
            asleep,
            runtimes,
        ))
    }
}

/// The Docker Engine's credentials for pulling `image`: the runner's login to its registry
/// (`--registry-auth`), if any.
pub(crate) fn registry_login(auth: &BTreeMap<String, Value>, image: &str) -> Option<Value> {
    let repository = repository(image);
    let registry = repository.split('/').next().unwrap_or_default();
    auth.get(registry).map(|login| {
        json!({
            "username": login["username"],
            "password": login["password"],
            "serveraddress": registry,
        })
    })
}

/// Whether `image` comes from one of the allowed repositories.
fn allowed(image: &str, prefixes: &[String]) -> bool {
    let repository = repository(image);
    prefixes.iter().any(|prefix| {
        let prefix = prefix.trim_end_matches('/');
        repository == prefix
            || repository
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

pub(crate) fn authorized<T>(message: T, token: &str) -> Result<tonic::Request<T>, String> {
    let mut request = tonic::Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .map_err(|_| "node token contains invalid characters")?,
    );
    Ok(request)
}

pub(crate) fn read_trimmed(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path)
        .map(|text| text.trim().to_owned())
        .map_err(|e| format!("{}: {e}", path.display()))
}

fn persist(dir: &Path, bytes: &[u8], signature: &[u8]) -> Result<(), String> {
    // Signature first: a crash between both writes leaves a mismatch that is rejected on load.
    crate::write_secret(&dir.join(SIGNATURE_FILE), signature)?;
    crate::write_secret(&dir.join(ASSIGNMENT_FILE), bytes)
}

fn load(dir: &Path, verifier: &Verifier) -> Option<Opened> {
    let bytes = std::fs::read(dir.join(ASSIGNMENT_FILE)).ok()?;
    let signature = std::fs::read(dir.join(SIGNATURE_FILE)).ok()?;
    match verifier.open(&bytes, &signature) {
        Ok(assignment) => Some(assignment),
        Err(error) => {
            tracing::warn!(error, "ignoring the stored assignment");
            None
        }
    }
}

/// Runs until the process is stopped.
///
/// # Errors
///
/// Returns an error if the local setup is invalid (state directory, CA, Docker socket).
#[allow(clippy::too_many_lines)] // the runner's tasks, started in order
pub async fn run(options: Options) -> Result<(), String> {
    if options.publish_address.is_unspecified() {
        return Err(
            "--publish-address must be a private address: an unspecified one would publish \
             every container on all interfaces"
                .into(),
        );
    }
    if options.allow_registries.is_empty() {
        tracing::warn!("no --allow-registry given: every image is refused");
    }
    let token = Arc::new(RwLock::new(read_trimmed(
        &options.state_dir.join("node.token"),
    )?));
    let key = STANDARD
        .decode(read_trimmed(&options.state_dir.join("signing.key"))?)
        .map_err(|e| format!("signing.key: {e}"))?;
    if key.len() != 32 {
        return Err("signing.key is not an Ed25519 public key".into());
    }
    let verifier = Arc::new(Verifier { key });
    let auth: BTreeMap<String, Value> = match &options.registry_auth {
        Some(path) => serde_json::from_str(
            &std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?,
        )
        .map_err(|e| format!("{}: {e}", path.display()))?,
        None => BTreeMap::new(),
    };
    crate::engine::check_record(&options.state_dir, options.engine)?;
    let docker = crate::engine::open(
        options.engine,
        &crate::engine::Endpoints {
            docker: &options.docker_socket,
            containerd: &options.containerd_socket,
            state_dir: &options.state_dir,
            pool: options.tenant_subnets,
        },
    );
    let version = docker.version().await?;
    tracing::info!(
        engine = docker.name(),
        version,
        "connected to the container engine"
    );
    docker.supervise().await?;

    let ca = std::fs::read(&options.ca).map_err(|e| format!("{}: {e}", options.ca.display()))?;
    let channel = Endpoint::from_shared(options.endpoint.clone())
        .map_err(|e| format!("invalid endpoint: {e}"))?
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca.clone())))
        .map_err(|e| format!("invalid TLS configuration: {e}"))?
        .connect_timeout(Duration::from_secs(10))
        .connect_lazy();

    let stored = load(&options.state_dir, &verifier);
    let (stored, stored_isolates, stored_retired, stored_asleep, stored_runtimes) = match stored {
        Some((assignment, isolates, retired, asleep, runtimes)) => {
            (Some(assignment), isolates, retired, asleep, runtimes)
        }
        None => (
            None,
            Isolates::new(),
            crate::volumes::Retired::default(),
            Asleep::new(),
            crate::sandbox::Runtimes::new(),
        ),
    };
    let (runtimes_tx, runtimes_rx) = watch::channel(Arc::new(stored_runtimes));
    let (isolates_tx, isolates_rx) = watch::channel(Arc::new(stored_isolates));
    let (asleep_tx, asleep_rx) = watch::channel(Arc::new(stored_asleep));
    let (retired_tx, retired) = watch::channel(Arc::new(stored_retired));
    if let Some(assignment) = &stored {
        tracing::info!(
            version = assignment.version,
            "applying the stored assignment"
        );
    }
    let (assigned, mut updates) = watch::channel(stored.map(Arc::new));
    tokio::spawn(watch_assignments(
        channel.clone(),
        Arc::clone(&token),
        Arc::clone(&verifier),
        options.state_dir.clone(),
        assigned,
        (isolates_tx, retired_tx, asleep_tx, runtimes_tx),
    ));
    spawn_side_tasks(&channel, &token, &options, &auth, &docker)?;
    if let Some(dns) = options.dns.clone() {
        crate::internal_dns::start(dns, docker.clone());
    }
    // Only the kinds of workload this engine runs (ADR-0169 addendum, B2): a runner does not
    // claim work it cannot do, and its report says which kinds it runs.
    let runs = |workloads| options.engine.runs(workloads);
    if runs(Workloads::Postgres) {
        tokio::spawn(crate::pgbackup::run(
            channel.clone(),
            Arc::clone(&token),
            docker.clone(),
            updates.clone(),
            options.state_dir.clone(),
        ));
    }
    let (bound_tx, bound) = watch::channel(BTreeSet::new());
    let networks_created = Arc::new(tokio::sync::Notify::new());
    if let Some(proxy) = options.bindings.clone() {
        // Queue sends of the proxy reach the control plane's dispatcher at once (ADR-0090).
        tokio::spawn(crate::queue_signal::run(
            proxy.dir.clone(),
            channel.clone(),
            Arc::clone(&token),
        ));
        // Events for class hosts of sleeping environments start them (ADR-0121 §2).
        if runs(Workloads::ClassHosts) {
            tokio::spawn(crate::classhosts::receive_wakes(proxy.dir.clone()));
        }
        // Browser sessions of the `browser` bindings (ADR-0130).
        if runs(Workloads::Browser) {
            tokio::spawn(crate::browser::run(
                proxy.dir.clone(),
                docker.clone(),
                options.browser_image.clone(),
                url::Url::parse(&options.endpoint)
                    .ok()
                    .and_then(|u| u.host_str().map(str::to_owned))
                    .into_iter()
                    .collect(),
                Some(crate::browser::LiveControl {
                    channel: channel.clone(),
                    token: Arc::clone(&token),
                }),
            ));
        }
        // Containers of Durable Objects (ADR-0136 §2).
        if runs(Workloads::DurableContainers) {
            tokio::spawn(crate::containers::run(
                proxy.dir.clone(),
                docker.clone(),
                auth.clone(),
            ));
        }
        // Binding calls of `opngw dev --remote` (opngw ADR-0124 §10).
        tokio::spawn(crate::binding_calls::run(
            channel.clone(),
            Arc::clone(&token),
            proxy.dir.clone(),
        ));
        tokio::spawn(crate::bindsync::run(
            channel.clone(),
            Arc::clone(&token),
            docker.clone(),
            proxy,
            crate::bindsync::Shared {
                bound: bound_tx,
                networks_created: Arc::clone(&networks_created),
            },
        ));
    }
    if runs(Workloads::Postgres) {
        tokio::spawn(crate::pgjobs::run(
            channel.clone(),
            Arc::clone(&token),
            docker.clone(),
            updates.clone(),
            options.state_dir.clone(),
        ));
        tokio::spawn(crate::pgquery::run(
            channel.clone(),
            Arc::clone(&token),
            docker.clone(),
            updates.clone(),
        ));
    }
    // One-off containers such as the Stream transcoder (ADR-0131 §5).
    if runs(Workloads::ContainerJobs) {
        tokio::spawn(crate::container_jobs::run(
            channel.clone(),
            Arc::clone(&token),
            docker.clone(),
        ));
    }
    // The instances of the last report: where invocations go (opngw ADR-0087).
    let (instances_tx, instances) = watch::channel(Arc::new(Vec::new()));
    tokio::spawn(crate::invocations::run(
        channel.clone(),
        Arc::clone(&token),
        crate::invocations::State {
            assignment: updates.clone(),
            instances,
        },
    ));

    // Backups of Durable Objects (opngw ADR-0092), and their restores before a host starts.
    let objects_lock: crate::objects_backup::Lock = Arc::default();
    let objects_dir = options.isolates.objects.as_ref().map(|o| o.local.clone());
    let restores: Arc<crate::objects_backup::RestoreReports> = Arc::default();
    if let Some(objects) = &options.isolates.objects {
        tokio::spawn(crate::objects_backup::run(
            channel.clone(),
            Arc::clone(&token),
            updates.clone(),
            crate::objects_backup::Settings {
                local: objects.local.clone(),
                state_dir: options.state_dir.clone(),
                // The name it joined with, for the manifests (informational).
                runner: std::env::var("OPNGW_NODE_NAME").unwrap_or_default(),
                lock: Arc::clone(&objects_lock),
                restores: Arc::clone(&restores),
            },
        ));
    }
    let client = RunnerClient::new(channel.clone());
    let class_objects = options.isolates.objects.clone();
    let class_host_idle = options.class_host_idle;
    let class_auth = auth.clone();
    let (runner_channel, class_lock, class_restores) = (
        channel.clone(),
        Arc::clone(&objects_lock),
        Arc::clone(&restores),
    );
    let hosts = crate::isolates::Hosts::new(
        options.isolates,
        docker.clone(),
        options.publish_address.to_string(),
        options.state_dir.clone(),
        auth.clone(),
        client.clone(),
        Arc::clone(&token),
    )
    .with_backups(channel.clone(), Arc::clone(&objects_lock), restores);
    let mut watched = vec![options.state_dir.clone()];
    watched.extend(docker.data_dirs());
    let disk = crate::disk::Latest::default();
    tokio::spawn(crate::disk::watch(
        watched.clone(),
        docker.clone(),
        std::sync::Arc::clone(&disk),
    ));
    let memory = crate::memory::Latest::default();
    tokio::spawn(crate::memory::watch(std::sync::Arc::clone(&memory)));
    let mut runner = Runner {
        watched,
        disk,
        memory,
        pulls: hosts.pulls.clone(),
        hosts,
        channel,
        state_dir: options.state_dir.clone(),
        docker: docker.clone(),
        engine: options.engine,
        publish: options.publish_address.to_string(),
        subnets: options.tenant_subnets,
        allow: options.allow_registries,
        auth,
        health: HashMap::new(),
        ready_since: HashMap::new(),
        control: client.clone(),
        token: Arc::clone(&token),
        proxy: options.bindings.as_ref().map(|p| p.container.clone()),
        starting: HashMap::new(),
        created: false,
        bound,
        networks_created,
        retired,
        objects: objects_dir.map(|dir| (dir, objects_lock)),
        unremovable: BTreeSet::new(),
        trust: ca,
        identities: crate::identity::Identities::default(),
        classes: crate::classhosts::ClassHosts::new(
            docker.clone(),
            options.tenant_subnets,
            class_objects,
            options.publish_address.to_string(),
            class_auth,
            client.clone(),
            Arc::clone(&token),
        )
        .with_backups(
            runner_channel.clone(),
            Arc::clone(&class_lock),
            Arc::clone(&class_restores),
        )
        .with_idle(class_host_idle),
        sandbox: options.sandbox.clone(),
        runtimes: Arc::default(),
    };
    runner.classes.sandbox = Some(options.sandbox.clone());
    // The gVisor probe: now (so after every agent update) and every 6 hours (ADR-0169 §5).
    options.sandbox.clone().spawn(docker.clone());
    // A stopped isolate host wakes the loop (opngw ADR-0086 addendum 2026-12-08).
    if matches!(options.engine, crate::engine::Kind::Docker) {
        let events = crate::docker::Docker::new(&options.docker_socket);
        tokio::spawn(async move {
            events
                .watch_stops(crate::isolates::HOST, &crate::isolates::STOPPED)
                .await;
        });
    }
    // The last report sent and when: while containers start, the runner reconciles every
    // `FAST` but reports only changes (and at least every `TICK`).
    let mut sent: Option<(crate::classhosts::Report, Instant)> = None;
    let report_channel = runner.channel.clone();
    loop {
        let current = updates.borrow_and_update().clone();
        if let Some(assignment) = current {
            let isolates = isolates_rx.borrow().clone();
            let asleep = asleep_rx.borrow().clone();
            runner.runtimes = runtimes_rx.borrow().clone();
            runner.classes.runtimes = Arc::clone(&runner.runtimes);
            let (report, object_hosts) = runner.reconcile(&assignment, &isolates, &asleep).await;
            instances_tx.send_replace(Arc::new(report.containers.clone()));
            let report = crate::classhosts::Report {
                version: report.version,
                error: report.error,
                containers: report.containers,
                object_hosts,
                runtime: Some(crate::sandbox::RuntimeInfo {
                    engine: runner.docker.name().to_owned(),
                    workloads: runner.engine.workloads(),
                    ..runner.sandbox.info()
                }),
                capabilities: capabilities(runner.engine),
                disk: report.disk,
                memory: report.memory,
            };
            // While a previous isolate host waits for the gateways to route away from it, every
            // pass reports: the answer says what they route to (opngw ADR-0086 addendum).
            let due = runner.hosts.awaits_routes()
                || sent
                    .as_ref()
                    .is_none_or(|(last, at)| *last != report || at.elapsed() >= TICK);
            if due {
                let request = authorized(report.clone(), &token.read().await)?;
                match crate::classhosts::send(report_channel.clone(), request).await {
                    Ok(ack) => {
                        runner.hosts.routes_acknowledged(&ack);
                        sent = Some((report, Instant::now()));
                    }
                    Err(status) => {
                        sent = None;
                        tracing::warn!(
                            error = status.message(),
                            "cannot report to the control plane"
                        );
                    }
                }
            }
        }
        let pause = if runner.is_starting() { FAST } else { TICK };
        tokio::select! {
            changed = updates.changed() => if changed.is_err() { return Ok(()) },
            () = tokio::time::sleep(pause) => {}
            // An image pull ended: its workload is created in this pass.
            () = runner.pulls.ended() => {}
            // The bindings proxy asks for a class host of a sleeping environment (ADR-0121 §2).
            () = crate::classhosts::WOKEN.notified() => {}
            // An isolate host stopped: started again in this pass, not at the next tick.
            () = crate::isolates::STOPPED.notified() => {}
        }
    }
}

/// Keeps the Watch stream open and passes on every verified assignment.
async fn watch_assignments(
    channel: Channel,
    token: Arc<RwLock<String>>,
    verifier: Arc<Verifier>,
    state_dir: PathBuf,
    assigned: watch::Sender<Option<Arc<Assignment>>>,
    (isolates, retired, asleep, runtimes): Companions,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let known = assigned.borrow().as_ref().map_or(0, |a| a.version);
        let mut client = RunnerClient::new(channel.clone());
        let request = WatchRequest {
            known_version: known,
            software_version: crate::VERSION.to_owned(),
        };
        let result = match authorized(request, &token.read().await) {
            Ok(request) => client.watch(request).await,
            Err(error) => {
                tracing::error!(error, "cannot authenticate");
                return;
            }
        };
        match result {
            Ok(response) => {
                tracing::info!(known_version = known, "watching assignments");
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                loop {
                    match stream.message().await {
                        Ok(Some(message)) => {
                            match verifier.open(&message.assignment, &message.signature) {
                                Ok((assignment, settings, gone, sleeping, classes))
                                    if assignment.version == message.version =>
                                {
                                    if let Err(error) =
                                        persist(&state_dir, &message.assignment, &message.signature)
                                    {
                                        tracing::error!(error, "cannot store the assignment");
                                    }
                                    tracing::info!(
                                        version = assignment.version,
                                        workloads = assignment.workloads.len(),
                                        "new assignment"
                                    );
                                    isolates.send_replace(Arc::new(settings));
                                    retired.send_replace(Arc::new(gone));
                                    asleep.send_replace(Arc::new(sleeping));
                                    runtimes.send_replace(Arc::new(classes));
                                    assigned.send_replace(Some(Arc::new(assignment)));
                                }
                                Ok(_) => tracing::error!("assignment version mismatch"),
                                Err(error) => tracing::error!(error, "assignment rejected"),
                            }
                        }
                        Ok(None) => break,
                        Err(status) => {
                            tracing::warn!(error = status.message(), "watch stream ended");
                            break;
                        }
                    }
                }
            }
            Err(status) => {
                tracing::warn!(error = status.message(), code = ?status.code(), "cannot watch");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// Token rotation, log answers and (with `BuildKit`) builds, next to the reconcile loop.
fn spawn_side_tasks(
    channel: &Channel,
    token: &Arc<RwLock<String>>,
    options: &Options,
    auth: &BTreeMap<String, Value>,
    docker: &Engine,
) -> Result<(), String> {
    tokio::spawn(rotate(
        channel.clone(),
        Arc::clone(token),
        options.state_dir.clone(),
    ));
    tokio::spawn(answer_logs(
        channel.clone(),
        Arc::clone(token),
        docker.clone(),
    ));
    if let Some(builder) = options.builder.clone() {
        write_docker_config(&builder.docker_config, auth)?;
        tokio::spawn(take_builds(
            channel.clone(),
            Arc::clone(token),
            builder,
            options.state_dir.join("builds"),
        ));
    }
    Ok(())
}

/// Answers the control plane's log queries with the output of a workload's containers.
async fn answer_logs(channel: Channel, token: Arc<RwLock<String>>, docker: Engine) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let (tx, rx) = tokio::sync::mpsc::channel::<LogAnswer>(16);
        let mut client = RunnerClient::new(channel.clone());
        let Ok(request) = authorized(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            &token.read().await,
        ) else {
            return;
        };
        match client.logs(request).await {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut queries = response.into_inner();
                while let Ok(Some(query)) = queries.message().await {
                    let answer = log_answer(&docker, query).await;
                    if tx.send(answer).await.is_err() {
                        break;
                    }
                }
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot answer log queries"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn log_answer(docker: &Engine, query: LogQuery) -> LogAnswer {
    let containers = match docker.containers().await {
        Ok(containers) => containers,
        Err(error) => {
            return LogAnswer {
                id: query.id,
                lines: Vec::new(),
                error,
            };
        }
    };
    let mut lines = Vec::new();
    for container in containers
        .iter()
        .filter(|c| c.labels.get(WORKLOAD) == Some(&query.workload))
    {
        let replica = container
            .labels
            .get(REPLICA)
            .and_then(|r| r.parse().ok())
            .unwrap_or_default();
        match docker.logs(&container.id, query.tail.min(1000)).await {
            Ok(entries) => lines.extend(entries.into_iter().map(|e| LogLine {
                replica,
                stream: e.stream.to_owned(),
                time: e.time,
                text: e.text,
            })),
            Err(error) => tracing::warn!(error, "cannot read container logs"),
        }
    }
    if lines.is_empty() {
        // An isolate: its lines are in the hosts' logs (opngw ADR-0086).
        match crate::isolates::logs(docker, &query.workload, query.tail.min(1000)).await {
            Ok(isolate) => lines = isolate,
            Err(error) => tracing::warn!(error, "cannot read isolate logs"),
        }
    }
    LogAnswer {
        id: query.id,
        lines,
        error: String::new(),
    }
}

/// Docker `config.json` with the registry logins, for pushes by `buildctl`.
fn write_docker_config(dir: &Path, auth: &BTreeMap<String, Value>) -> Result<(), String> {
    let auths: serde_json::Map<String, Value> = auth
        .iter()
        .map(|(registry, login)| {
            let pair = format!(
                "{}:{}",
                login["username"].as_str().unwrap_or_default(),
                login["password"].as_str().unwrap_or_default()
            );
            (registry.clone(), json!({ "auth": STANDARD.encode(pair) }))
        })
        .collect();
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    crate::write_secret(
        &dir.join("config.json"),
        json!({ "auths": auths }).to_string().as_bytes(),
    )
}

/// Takes builds from the control plane one at a time and reports each result.
async fn take_builds(
    channel: Channel,
    token: Arc<RwLock<String>>,
    builder: crate::build::Builder,
    work: PathBuf,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let mut client = RunnerClient::new(channel.clone());
        let Ok(request) = authorized(BuildsRequest {}, &token.read().await) else {
            return;
        };
        match client.builds(request).await {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                while let Ok(Some(job)) = stream.message().await {
                    let live = crate::build_output::start(
                        channel.clone(),
                        Arc::clone(&token),
                        job.id.clone(),
                    );
                    let report = build_one(&builder, &work, job, live).await;
                    let Ok(request) = authorized(report, &token.read().await) else {
                        return;
                    };
                    if let Err(status) = client.build_result(request).await {
                        tracing::warn!(error = status.message(), "cannot report a build");
                    }
                }
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take builds"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn build_one(
    builder: &crate::build::Builder,
    work: &Path,
    job: BuildJob,
    live: Option<(crate::build_output::Sink, crate::build_output::Live)>,
) -> BuildReport {
    tracing::info!(build = job.id, image = job.image, "building");
    let spec = crate::build::Job {
        repository: job.repository,
        reference: job.reference,
        context: job.context,
        dockerfile: job.dockerfile,
        dockerfile_text: job.dockerfile_text,
        args: job.args.into_iter().collect(),
        image: job.image,
        git_token: Some(job.git_token).filter(|t| !t.is_empty()),
    };
    let (sink, live) = live.unzip();
    let outcome = builder.build(&spec, work, sink).await;
    if let Some(live) = live {
        live.finish().await;
    }
    if let Some(error) = &outcome.error {
        tracing::warn!(build = job.id, error, "build failed");
    }
    BuildReport {
        id: job.id,
        digest: outcome.digest.unwrap_or_default(),
        error: outcome.error.unwrap_or_default(),
        log: outcome.log,
    }
}

/// Replaces the node token when the control plane rotates it.
pub(crate) async fn rotate(channel: Channel, token: Arc<RwLock<String>>, state_dir: PathBuf) {
    let mut client = SyncClient::new(channel);
    loop {
        tokio::time::sleep(ROTATE).await;
        let Ok(request) = authorized(RotateRequest {}, &token.read().await) else {
            return;
        };
        match client.rotate(request).await {
            Ok(response) => {
                let next = response.into_inner().token;
                if next.is_empty() {
                    continue;
                }
                if let Err(error) =
                    crate::write_secret(&state_dir.join("node.token"), next.as_bytes())
                {
                    tracing::error!(error, "cannot store the rotated node token");
                    continue;
                }
                *token.write().await = next;
                tracing::info!("node token rotated");
            }
            Err(status) => tracing::warn!(error = status.message(), "token rotation failed"),
        }
    }
}

/// Last readiness check of a container.
struct Probe {
    at: Instant,
    ok: bool,
}

struct Runner {
    /// The isolate hosts (opngw ADR-0086).
    hosts: crate::isolates::Hosts,
    /// Image pulls in the background, shared with `hosts`.
    pulls: crate::pulls::Pulls,
    docker: Engine,
    /// Which engine `docker` is, and so which kinds of workload it runs.
    engine: crate::engine::Kind,
    publish: String,
    subnets: crate::docker::SubnetPool,
    allow: Vec<String>,
    auth: BTreeMap<String, Value>,
    health: HashMap<String, Probe>,
    /// Since when each container has been ready.
    ready_since: HashMap<String, Instant>,
    /// When each running container was first seen running, until it passes its first readiness
    /// check (or [`STARTUP`] ends).
    starting: HashMap<String, Instant>,
    /// Whether the last pass created containers: they appear in the next pass's listing only,
    /// so that pass follows after [`FAST`] instead of [`TICK`].
    created: bool,
    /// For secret values at container creation.
    control: RunnerClient<Channel>,
    channel: Channel,
    state_dir: PathBuf,
    token: Arc<RwLock<String>>,
    /// Container of the bindings proxy, detached from networks before they are removed.
    proxy: Option<String>,
    /// Networks of environments with bindings: kept while the environment sleeps (opngw
    /// ADR-0085), so the proxy stays attached.
    bound: watch::Receiver<BTreeSet<String>>,
    /// Tells the bindings sync that networks were created.
    networks_created: Arc<tokio::sync::Notify>,
    /// Volumes and objects directories the control plane retired (opngw ADR-0120 addendum).
    retired: watch::Receiver<Arc<crate::volumes::Retired>>,
    /// The objects volume in the runner's file system, and the lock its backups hold.
    objects: Option<(PathBuf, crate::objects_backup::Lock)>,
    /// Retired entries that could not be removed (warned about once).
    unremovable: BTreeSet<String>,
    /// The class hosts of container components (opngw ADR-0121).
    classes: crate::classhosts::ClassHosts,
    /// The installation's root CA (`--ca`), trusted in application containers (opngw ADR-0137).
    trust: Vec<u8>,
    /// The components' identities (opngw ADR-0162 §2).
    identities: crate::identity::Identities,
    /// This host's gVisor and its last probe (opngw ADR-0169).
    sandbox: crate::sandbox::Sandbox,
    /// The runtime class of each workload of the assignment (opngw ADR-0169).
    runtimes: Arc<crate::sandbox::Runtimes>,
    /// The state directory and the engine's data directories, watched for free space.
    watched: Vec<PathBuf>,
    /// The latest measurement of the disk, for the next report.
    disk: crate::disk::Latest,
    /// The latest measurement of the memory, for the next report (M18).
    memory: crate::memory::Latest,
}

/// Whether a running container's readiness check is due: every `interval` once it passed, every
/// [`FAST`] while it starts.
fn probe_due(probe: Option<&Probe>, starting: bool, interval: Duration) -> bool {
    probe.is_none_or(|p| {
        let pace = if starting && !p.ok { FAST } else { interval };
        p.at.elapsed() >= pace
    })
}

/// Whether the runner reconciles at the [`FAST`] pace: right after it created containers (a
/// woken environment's are listed and probed only in the next pass, opngw ADR-0085) and while
/// a container is in its first [`STARTUP`] without having passed its readiness check.
fn containers_starting(created: bool, starting: &HashMap<String, Instant>) -> bool {
    created || starting.values().any(|since| since.elapsed() < STARTUP)
}

/// Networks no assigned workload uses and no environment with bindings needs. The isolate
/// hosts' network is never one: a stopped host has nothing attached for a moment, and removing
/// the network then keeps it from starting again in place (on TST on 2026-12-08 an out-of-memory
/// kill became 108 s of 404 while each pass removed the network the isolate hosts had created).
pub(crate) fn unused_networks(
    existing: &[String],
    desired: &[Workload],
    bound: &BTreeSet<String>,
) -> Vec<String> {
    let wanted: BTreeSet<String> = desired.iter().map(reconcile::network_name).collect();
    existing
        .iter()
        .filter(|n| {
            !wanted.contains(*n) && !bound.contains(*n) && n.as_str() != crate::isolates::NETWORK
        })
        .cloned()
        .collect()
}

/// workerd's object hosts as object hosts of their environments (opngw ADR-0121 §16): the
/// isolates of an environment with workerd namespaces and how they are doing.
fn workerd_object_hosts(
    desired: &[crate::isolates::Desired],
    hosted: &[Container],
) -> Vec<crate::classhosts::ObjectHostReport> {
    let mut hosts: BTreeMap<(String, String), crate::classhosts::ObjectHostReport> =
        BTreeMap::new();
    for d in desired {
        let described = crate::workerd::described_objects(&d.workload.env);
        if described.is_empty() {
            continue;
        }
        let w = &d.workload;
        let host = hosts
            .entry((w.application.clone(), w.environment.clone()))
            .or_insert_with(|| crate::classhosts::ObjectHostReport {
                application: w.application.clone(),
                environment: w.environment.clone(),
                runtime: "isolate".into(),
                state: "running".into(),
                language: "javascript".into(),
                classes: described.iter().map(|o| o.class_name.clone()).collect(),
                ..crate::classhosts::ObjectHostReport::default()
            });
        let state = hosted
            .iter()
            .find(|c| c.workload == w.id)
            .map_or("asleep", |c| c.state.as_str());
        match state {
            "failed" => {
                host.state = "failed".into();
                if let Some(c) = hosted.iter().find(|c| c.workload == w.id) {
                    host.message.clone_from(&c.message);
                }
            }
            "starting" if host.state != "failed" => host.state = "starting".into(),
            "asleep" if host.state == "running" && d.isolate.asleep => {
                host.state = "asleep".into();
            }
            _ => {}
        }
    }
    hosts.into_values().collect()
}

/// The managed container's workload, replica and fingerprint from its labels.
fn identity(container: &Listed) -> Option<(String, u32, String)> {
    Some((
        container.labels.get(WORKLOAD)?.clone(),
        container.labels.get(REPLICA)?.parse().ok()?,
        container.labels.get(FINGERPRINT)?.clone(),
    ))
}

impl Runner {
    /// Copies a tar archive to `/` of a container (created or running).
    async fn copy_into(&self, id: &str, name: &str, archive: &[u8]) -> Result<(), String> {
        let path = self.state_dir.join(format!(".copy-{name}.tar"));
        let copied = match std::fs::write(&path, archive) {
            Ok(()) => self.docker.put_archive(id, "/", &path).await,
            Err(e) => Err(e.to_string()),
        };
        let _ = std::fs::remove_file(&path);
        copied
    }

    /// Signs missing and expiring component identities and copies renewed ones into the running
    /// containers of their workloads (opngw ADR-0162 §2).
    async fn refresh_identities(&mut self, workloads: &[Workload], listed: &[Listed]) {
        let assigned: BTreeSet<&str> = workloads.iter().map(|w| w.id.as_str()).collect();
        self.identities.retain(&assigned);
        let due = self.identities.due(workloads);
        if due.is_empty() {
            return;
        }
        let token = self.token.read().await.clone();
        let renewed = self.identities.sign(&mut self.control, &token, &due).await;
        for container in listed {
            let Some((workload, _, _)) = identity(container) else {
                continue;
            };
            if container.state != "running" || !renewed.contains(&workload) {
                continue;
            }
            let Some(archive) = self.identities.archive(&workload) else {
                continue;
            };
            if let Err(error) = self.copy_into(&container.id, &container.id, &archive).await {
                tracing::warn!(workload, error, "cannot renew a container's identity");
            }
        }
    }

    /// Whether a container is in its first [`STARTUP`] and not ready yet.
    fn is_starting(&self) -> bool {
        self.hosts.is_starting()
            || self.classes.is_starting()
            || containers_starting(self.created, &self.starting)
    }

    /// One pass: check, plan, act, and build the report.
    async fn reconcile(
        &mut self,
        all: &Assignment,
        isolates: &Isolates,
        asleep: &Asleep,
    ) -> (RunnerReport, Vec<crate::classhosts::ObjectHostReport>) {
        let mut errors: Vec<String> = Vec::new();
        // Isolates run in workerd hosts, everything else as containers.
        let (isolate_workloads, all_containers): (Vec<Workload>, Vec<Workload>) = all
            .workloads
            .iter()
            .cloned()
            .partition(|w| isolates.contains_key(&w.id));
        // Sleeping containers run no replicas, only their class hosts while needed (ADR-0121 §2).
        let containers: Vec<Workload> = all_containers
            .iter()
            .filter(|w| !asleep.contains(&w.id))
            .cloned()
            .collect();
        let (isolate_workloads, unrun) = self.unrun_isolates(isolate_workloads, &mut errors);
        let desired: Vec<crate::isolates::Desired> = isolate_workloads
            .into_iter()
            .filter_map(|workload| {
                let isolate = isolates.get(&workload.id)?.clone();
                Some(crate::isolates::Desired { workload, isolate })
            })
            .collect();
        let assignment = &Assignment {
            version: all.version,
            workloads: containers,
            ..Default::default()
        };
        let mut failed: BTreeMap<(String, u32), String> = BTreeMap::new();
        let mut frozen: BTreeSet<String> = assignment
            .workloads
            .iter()
            .filter(|w| !allowed(&w.image, &self.allow))
            .map(|w| {
                errors.push(format!(
                    "{}: image repository not allowed on this runner",
                    w.id
                ));
                w.id.clone()
            })
            .collect();
        self.unrun_postgres(&assignment.workloads, &mut frozen, &mut failed, &mut errors);
        let listed = match self.docker.containers().await {
            Ok(listed) => listed,
            Err(error) => {
                let report = RunnerReport {
                    version: assignment.version,
                    error: error.chars().take(1024).collect(),
                    containers: Vec::new(),
                    // Object hosts go in classhosts::Report.
                    ..Default::default()
                };
                return (report, Vec::new());
            }
        };
        self.check_health(&assignment.workloads, &listed).await;
        self.refresh_identities(&assignment.workloads, &listed)
            .await;
        let observed = self.observe(&assignment.workloads, &listed);
        let actions = reconcile::plan(&assignment.workloads, &frozen, &observed);
        let created = self
            .act(&assignment.workloads, actions, &mut failed, &mut errors)
            .await;
        self.created = created;
        if created {
            // New networks get the bindings proxy without waiting for its next pass.
            self.networks_created.notify_one();
        }
        // A sleeping environment keeps its network for its class hosts.
        self.remove_unused_networks(&all_containers).await;
        let mut containers = self.report(&assignment.workloads, failed).await;
        containers.extend(unrun);
        // Outdated class hosts stop before workerd's object hosts start: a restore of their
        // environment may come with the new version (opngw ADR-0121).
        if self.engine.runs(Workloads::ClassHosts) {
            errors.extend(self.classes.stop_outdated(&all_containers).await);
        }
        self.hosts.refresh_identities(&desired).await;
        let (hosted, host_errors) = self.hosts.reconcile(&desired).await;
        let mut object_hosts = workerd_object_hosts(&desired, &hosted);
        containers.extend(hosted);
        errors.extend(host_errors);
        // Class hosts after the components' containers: their networks exist then.
        let (class_hosts, class_errors) = self
            .class_hosts(&all_containers, &assignment.workloads, asleep)
            .await;
        object_hosts.extend(class_hosts);
        errors.extend(class_errors);
        // Last: the containers and object hosts of removed workloads are gone by now.
        self.remove_retired(&all.workloads).await;
        errors.extend(crate::disk::warnings(&self.watched));
        let error: String = errors.join("; ").chars().take(1024).collect();
        let report = RunnerReport {
            version: assignment.version,
            error,
            containers,
            disk: self
                .disk
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
            memory: self
                .memory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
            ..Default::default()
        };
        (report, object_hosts)
    }

    /// Carries out a pass's actions; whether it created a container. A container whose image is
    /// still being pulled is created in a later pass.
    async fn act(
        &mut self,
        workloads: &[Workload],
        actions: Vec<Action>,
        failed: &mut BTreeMap<(String, u32), String>,
        errors: &mut Vec<String>,
    ) -> bool {
        let mut created = false;
        for action in actions {
            let result = match &action {
                Action::Create { workload, replica } => {
                    let workload = &workloads[*workload];
                    match self.create(workload, *replica).await {
                        // Created in a later pass, once the image is there.
                        Err(error) if crate::pulls::is_pulling(&error) => continue,
                        Err(error) => {
                            created = true;
                            failed.insert((workload.id.clone(), *replica), error.clone());
                            Err(error)
                        }
                        Ok(()) => {
                            created = true;
                            Ok(())
                        }
                    }
                }
                Action::Start { id } => self.docker.start(id).await,
                Action::Remove { id } => {
                    self.health.remove(id);
                    self.docker.remove(id).await
                }
            };
            if let Err(error) = result {
                tracing::warn!(?action, error, "action failed");
                errors.push(error);
            }
        }
        created
    }

    /// Containers with their readiness. A container counts as ready only after it has been
    /// running (and passing its readiness check) for [`DRAIN`], so the control plane can point
    /// the gateway at it before the container it replaces goes.
    fn observe(&mut self, desired: &[Workload], listed: &[Listed]) -> Vec<Observed> {
        let now = Instant::now();
        let mut observed = Vec::with_capacity(listed.len());
        for c in listed {
            let Some((workload, replica, fingerprint)) = identity(c) else {
                continue;
            };
            let checked = desired
                .iter()
                .find(|w| w.id == workload)
                .is_some_and(|w| w.health.is_some() || w.postgres_backup);
            let up =
                c.state == "running" && (!checked || self.health.get(&c.id).is_some_and(|p| p.ok));
            let ready = if up {
                let since = *self.ready_since.entry(c.id.clone()).or_insert(now);
                now.duration_since(since) >= DRAIN
            } else {
                self.ready_since.remove(&c.id);
                false
            };
            // A container on another runtime than its workload's is replaced (ADR-0169).
            let fingerprint = if crate::sandbox::matches(
                &c.labels,
                self.runtimes.get(&workload).map(String::as_str),
            ) {
                fingerprint
            } else {
                String::new()
            };
            observed.push(Observed {
                id: c.id.clone(),
                workload,
                replica,
                fingerprint,
                state: c.state.clone(),
                ready,
            });
        }
        let present: BTreeSet<&str> = listed.iter().map(|c| c.id.as_str()).collect();
        self.ready_since
            .retain(|id, _| present.contains(id.as_str()));
        observed
    }

    /// Probes running containers whose readiness check is due.
    async fn check_health(&mut self, desired: &[Workload], listed: &[Listed]) {
        let now = Instant::now();
        let running: BTreeSet<&str> = listed
            .iter()
            .filter(|c| c.state == "running")
            .map(|c| c.id.as_str())
            .collect();
        self.starting.retain(|id, _| running.contains(id.as_str()));
        for container in listed.iter().filter(|c| c.state == "running") {
            if !self.health.get(&container.id).is_some_and(|p| p.ok) {
                self.starting.entry(container.id.clone()).or_insert(now);
            }
            let Some((id, ..)) = identity(container) else {
                continue;
            };
            let Some(workload) = desired.iter().find(|w| w.id == id) else {
                continue;
            };
            // PostgreSQL is ready once it answers on TCP: during the first start it runs initdb
            // and a socket-only server first, and a release step (migrations) would fail.
            if workload.postgres_backup && workload.health.is_none() {
                let due = self
                    .health
                    .get(&container.id)
                    .is_none_or(|p| !p.ok && p.at.elapsed() >= POSTGRES_PROBE);
                if due {
                    let ok = self
                        .docker
                        .exec_output(
                            &container.id,
                            "postgres",
                            &["pg_isready", "-q", "-h", "127.0.0.1", "-p", "5432"],
                        )
                        .await
                        .is_ok();
                    self.health.insert(
                        container.id.clone(),
                        Probe {
                            at: Instant::now(),
                            ok,
                        },
                    );
                }
                continue;
            }
            let Some(health) = workload.health.as_ref() else {
                continue;
            };
            let Some(port) = container.published else {
                continue;
            };
            let starting = self
                .starting
                .get(&container.id)
                .is_some_and(|since| since.elapsed() < STARTUP);
            let interval = Duration::from_secs(u64::from(health.interval_seconds));
            if !probe_due(self.health.get(&container.id), starting, interval) {
                continue;
            }
            let address = format!("{}:{port}", self.publish);
            let timeout = Duration::from_secs(u64::from(health.timeout_seconds));
            let timeout = if starting {
                timeout.min(FAST * 4)
            } else {
                timeout
            };
            // A component with `mtls` serves TLS: checked with its own identity (opngw ADR-0162
            // §3); not ready while it has none.
            let tls = if workload.env.contains_key(MTLS_VARIABLE) {
                match self.identities.probe_tls(&workload.id, &workload.component) {
                    Some(tls) => Some(tls),
                    None => continue,
                }
            } else {
                None
            };
            let ok = crate::docker::probe(&address, &health.path, timeout, tls)
                .await
                .is_ok();
            if ok {
                self.starting.remove(&container.id);
            }
            self.health.insert(
                container.id.clone(),
                Probe {
                    at: Instant::now(),
                    ok,
                },
            );
        }
    }

    async fn create(&self, workload: &Workload, replica: u32) -> Result<(), String> {
        self.docker
            .ensure_network(&reconcile::network_name(workload), &self.subnets)
            .await?;
        for mount in &workload.volumes {
            self.docker
                .ensure_volume(&reconcile::volume_name(&mount.name))
                .await?;
        }
        if !self.docker.has_image(&workload.image).await? {
            let auth = registry_login(&self.auth, &workload.image);
            self.pulls
                .ensure(&self.docker, &workload.image, auth, "container")
                .await?;
        }
        let name = reconcile::container_name(workload, replica);
        let secrets = if workload.secrets.is_empty() {
            HashMap::new()
        } else {
            let request = SecretsRequest {
                workload: workload.id.clone(),
            };
            let request = authorized(request, &self.token.read().await)?;
            self.control
                .clone()
                .secrets(request)
                .await
                .map_err(|status| format!("secrets: {}", status.message()))?
                .into_inner()
                .values
        };
        // A requested PostgreSQL restore rebuilds the data directory first (ADR-0070).
        crate::pgbackup::restore_if_requested(
            &self.docker,
            &self.channel,
            &self.token,
            workload,
            &self.state_dir,
        )
        .await?;
        let mut config = reconcile::container_config(workload, replica, &self.publish, &secrets);
        // gVisor for a sandboxed component, never runc instead (ADR-0169).
        crate::sandbox::apply(
            &mut config,
            self.runtimes.get(&workload.id).map(String::as_str),
            &self.sandbox.status(),
        )?;
        crate::internal_dns::configure(
            &self.docker,
            &reconcile::network_name(workload),
            &mut config,
        )
        .await;
        // The installation's root CA, for calls to the application's own hosts (opngw ADR-0137).
        let trust = reconcile::trust(&mut config, &self.trust);
        // The component's identity (opngw ADR-0162 §2); without one it starts all the same.
        let identity = self.identities.archive(&workload.id);
        if identity.is_some()
            && let Some(env) = config["Env"].as_array_mut()
        {
            env.push(serde_json::json!(format!(
                "{}={}",
                crate::identity::IDENTITY_VARIABLE,
                crate::identity::IDENTITY_DIR
            )));
        }
        let id = self.docker.create_config(&name, &config).await?;
        if let Some(archive) = trust
            && let Err(error) = self.copy_into(&id, &name, &archive).await
        {
            let _ = self.docker.remove(&id).await;
            return Err(format!("trusted CA: {error}"));
        }
        if let Some(archive) = identity
            && let Err(error) = self.copy_into(&id, &name, &archive).await
        {
            let _ = self.docker.remove(&id).await;
            return Err(format!("identity: {error}"));
        }
        self.docker.start(&id).await?;
        tracing::info!(workload = workload.id, replica, "container started");
        Ok(())
    }

    /// Removes the retired volumes and objects directories no workload of the assignment uses
    /// (opngw ADR-0120 addendum); what fails is tried again in the next pass, and warned about
    /// once.
    async fn remove_retired(&mut self, desired: &[Workload]) {
        let retired = self.retired.borrow().clone();
        if !retired.volumes.is_empty() {
            match self.docker.volumes().await {
                Ok(managed) => {
                    for volume in
                        crate::volumes::removable_volumes(&retired.volumes, desired, &managed)
                    {
                        match self.docker.remove_volume(&volume).await {
                            Ok(()) => {
                                self.unremovable.remove(&volume);
                                tracing::info!(volume, "retired volume removed");
                            }
                            Err(error) => {
                                if self.unremovable.insert(volume.clone()) {
                                    tracing::warn!(volume, error, "cannot remove a retired volume");
                                }
                            }
                        }
                    }
                }
                Err(error) => tracing::warn!(error, "cannot list volumes"),
            }
        }
        let Some((root, lock)) = &self.objects else {
            return;
        };
        let directories = crate::volumes::removable_objects(&retired.objects, desired);
        if directories.is_empty() {
            return;
        }
        let _backups = lock.lock().await;
        for directory in directories {
            match crate::volumes::remove_objects(root, directory) {
                Ok(true) => {
                    self.unremovable.remove(directory);
                    tracing::info!(
                        directory,
                        "Durable Objects of a removed environment removed"
                    );
                }
                Ok(false) => {}
                Err(error) => {
                    if self.unremovable.insert(directory.to_owned()) {
                        tracing::warn!(
                            directory,
                            error,
                            "cannot remove a retired objects directory"
                        );
                    }
                }
            }
        }
    }

    async fn remove_unused_networks(&self, desired: &[Workload]) {
        let Ok(networks) = self.docker.networks().await else {
            return;
        };
        let bound = self.bound.borrow().clone();
        for network in &unused_networks(&networks, desired, &bound) {
            // The bindings proxy leaves first; the runner attaches it again when needed.
            if let Some(proxy) = &self.proxy {
                let _ = self.docker.disconnect(network, proxy).await;
            }
            // Fails while containers are still attached; the next pass tries again.
            let _ = self.docker.remove_network(network).await;
        }
    }

    /// State of every managed container, plus replicas that could not be created.
    /// The isolates this runner's engine runs, and a failed report with the reason for each of
    /// the others (ADR-0169 addendum, B2).
    fn unrun_isolates(
        &self,
        isolates: Vec<Workload>,
        errors: &mut Vec<String>,
    ) -> (Vec<Workload>, Vec<Container>) {
        if self.engine.runs(Workloads::Isolates) {
            return (isolates, Vec::new());
        }
        let reason = self.engine.refusal(Workloads::Isolates);
        let unrun = isolates
            .iter()
            .map(|workload| {
                errors.push(format!("{}: {reason}", workload.id));
                Container {
                    workload: workload.id.clone(),
                    state: "failed".into(),
                    fingerprint: workload.fingerprint(),
                    message: reason.clone(),
                    ..Container::default()
                }
            })
            .collect();
        (Vec::new(), unrun)
    }

    /// PostgreSQL instances where the engine does not run them: not started, and failed with the
    /// reason (ADR-0169 addendum, B2).
    fn unrun_postgres(
        &self,
        workloads: &[Workload],
        frozen: &mut BTreeSet<String>,
        failed: &mut BTreeMap<(String, u32), String>,
        errors: &mut Vec<String>,
    ) {
        if self.engine.runs(Workloads::Postgres) {
            return;
        }
        let reason = self.engine.refusal(Workloads::Postgres);
        for workload in workloads.iter().filter(|w| w.postgres_backup) {
            errors.push(format!("{}: {reason}", workload.id));
            frozen.insert(workload.id.clone());
            failed.insert((workload.id.clone(), 0), reason.clone());
        }
    }

    /// The class hosts of the container workloads (and the PostgreSQL instances' settings), or,
    /// where the engine does not run them, each reported as failed with the reason.
    async fn class_hosts(
        &mut self,
        all: &[Workload],
        running: &[Workload],
        asleep: &Asleep,
    ) -> (Vec<crate::classhosts::ObjectHostReport>, Vec<String>) {
        if self.engine.runs(Workloads::Postgres) {
            self.classes.postgres_instances(running).await;
        }
        if self.engine.runs(Workloads::ClassHosts) {
            self.classes.reconcile(all, asleep).await
        } else {
            unrun_class_hosts(all, self.engine)
        }
    }

    async fn report(
        &self,
        desired: &[Workload],
        failed: BTreeMap<(String, u32), String>,
    ) -> Vec<Container> {
        let listed = self.docker.containers().await.unwrap_or_default();
        let mut containers = Vec::with_capacity(listed.len() + failed.len());
        for c in &listed {
            let Some((workload, replica, fingerprint)) = identity(c) else {
                continue;
            };
            let spec = desired.iter().find(|w| w.id == workload);
            let probe = self.health.get(&c.id);
            let (state, exit_code) = match c.state.as_str() {
                "running" => match (spec.and_then(|w| w.health.as_ref()), probe) {
                    (None, Some(p)) if spec.is_some_and(|w| w.postgres_backup) => {
                        if p.ok {
                            ("healthy", None)
                        } else {
                            ("starting", None)
                        }
                    }
                    (None, None) if spec.is_some_and(|w| w.postgres_backup) => ("starting", None),
                    (None, _) => ("running", None),
                    (Some(_), None) => ("starting", None),
                    (Some(_), Some(p)) if p.ok => ("healthy", None),
                    // Not ready yet in its first minute: still starting, not a problem.
                    (Some(_), Some(_))
                        if self
                            .starting
                            .get(&c.id)
                            .is_some_and(|since| since.elapsed() < STARTUP) =>
                    {
                        ("starting", None)
                    }
                    (Some(_), Some(_)) => ("unhealthy", None),
                },
                "created" => ("starting", None),
                "exited" | "dead" => {
                    let code = self.docker.exit_code(&c.id).await.ok().flatten();
                    let finished = spec.is_some_and(|w| w.kind == WorkloadKind::Release);
                    if finished && code == Some(0) {
                        ("exited", code)
                    } else {
                        ("failed", code)
                    }
                }
                _ => ("failed", None),
            };
            containers.push(Container {
                workload,
                replica,
                state: state.to_owned(),
                fingerprint,
                address: c
                    .published
                    .map_or_else(String::new, |port| format!("{}:{port}", self.publish)),
                exit_code,
                message: if state == "failed" {
                    c.state.clone()
                } else {
                    String::new()
                },
                ..Container::default()
            });
        }
        for ((workload, replica), message) in failed {
            let fingerprint = desired
                .iter()
                .find(|w| w.id == workload)
                .map_or_else(String::new, Workload::fingerprint);
            containers.push(Container {
                workload,
                replica,
                state: "failed".into(),
                fingerprint,
                address: String::new(),
                exit_code: None,
                message: message.chars().take(512).collect(),
                ..Container::default()
            });
        }
        containers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn class_hosts_on_an_engine_without_them_are_failed_with_the_reason() {
        let bindings = serde_json::json!({
            "counters": { "kind": "durable_object", "class_name": "Counter", "component": "api",
                "runtime": "container", "unique_key": "app-production-Counter" },
        });
        let with_class = Workload {
            id: "w1".into(),
            application: "app".into(),
            environment: "production".into(),
            component: "api".into(),
            port: Some(8080),
            env: std::collections::BTreeMap::from([(
                "OPNGW_BINDINGS".to_owned(),
                bindings.to_string(),
            )]),
            ..Workload::default()
        };
        let plain = Workload {
            id: "w2".into(),
            component: "web".into(),
            port: Some(8080),
            ..Workload::default()
        };
        let (reports, errors) =
            unrun_class_hosts(&[with_class, plain], crate::engine::Kind::Containerd);
        assert_eq!(reports.len(), 1);
        assert_eq!(
            (reports[0].state.as_str(), reports[0].component.as_str()),
            ("failed", "api")
        );
        assert_eq!(reports[0].classes, ["Counter"]);
        assert_eq!(
            reports[0].message,
            "this runner (containerd) does not run class-hosts yet"
        );
        assert_eq!(
            errors,
            ["w1: this runner (containerd) does not run class-hosts yet"]
        );
    }

    #[test]
    fn query_claims_only_where_the_engine_runs_postgres() {
        assert_eq!(
            capabilities(crate::engine::Kind::Docker),
            [crate::pgquery::QUERY_CLAIMS]
        );
        assert_eq!(
            capabilities(crate::engine::Kind::Containerd),
            Vec::<String>::new()
        );
    }

    #[test]
    fn pulls_log_in_to_the_images_registry() {
        let auth = BTreeMap::from([(
            "registry.opngw.test".to_owned(),
            json!({ "username": "runner", "password": "p" }),
        )]);
        assert_eq!(
            registry_login(&auth, "registry.opngw.test/t/app/container-a@sha256:ab"),
            Some(
                json!({ "username": "runner", "password": "p", "serveraddress": "registry.opngw.test" })
            )
        );
        assert_eq!(registry_login(&auth, "ghcr.io/acme/app:1"), None);
    }

    #[test]
    fn the_pass_after_creating_containers_comes_fast() {
        let mut starting = HashMap::new();
        assert!(!containers_starting(false, &starting));
        // Created in this pass: not listed yet, but the next pass must not wait a whole tick.
        assert!(containers_starting(true, &starting));
        starting.insert("c".to_owned(), Instant::now());
        assert!(containers_starting(false, &starting));
        let long_ago = Instant::now().checked_sub(STARTUP * 2).unwrap();
        starting.insert("c".to_owned(), long_ago);
        assert!(!containers_starting(false, &starting));
    }

    #[test]
    fn starting_containers_are_probed_fast_until_they_pass() {
        let interval = Duration::from_secs(10);
        assert!(probe_due(None, true, interval));
        assert!(probe_due(None, false, interval));
        let failed = Probe {
            at: Instant::now()
                .checked_sub(FAST * 2)
                .unwrap_or_else(Instant::now),
            ok: false,
        };
        assert!(probe_due(Some(&failed), true, interval));
        assert!(!probe_due(Some(&failed), false, interval));
        let passed = Probe {
            at: Instant::now()
                .checked_sub(FAST * 2)
                .unwrap_or_else(Instant::now),
            ok: true,
        };
        assert!(!probe_due(Some(&passed), true, interval));
    }

    #[test]
    fn networks_of_sleeping_environments_with_bindings_and_isolate_hosts_stay() {
        let workload = |network: &str| Workload {
            network: network.into(),
            ..Workload::default()
        };
        let existing = vec![
            "opngw-a-production".to_owned(),
            "opngw-b-preview".to_owned(),
            "opngw-c-gone".to_owned(),
            crate::isolates::NETWORK.to_owned(),
        ];
        let bound: BTreeSet<String> = ["opngw-b-preview".to_owned()].into();
        assert_eq!(
            unused_networks(&existing, &[workload("a-production")], &bound),
            vec!["opngw-c-gone".to_owned()]
        );
    }

    #[test]
    fn registries_are_allowed_by_repository_prefix() {
        let digest = format!("@sha256:{}", "0".repeat(64));
        let allow = vec![
            "ghcr.io/acme".to_owned(),
            "docker.io/library/postgres".to_owned(),
        ];
        assert!(allowed(&format!("ghcr.io/acme/web{digest}"), &allow));
        assert!(allowed(&format!("postgres:18-alpine{digest}"), &allow));
        assert!(!allowed(&format!("ghcr.io/acme-evil/web{digest}"), &allow));
        assert!(!allowed(&format!("postgresql{digest}"), &allow));
        assert!(!allowed(&format!("ghcr.io/acme/web{digest}"), &[]));
    }
}
