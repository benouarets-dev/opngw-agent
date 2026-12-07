//! Host agent: enrollment, runtime diagnostics, the runner for hosted applications (M18) and the
//! storage and database nodes (M19).

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};

mod binding_calls;
mod bindings;
mod bindings_pg;
mod bindings_rpc;
mod bindsync;
mod browser;
mod build;
mod build_output;
mod classhosts;
mod container_jobs;
mod containerd;
mod containers;
mod database;
mod disk;
mod dns_server;
mod docker;
mod engine;
mod identity;
mod internal_dns;
mod invocations;
mod isolates;
mod log_driver;
mod media;
mod memory;
mod objects_backup;
mod pgbackup;
mod pgjobs;
mod pgquery;
mod policy;
mod pulls;
mod queue_signal;
mod reconcile;
mod run;
mod sandbox;
mod storage;
mod tar;
#[cfg(test)]
mod testing;
mod volumes;
mod workerd;

/// Version the agent reports to the control plane: `OPNGW_BUILD_VERSION` at build time when set
/// (a lab build such as `0.2.0-dev.202612051504`, built with the control plane of that version),
/// else the crate version. The control plane enables features by this version.
const VERSION: &str = match option_env!("OPNGW_BUILD_VERSION") {
    Some(version) if !version.is_empty() => version,
    _ => env!("CARGO_PKG_VERSION"),
};

#[derive(Debug, Parser)]
#[command(version = VERSION)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Enroll this host with a one-time opngw setup key.
    Enroll {
        /// TLS gRPC endpoint, for example `https://opngw.example:7443`.
        #[arg(long)]
        endpoint: String,
        /// CA certificate in PEM format used to verify the control plane.
        #[arg(long)]
        ca: PathBuf,
        /// File containing the one-time setup key.
        #[arg(long)]
        setup_key_file: PathBuf,
        /// Suggested host name; defaults to HOSTNAME or /etc/hostname.
        #[arg(long)]
        name: Option<String>,
        /// Directory for the node token and snapshot signing key.
        #[arg(long, default_value = "/var/lib/opngw-agent")]
        state_dir: PathBuf,
    },
    /// Run hosted applications as a runner node (enroll with a `runner` setup key first).
    Run(Box<RunArgs>),
    /// Succeeds only under gVisor's kernel: the runner's probe runs it under `runsc` (opngw
    /// ADR-0169).
    SandboxProbe,
    /// Serve object storage as a storage node (enroll with a `storage` setup key first).
    Storage(Box<ServiceArgs>),
    /// Serve SQLite databases as a database node (enroll with a `database` setup key first).
    Database(Box<ServiceArgs>),
    /// Run the WebRTC SFU as a media node (opngw ADR-0155; enroll with a `media` setup key).
    Media(Box<MediaArgs>),
    /// Build images as a builder node (opngw ADR-0167; enroll with a `builder` setup key): takes
    /// build jobs only and drives `BuildKit`, without the Docker Engine or workloads.
    Build(Box<BuildArgs>),
    /// The shared bindings proxy of a runner host (opngw ADR-0083); the runner attaches it to the
    /// environment networks and writes its configuration.
    Bindings {
        /// Configuration the runner writes.
        #[arg(
            long,
            env = "OPNGW_BINDINGS_CONFIG",
            default_value = "/var/lib/opngw-bindings/bindings.json"
        )]
        config: PathBuf,
        /// HTTP listener (S3, SQLite query API, the SDK endpoint).
        #[arg(long, env = "OPNGW_BINDINGS_HTTP", default_value = "0.0.0.0:80")]
        http: String,
        /// PostgreSQL listener.
        #[arg(long, env = "OPNGW_BINDINGS_POSTGRES", default_value = "0.0.0.0:5432")]
        postgres: String,
        /// Log in a human-readable format instead of JSON.
        #[arg(long)]
        pretty: bool,
    },
    /// The internal DNS resolver of a runner host (opngw ADR-0118); the runner attaches it to the
    /// environment networks and writes its file.
    Dns {
        /// File the runner writes.
        #[arg(
            long,
            env = "OPNGW_DNS_FILE",
            default_value = "/var/lib/opngw-dns/dns.json"
        )]
        file: PathBuf,
        /// Listener with the platform view (node names), e.g. the container's address in the
        /// platform network with port 53; none without it.
        #[arg(long, env = "OPNGW_DNS_PLATFORM_LISTEN")]
        platform_listen: Option<std::net::SocketAddr>,
        /// Listener with the shared view (services only) for workloads outside environment
        /// networks, e.g. `0.0.0.0:5353`, which the compose file publishes on the runner's
        /// publish address as port 53 (opngw ADR-0118 addendum 2026-12-06); none without it.
        #[arg(long, env = "OPNGW_DNS_SHARED_LISTEN")]
        shared_listen: Option<std::net::SocketAddr>,
        /// Log in a human-readable format instead of JSON.
        #[arg(long)]
        pretty: bool,
    },
    /// Validate a workload request against an exact image allowlist and safe defaults.
    ValidateWorkload {
        /// JSON workload request.
        #[arg(long)]
        spec: PathBuf,
        /// Text file with one exact image reference per line.
        #[arg(long)]
        image_allowlist: PathBuf,
    },
    /// Manage an existing opngw-owned containerd workload.
    Workload {
        #[command(subcommand)]
        action: WorkloadAction,
        /// Containerd namespace; must begin with `opngw-`.
        #[arg(long)]
        namespace: String,
        /// Container ID; must begin with `opngw-`.
        #[arg(long)]
        id: String,
        /// Text file with one exact image reference per line.
        #[arg(long)]
        image_allowlist: PathBuf,
        /// Absolute containerd gRPC Unix socket.
        #[arg(long, default_value = "/run/containerd/containerd.sock")]
        containerd_socket: PathBuf,
    },
    /// The containerd engine's log driver: containerd's shim starts it per task with the task's
    /// output (opngw ADR-0169 addendum, requirement 3).
    #[command(hide = true)]
    LogDriver {
        /// Directory of the container's log files.
        dir: PathBuf,
    },
    /// Check the local containerd API and locate the shim for a workload type.
    CheckRuntime {
        /// Absolute path of the containerd gRPC Unix socket.
        #[arg(long, default_value = "/run/containerd/containerd.sock")]
        containerd_socket: PathBuf,

        /// Directory containing the shim. Repeat to check additional directories.
        #[arg(long, default_values = ["/usr/local/bin", "/usr/bin"])]
        shim_dir: Vec<PathBuf>,

        /// Which type of workload the host will run.
        #[arg(long, value_enum, default_value = "linux")]
        workload: Workload,
    },
}

/// Options of `opngw-agent run`.
#[derive(Debug, clap::Args)]
struct RunArgs {
    /// TLS gRPC endpoint of the control plane, for example `https://opngw.example:7443`.
    #[arg(long, env = "OPNGW_ENDPOINT")]
    endpoint: String,
    /// CA certificate in PEM format used to verify the control plane.
    #[arg(long, env = "OPNGW_CA")]
    ca: PathBuf,
    /// Directory with the node token and signing key from `enroll`.
    #[arg(long, env = "OPNGW_STATE_DIR", default_value = "/var/lib/opngw-agent")]
    state_dir: PathBuf,
    /// Setup key file: enroll first when the state directory has no node token yet
    /// (unattended installations).
    #[arg(long, env = "OPNGW_SETUP_KEY_FILE")]
    setup_key_file: Option<PathBuf>,
    /// The setup key itself (prefer the environment variable), like `--setup-key-file`.
    #[arg(long, env = "OPNGW_SETUP_KEY", hide_env_values = true)]
    setup_key: Option<String>,
    /// Node name to suggest when enrolling.
    #[arg(long, env = "OPNGW_NODE_NAME")]
    name: Option<String>,
    /// Docker Engine API socket.
    #[arg(
        long,
        env = "OPNGW_DOCKER_SOCKET",
        default_value = "/var/run/docker.sock"
    )]
    docker_socket: PathBuf,
    /// The container engine: `docker` (the Docker Engine at `--docker-socket`) or `containerd`
    /// (opngw ADR-0169 addendum). A runner keeps the engine it was enrolled with.
    #[arg(long, env = "OPNGW_ENGINE", default_value = "docker", value_parser = ["docker", "containerd"])]
    engine: String,
    /// Private address that published ports are bound to; the gateway connects there.
    #[arg(long, env = "OPNGW_PUBLISH_ADDRESS", default_value = "127.0.0.1")]
    publish_address: std::net::IpAddr,
    /// Address pool of application networks (a `/24` each); the host firewall isolates it
    /// (ADR-0072, `deploy/host/opngw-firewall.sh`).
    #[arg(
        long,
        env = "OPNGW_TENANT_SUBNETS",
        default_value = "10.234.0.0/16",
        value_parser = docker::SubnetPool::parse
    )]
    tenant_subnets: docker::SubnetPool,
    /// Image repository the runner may pull from, e.g. `ghcr.io/acme` or
    /// `docker.io/library/postgres`. Repeat for more; without one every image is refused.
    #[arg(
        long = "allow-registry",
        env = "OPNGW_ALLOW_REGISTRIES",
        value_delimiter = ','
    )]
    allow_registries: Vec<String>,
    /// JSON file with registry logins: `{ "ghcr.io": { "username": "…", "password": "…" } }`.
    #[arg(long, env = "OPNGW_REGISTRY_AUTH")]
    registry_auth: Option<PathBuf>,
    /// `BuildKit` address for image builds, e.g. `tcp://buildkit:1234`; no builds without it.
    #[arg(long, env = "OPNGW_BUILDKIT_ADDR")]
    buildkit_addr: Option<String>,
    /// Directory with `ca.crt`, `runner.crt` and `runner.key` for `BuildKit`'s mTLS.
    #[arg(
        long,
        env = "OPNGW_BUILDKIT_CERTS",
        default_value = "/etc/opngw/buildkit"
    )]
    buildkit_certs: PathBuf,
    /// `buildctl` binary.
    #[arg(
        long,
        env = "OPNGW_BUILDCTL",
        default_value = "/usr/local/bin/buildctl"
    )]
    buildctl: PathBuf,
    /// Directory on tmpfs for the registry login of each single build (opngw ADR-0167); emptied
    /// at start.
    #[arg(
        long,
        env = "OPNGW_BUILD_SECRETS_DIR",
        default_value = "/run/opngw-agent/builds"
    )]
    build_secrets_dir: PathBuf,
    /// Container of the shared bindings proxy on this host (opngw ADR-0083); without it the
    /// runner takes no bindings.
    #[arg(long, env = "OPNGW_BINDINGS_CONTAINER")]
    bindings_container: Option<String>,
    /// Directory shared with the bindings proxy (its configuration).
    #[arg(
        long,
        env = "OPNGW_BINDINGS_DIR",
        default_value = "/var/lib/opngw-bindings"
    )]
    bindings_dir: PathBuf,
    /// Docker volume mounted at `--bindings-dir` (shared with the bindings proxy): isolate hosts
    /// mount its `sockets/<tenant>` directory (opngw ADR-0086).
    #[arg(long, env = "OPNGW_BINDINGS_VOLUME")]
    bindings_volume: Option<String>,
    /// Docker volume for Durable Objects (opngw ADR-0091), mounted at `--objects-dir`: each
    /// environment with Durable Objects keeps them in `<tenant>/<application>/<environment>/`,
    /// which only its object host mounts. Without it such environments fail.
    #[arg(long, env = "OPNGW_OBJECTS_VOLUME")]
    objects_volume: Option<String>,
    /// Docker volume mounted at `--state-dir` (opngw ADR-0086 addendum 2026-12-08): isolate hosts
    /// mount their prepared directory `isolate-specs/<spec>` from it read-only, so a host of the
    /// same spec starts again within seconds instead of copying its archive. Without it the
    /// archive is copied into every new host.
    #[arg(long, env = "OPNGW_STATE_VOLUME")]
    state_volume: Option<String>,
    /// Where the runner mounts `--objects-volume`.
    #[arg(
        long,
        env = "OPNGW_OBJECTS_DIR",
        default_value = "/var/lib/opngw-objects"
    )]
    objects_dir: PathBuf,
    /// The `opngw-workerd` image pinned by digest; without it the runner takes no isolates
    /// (opngw ADR-0086).
    #[arg(long, env = "OPNGW_WORKERD_IMAGE")]
    workerd_image: Option<String>,
    /// How tenants share workerd processes: `tenant` (one process per tenant) or `host` (one
    /// for all, for an installation with one owner).
    #[arg(
        long,
        env = "OPNGW_ISOLATE_SHARING",
        value_enum,
        default_value = "tenant"
    )]
    isolate_sharing: isolates::Sharing,
    /// How long a tenant's isolate host keeps running after all its isolates went to sleep
    /// (scale to zero; they stay loaded meanwhile, so waking takes milliseconds): `30m`, `90s`,
    /// `2h`, or `0` to stop it at once (opngw ADR-0086, warm isolate hosts).
    #[arg(
        long,
        env = "OPNGW_ISOLATE_HOST_IDLE",
        default_value = "30m",
        value_parser = isolates::parse_host_idle
    )]
    isolate_host_idle: std::time::Duration,
    /// How long the class host of a container component (its Durable Object classes) keeps
    /// running while its environment sleeps, after the last event of its objects; it starts again
    /// for the next event and shortly before an alarm (`30m`, `90s`, `2h`; at least 10 s after
    /// it started) (opngw ADR-0121 §2).
    #[arg(
        long,
        env = "OPNGW_CLASS_HOST_IDLE",
        default_value = "30m",
        value_parser = isolates::parse_host_idle
    )]
    class_host_idle: std::time::Duration,
    /// Image of the browser sessions of `browser` bindings: Chromium's headless shell with
    /// `DevTools` on port 9222 (opngw ADR-0130).
    #[arg(long, env = "OPNGW_BROWSER_IMAGE", default_value = browser::DEFAULT_IMAGE)]
    browser_image: String,
    /// Container of this host's internal DNS resolver (`opngw-agent dns`, opngw ADR-0118); the
    /// runner attaches it to the environment networks. Without it there is no internal DNS.
    #[arg(long, env = "OPNGW_DNS_CONTAINER")]
    dns_container: Option<String>,
    /// Directory shared with the resolver, where the runner writes `dns.json`.
    #[arg(long, env = "OPNGW_DNS_DIR", default_value = "/var/lib/opngw-dns")]
    dns_dir: PathBuf,
    /// Where workloads outside environment networks (isolate hosts, container jobs) reach the
    /// resolver's shared listener on port 53, usually the publish address; without it they keep
    /// Docker's resolver (opngw ADR-0118 addendum 2026-12-06).
    #[arg(long, env = "OPNGW_DNS_SHARED_ADDRESS")]
    dns_shared_address: Option<std::net::IpAddr>,
    /// Networks whose containers may ask the shared listener, comma separated.
    #[arg(
        long,
        env = "OPNGW_DNS_SHARED_NETWORKS",
        value_delimiter = ',',
        default_value = "opngw,opngw-isolates,bridge"
    )]
    dns_shared_networks: Vec<String>,
    /// Networks the resolver is attached to at their last host address with the shared view
    /// (the build network), comma separated.
    #[arg(
        long,
        env = "OPNGW_DNS_ATTACH_NETWORKS",
        value_delimiter = ',',
        default_value = "opngw-build"
    )]
    dns_attach_networks: Vec<String>,
    /// `gvisor`: gVisor (`runsc`) is installed in the Docker Engine (`./install.sh --sandbox
    /// gvisor`); the runner probes it and runs sandboxed components under it (opngw ADR-0169).
    #[arg(long, env = "OPNGW_SANDBOX", default_value = "off", value_parser = ["off", "gvisor"])]
    sandbox: String,
    /// The gVisor release install.sh installed, reported to the control plane.
    #[arg(long, env = "OPNGW_SANDBOX_VERSION", default_value = "")]
    sandbox_version: String,
    /// Log in a human-readable format instead of JSON.
    #[arg(long)]
    pretty: bool,
}

/// Options of `opngw-agent media` (opngw ADR-0155).
#[derive(Debug, clap::Args)]
struct MediaArgs {
    #[command(flatten)]
    service: ServiceArgs,
    /// UDP address of the SFU's media socket.
    #[arg(long, env = "OPNGW_MEDIA_UDP", default_value = "0.0.0.0:3480")]
    udp: std::net::SocketAddr,
    /// The address clients reach the media socket at (this host's public address and port).
    #[arg(long, env = "OPNGW_MEDIA_PUBLIC")]
    public_address: std::net::SocketAddr,
}

/// Options of `opngw-agent build` (opngw ADR-0167).
#[derive(Debug, clap::Args)]
struct BuildArgs {
    #[command(flatten)]
    service: ServiceArgs,
    /// `BuildKit` address, e.g. `tcp://buildkit:1234`.
    #[arg(long, env = "OPNGW_BUILDKIT_ADDR")]
    buildkit_addr: String,
    /// Directory with `ca.crt`, `runner.crt` and `runner.key` for `BuildKit`'s mTLS.
    #[arg(
        long,
        env = "OPNGW_BUILDKIT_CERTS",
        default_value = "/etc/opngw/buildkit"
    )]
    buildkit_certs: PathBuf,
    /// `buildctl` binary.
    #[arg(
        long,
        env = "OPNGW_BUILDCTL",
        default_value = "/usr/local/bin/buildctl"
    )]
    buildctl: PathBuf,
    /// JSON file with the node's own registry logins (the installation's registry):
    /// `{ "registry:5000": { "username": "…", "password": "…" } }`.
    #[arg(long, env = "OPNGW_REGISTRY_AUTH")]
    registry_auth: Option<PathBuf>,
    /// Directory on tmpfs for the registry login of each single build; emptied at start.
    #[arg(
        long,
        env = "OPNGW_BUILD_SECRETS_DIR",
        default_value = "/run/opngw-builder"
    )]
    secrets_dir: PathBuf,
}

/// Options of `opngw-agent storage` and `opngw-agent database`.
#[derive(Debug, clap::Args)]
struct ServiceArgs {
    /// TLS gRPC endpoint of the control plane, for example `https://opngw.example:7443`.
    #[arg(long, env = "OPNGW_ENDPOINT")]
    endpoint: String,
    /// CA certificate in PEM format used to verify the control plane.
    #[arg(long, env = "OPNGW_CA")]
    ca: PathBuf,
    /// Directory with the node token from `enroll` (default `/var/lib/opngw-storage` or
    /// `/var/lib/opngw-database`).
    #[arg(long, env = "OPNGW_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Setup key file: enroll first when the state directory has no node token yet.
    #[arg(long, env = "OPNGW_SETUP_KEY_FILE")]
    setup_key_file: Option<PathBuf>,
    /// The setup key itself (prefer the environment variable), like `--setup-key-file`.
    #[arg(long, env = "OPNGW_SETUP_KEY", hide_env_values = true)]
    setup_key: Option<String>,
    /// Node name to suggest when enrolling.
    #[arg(long, env = "OPNGW_NODE_NAME")]
    name: Option<String>,
    /// Directory for the data (default: `data` in the state directory).
    #[arg(long, env = "OPNGW_DATA_DIR")]
    data_dir: Option<PathBuf>,
    /// Address of the API (plain HTTP on a private address; the gateway serves it publicly);
    /// default `127.0.0.1:9000` (storage) or `127.0.0.1:9100` (database).
    #[arg(long, env = "OPNGW_LISTEN")]
    listen: Option<std::net::SocketAddr>,
    /// Database nodes: where the other database nodes reach this node's API to pull read
    /// replicas (`http(s)://host:port`, opngw ADR-0125); without it the node's databases have
    /// no replicas.
    #[arg(long, env = "OPNGW_ADVERTISE_URL")]
    advertise_url: Option<String>,
    /// Storage nodes: address of the replication API between storage nodes (plain HTTP on a
    /// private address, signed calls; opngw ADR-0139); default: the listen address with port
    /// 9001. Replication needs `--advertise-url` (the S3 URL other storage nodes forward to).
    #[arg(long, env = "OPNGW_REPLICATION_LISTEN")]
    replication_listen: Option<std::net::SocketAddr>,
    /// Storage nodes: the URL other storage nodes reach the replication API at; default: the
    /// host of `--advertise-url` with the replication port.
    #[arg(long, env = "OPNGW_REPLICATION_ADVERTISE_URL")]
    replication_advertise_url: Option<String>,
    /// Storage nodes: days the scrub takes for one pass over every chunk, checking each one and
    /// fetching damaged or missing ones again from a replica (opngw ADR-0161).
    #[arg(long, env = "OPNGW_SCRUB_DAYS", default_value_t = 30, value_parser = clap::value_parser!(u16).range(1..=365))]
    scrub_days: u16,
    /// Log in a human-readable format instead of JSON.
    #[arg(long)]
    pretty: bool,
}

impl ServiceArgs {
    /// State directory, data directory and listen address, with the defaults of a role.
    fn resolved(&self, role: &str, port: u16) -> (PathBuf, PathBuf, std::net::SocketAddr) {
        let state = self
            .state_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(format!("/var/lib/opngw-{role}")));
        let data = self.data_dir.clone().unwrap_or_else(|| state.join("data"));
        let listen = self
            .listen
            .unwrap_or_else(|| std::net::SocketAddr::from(([127, 0, 0, 1], port)));
        (state, data, listen)
    }
}

#[derive(Debug, Subcommand)]
enum WorkloadAction {
    Start,
    Stop,
    Delete,
}

#[derive(Debug, Default, Clone, Copy, ValueEnum)]
enum Workload {
    /// Standard Linux OCI images through runc.
    #[default]
    Linux,
    /// Wasm/WASI workloads through the runwasi Wasmtime shim.
    Wasm,
}

impl Workload {
    fn runtime(self) -> &'static str {
        match self {
            Self::Linux => "io.containerd.runc.v2",
            Self::Wasm => "io.containerd.wasmtime.v1",
        }
    }

    fn shim(self) -> &'static str {
        match self {
            Self::Linux => "containerd-shim-runc-v2",
            Self::Wasm => "containerd-shim-wasmtime-v1",
        }
    }
}

// The Version service accepts google.protobuf.Empty and returns version (field 1)
// and revision (field 2). Only the version is needed for the diagnostic.
#[derive(Clone, prost::Message)]
struct VersionRequest {}

#[derive(Clone, prost::Message)]
struct VersionResponse {
    #[prost(string, tag = "1")]
    version: String,
}

async fn containerd_version(socket: &Path) -> Result<String, String> {
    use std::time::Duration;

    if !socket.is_absolute() {
        return Err("containerd socket path must be absolute".into());
    }
    let socket = socket
        .to_str()
        .ok_or("containerd socket path must be valid UTF-8")?;
    let timeout = Duration::from_secs(3);
    let endpoint = tonic::transport::Endpoint::from_shared(format!("unix:{socket}"))
        .map_err(|error| format!("invalid containerd socket {socket}: {error}"))?;
    let channel = endpoint
        .connect_timeout(timeout)
        .timeout(timeout)
        .connect()
        .await
        .map_err(|error| format!("cannot connect to containerd at {socket}: {error}"))?;
    let mut client = tonic::client::Grpc::new(channel);
    let version = async {
        client
            .ready()
            .await
            .map_err(|error| format!("containerd service unavailable: {error}"))?;
        let path = tonic::codegen::http::uri::PathAndQuery::from_static(
            "/containerd.services.version.v1.Version/Version",
        );
        let response: tonic::Response<VersionResponse> = client
            .unary(
                tonic::Request::new(VersionRequest {}),
                path,
                tonic_prost::ProstCodec::default(),
            )
            .await
            .map_err(|error| format!("containerd Version RPC failed: {error}"))?;
        let version = response.into_inner().version;
        if version.trim().is_empty() {
            Err("containerd returned an empty version".into())
        } else {
            Ok(version)
        }
    };
    tokio::time::timeout(timeout, version)
        .await
        .map_err(|_| "timed out querying containerd version")?
}

/// Where the setup key comes from.
enum SetupKey<'a> {
    File(&'a Path),
    Value(String),
}

async fn enroll(
    endpoint: &str,
    ca_path: &Path,
    key: SetupKey<'_>,
    name: Option<String>,
    state_dir: &Path,
) -> Result<(), String> {
    use opngw_proto::sync::{CertifyRequest, JoinRequest, sync_client::SyncClient};
    use std::time::Duration;
    use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

    let ca = std::fs::read(ca_path).map_err(|error| format!("{}: {error}", ca_path.display()))?;
    let setup_key = match key {
        SetupKey::File(path) => {
            std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?
        }
        SetupKey::Value(value) => value,
    };
    let setup_key = setup_key.trim();
    if setup_key.is_empty() || setup_key.chars().any(char::is_whitespace) {
        return Err("the setup key must be one non-empty key".into());
    }
    let host_name = name
        .or_else(|| std::env::var("HOSTNAME").ok())
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "opngw-agent".into());
    let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca));
    let channel: Channel = Endpoint::from_shared(endpoint.to_owned())
        .map_err(|error| format!("invalid endpoint: {error}"))?
        .tls_config(tls)
        .map_err(|error| format!("invalid TLS configuration: {error}"))?
        .connect_timeout(Duration::from_secs(10))
        .connect()
        .await
        .map_err(|error| format!("cannot connect to control plane: {error}"))?;
    let mut client = SyncClient::new(channel);
    let mut request = tonic::Request::new(JoinRequest {
        name: host_name,
        software_version: VERSION.to_owned(),
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {setup_key}")
            .parse()
            .map_err(|_| "setup key contains invalid metadata characters")?,
    );
    let response = client
        .join(request)
        .await
        .map_err(|status| {
            format!(
                "enrollment rejected: {} ({})",
                status.message(),
                status.code()
            )
        })?
        .into_inner();
    std::fs::create_dir_all(state_dir).map_err(|error| error.to_string())?;
    // Builder nodes hold no node certificate: their only channel is the build stream (opngw
    // ADR-0167).
    if response.role != "builder" {
        let node_key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)
            .map_err(|error| format!("cannot generate node identity key: {error}"))?;
        let csr = rcgen::CertificateParams::new(Vec::<String>::new())
            .and_then(|params| params.serialize_request(&node_key))
            .and_then(|request| request.pem())
            .map_err(|error| format!("cannot create node identity CSR: {error}"))?;
        let mut certify = tonic::Request::new(CertifyRequest {
            csr_pem: csr,
            purpose: "node".into(),
        });
        certify.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", response.token)
                .parse()
                .map_err(|_| "node token contains invalid metadata characters")?,
        );
        let identity_chain = client
            .certify(certify)
            .await
            .map_err(|status| format!("node certificate issuance failed: {}", status.message()))?
            .into_inner()
            .chain_pem;
        write_secret(
            &state_dir.join("node.key"),
            node_key.serialize_pem().as_bytes(),
        )?;
        write_secret(&state_dir.join("node.crt"), identity_chain.as_bytes())?;
    }
    write_secret(&state_dir.join("node.token"), response.token.as_bytes())?;
    write_secret(
        &state_dir.join("signing.key"),
        response.signing_key.as_bytes(),
    )?;
    if response.approved {
        println!(
            "enrolled node {} ({}, role {})",
            response.name, response.node_id, response.role
        );
    } else {
        println!(
            "node {} ({}) enrolled and is awaiting approval",
            response.name, response.node_id
        );
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn manage_workload(
    action: WorkloadAction,
    namespace: &str,
    id: &str,
    image_allowlist: &Path,
    socket: &Path,
) -> Result<(), String> {
    use containerd_client::{
        Client,
        services::v1::{
            DeleteContainerRequest, DeleteTaskRequest, GetContainerRequest, KillRequest,
            StartRequest, WaitRequest, snapshots::RemoveSnapshotRequest,
        },
    };
    use tonic::Request;

    if !namespace.starts_with("opngw-") || !id.starts_with("opngw-") {
        return Err("namespace and container ID must start with opngw-".into());
    }
    if !socket.is_absolute() {
        return Err("containerd socket path must be absolute".into());
    }
    let client = Client::from_path(socket)
        .await
        .map_err(|error| format!("cannot connect to containerd: {error}"))?;
    let request =
        containerd_client::with_namespace!(GetContainerRequest { id: id.to_owned() }, namespace);
    let container = client
        .containers()
        .get(request)
        .await
        .map_err(|status| format!("cannot find workload: {}", status.message()))?
        .into_inner()
        .container
        .ok_or("containerd returned an empty container record")?;
    if !docker::is_managed(&container.labels) {
        return Err("container is not marked as managed by opngw".into());
    }
    let allowlist = std::fs::read_to_string(image_allowlist)
        .map_err(|error| format!("{}: {error}", image_allowlist.display()))?;
    if !policy::image_allowed(&container.image, &allowlist) {
        return Err("container image is not in the exact image allowlist".into());
    }
    match action {
        WorkloadAction::Start => {
            let request = containerd_client::with_namespace!(
                StartRequest {
                    container_id: id.to_owned(),
                    exec_id: String::new(),
                },
                namespace
            );
            client
                .tasks()
                .start(request)
                .await
                .map_err(|status| format!("cannot start workload: {}", status.message()))?;
            println!("started {id}");
        }
        WorkloadAction::Stop => {
            let request = containerd_client::with_namespace!(
                KillRequest {
                    container_id: id.to_owned(),
                    exec_id: String::new(),
                    signal: 15,
                    all: true,
                },
                namespace
            );
            client
                .tasks()
                .kill(request)
                .await
                .map_err(|status| format!("cannot signal workload: {}", status.message()))?;
            let request = containerd_client::with_namespace!(
                WaitRequest {
                    container_id: id.to_owned(),
                    exec_id: String::new(),
                },
                namespace
            );
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                client.tasks().wait(request),
            )
            .await
            .map_err(|_| "timed out waiting for workload to stop".to_owned())?
            .map_err(|status| format!("workload did not stop cleanly: {}", status.message()))?;
            println!("stopped {id}");
        }
        WorkloadAction::Delete => {
            let request = containerd_client::with_namespace!(
                DeleteTaskRequest {
                    container_id: id.to_owned(),
                },
                namespace
            );
            client
                .tasks()
                .delete(request)
                .await
                .map_err(|status| format!("cannot delete workload task: {}", status.message()))?;
            let request = containerd_client::with_namespace!(
                DeleteContainerRequest { id: id.to_owned() },
                namespace
            );
            client
                .containers()
                .delete(request)
                .await
                .map_err(|status| {
                    format!("cannot delete workload metadata: {}", status.message())
                })?;
            if !container.snapshot_key.is_empty() {
                let request = containerd_client::with_namespace!(
                    RemoveSnapshotRequest {
                        snapshotter: container.snapshotter,
                        key: container.snapshot_key,
                    },
                    namespace
                );
                client.snapshots().remove(request).await.map_err(|status| {
                    format!("cannot remove workload snapshot: {}", status.message())
                })?;
            }
            println!("deleted {id}");
        }
    }
    Ok(())
}

pub(crate) fn write_secret(path: &Path, contents: &[u8]) -> Result<(), String> {
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;

    let temporary = path.with_extension("tmp");
    // Left over from an interrupted write; created anew below (never followed as a link).
    let _ = std::fs::remove_file(&temporary);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(&temporary)
        .map_err(|error| format!("{}: {error}", temporary.display()))?;
    if let Err(error) = file.write_all(contents).and_then(|()| file.sync_all()) {
        let _ = std::fs::remove_file(&temporary);
        return Err(format!("{}: {error}", temporary.display()));
    }
    std::fs::rename(&temporary, path).map_err(|error| format!("{}: {error}", path.display()))
}

fn find_shim(workload: Workload, directories: &[PathBuf]) -> Result<PathBuf, String> {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    directories
        .iter()
        .map(|directory| directory.join(workload.shim()))
        .find(|path| {
            #[cfg(unix)]
            return path.metadata().is_ok_and(|metadata| {
                metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
            });

            #[cfg(not(unix))]
            return path.is_file();
        })
        .ok_or_else(|| {
            format!(
                "cannot find an executable {} in the selected shim directories",
                workload.shim()
            )
        })
}

async fn run_command(options: RunArgs) -> Result<(), String> {
    let RunArgs {
        endpoint,
        ca,
        state_dir,
        setup_key_file,
        setup_key,
        name,
        docker_socket,
        engine,
        publish_address,
        tenant_subnets,
        allow_registries,
        registry_auth,
        buildkit_addr,
        buildkit_certs,
        buildctl,
        build_secrets_dir,
        bindings_container,
        bindings_dir,
        bindings_volume,
        objects_volume,
        state_volume,
        objects_dir,
        workerd_image,
        isolate_sharing,
        isolate_host_idle,
        class_host_idle,
        browser_image,
        dns_container,
        dns_dir,
        dns_shared_address,
        dns_shared_networks,
        dns_attach_networks,
        sandbox,
        sandbox_version,
        pretty,
    } = options;
    init_logging(pretty);
    let key = setup_key_file
        .as_deref()
        .map(SetupKey::File)
        .or(setup_key.map(SetupKey::Value))
        .filter(|_| !state_dir.join("node.token").exists());
    if let Some(key) = key {
        enroll(&endpoint, &ca, key, name, &state_dir).await?;
    }
    let builder = buildkit_addr.map(|address| build::Builder {
        buildctl,
        address,
        certs: buildkit_certs,
        docker_config: state_dir.join("docker"),
        secrets_dir: build_secrets_dir,
    });
    run::run(run::Options {
        endpoint,
        ca,
        state_dir,
        docker_socket,
        engine: crate::engine::Kind::parse(&engine)?,
        publish_address,
        tenant_subnets,
        allow_registries,
        registry_auth,
        builder,
        isolates: isolates::Settings {
            image: given(workerd_image),
            sharing: isolate_sharing,
            host_idle: isolate_host_idle,
            objects: given(objects_volume).map(|volume| isolates::Objects {
                volume,
                local: objects_dir,
            }),
            specs: given(state_volume).map(|volume| isolates::Specs {
                volume,
                subpath: "isolate-specs".into(),
            }),
            sockets: given(bindings_volume).map(|volume| isolates::Sockets {
                volume,
                subdir: "sockets".into(),
                local: bindings_dir.join("sockets"),
            }),
        },
        bindings: bindings_container.map(|container| bindsync::Proxy {
            container,
            dir: bindings_dir,
        }),
        class_host_idle,
        browser_image,
        dns: given(dns_container).map(|container| internal_dns::Settings {
            container,
            dir: dns_dir,
            shared_address: dns_shared_address,
            shared_networks: names(dns_shared_networks),
            attach_networks: names(dns_attach_networks),
        }),
        sandbox: sandbox::Sandbox::new(sandbox == "gvisor", sandbox_version),
    })
    .await
}

/// Enrolls with the setup key when the state directory has no node token yet.
async fn enroll_if_needed(options: &ServiceArgs, state_dir: &Path) -> Result<(), String> {
    let key = options
        .setup_key_file
        .as_deref()
        .map(SetupKey::File)
        .or(options.setup_key.clone().map(SetupKey::Value))
        .filter(|_| !state_dir.join("node.token").exists());
    if let Some(key) = key {
        enroll(
            &options.endpoint,
            &options.ca,
            key,
            options.name.clone(),
            state_dir,
        )
        .await?;
    }
    Ok(())
}

async fn database_command(options: ServiceArgs) -> Result<(), String> {
    init_logging(options.pretty);
    let (state_dir, data_dir, listen) = options.resolved("database", 9100);
    enroll_if_needed(&options, &state_dir).await?;
    database::run(database::Options {
        endpoint: options.endpoint,
        ca: options.ca,
        state_dir,
        data_dir,
        listen,
        advertise_url: options.advertise_url,
    })
    .await
}

async fn storage_command(options: ServiceArgs) -> Result<(), String> {
    init_logging(options.pretty);
    let (state_dir, data_dir, listen) = options.resolved("storage", 9000);
    enroll_if_needed(&options, &state_dir).await?;
    let replication_listen = options
        .replication_listen
        .unwrap_or_else(|| std::net::SocketAddr::new(listen.ip(), 9001));
    storage::run(storage::Options {
        endpoint: options.endpoint,
        ca: options.ca,
        state_dir,
        data_dir,
        listen,
        advertise: given(options.advertise_url),
        replication_listen,
        replication_advertise: given(options.replication_advertise_url),
        scrub_pass: std::time::Duration::from_hours(24 * u64::from(options.scrub_days)),
    })
    .await
}

async fn build_command(options: BuildArgs) -> Result<(), String> {
    init_logging(options.service.pretty);
    let (state_dir, _, _) = options.service.resolved("builder", 0);
    enroll_if_needed(&options.service, &state_dir).await?;
    run::build(run::BuildOptions {
        endpoint: options.service.endpoint,
        ca: options.service.ca,
        state_dir: state_dir.clone(),
        registry_auth: options.registry_auth,
        builder: build::Builder {
            buildctl: options.buildctl,
            address: options.buildkit_addr,
            certs: options.buildkit_certs,
            docker_config: state_dir.join("docker"),
            secrets_dir: options.secrets_dir,
        },
    })
    .await
}

async fn media_command(options: MediaArgs) -> Result<(), String> {
    init_logging(options.service.pretty);
    let (state_dir, _, _) = options.service.resolved("media", 0);
    enroll_if_needed(&options.service, &state_dir).await?;
    media::run(media::Options {
        endpoint: options.service.endpoint,
        ca: options.service.ca,
        state_dir,
        udp: options.udp,
        public: options.public_address,
    })
    .await
}

/// An optional setting: Compose passes a variable it has no value for as an empty one
/// (`OPNGW_WORKERD_IMAGE: ${OPNGW_WORKERD_IMAGE:-}`), which means "not set", not "".
fn given(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.trim().is_empty())
}

/// Non-empty, trimmed names of a comma-separated list.
fn names(list: Vec<String>) -> Vec<String> {
    list.into_iter()
        .map(|n| n.trim().to_owned())
        .filter(|n| !n.is_empty())
        .collect()
}

fn init_logging(pretty: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if pretty {
        builder.init();
    } else {
        builder
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .init();
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let command = Args::parse().command;
    let result = match command {
        Command::Run(options) => run_command(*options).await,
        Command::SandboxProbe => sandbox::probe_command(),
        Command::Storage(options) => storage_command(*options).await,
        Command::Database(options) => database_command(*options).await,
        Command::Media(options) => media_command(*options).await,
        Command::Build(options) => build_command(*options).await,
        Command::Dns {
            file,
            platform_listen,
            shared_listen,
            pretty,
        } => {
            init_logging(pretty);
            dns_server::run(dns_server::Options {
                file,
                platform_listen,
                shared_listen,
            })
            .await
        }
        Command::Bindings {
            config,
            http,
            postgres,
            pretty,
        } => {
            init_logging(pretty);
            bindings::run(bindings::Options {
                config,
                http,
                postgres,
            })
            .await
        }
        Command::ValidateWorkload {
            spec,
            image_allowlist,
        } => policy::validate_files(&spec, &image_allowlist).map(|image| {
            println!("workload accepted: {image}");
        }),
        Command::Workload {
            action,
            namespace,
            id,
            image_allowlist,
            containerd_socket,
        } => {
            manage_workload(
                action,
                &namespace,
                &id,
                &image_allowlist,
                &containerd_socket,
            )
            .await
        }
        Command::Enroll {
            endpoint,
            ca,
            setup_key_file,
            name,
            state_dir,
        } => {
            enroll(
                &endpoint,
                &ca,
                SetupKey::File(&setup_key_file),
                name,
                &state_dir,
            )
            .await
        }
        Command::LogDriver { dir } => log_driver::run(&dir),
        Command::CheckRuntime {
            containerd_socket,
            shim_dir,
            workload,
        } => {
            let version = containerd_version(&containerd_socket).await;
            version.and_then(|version| {
                let shim = find_shim(workload, &shim_dir)?;
                println!("containerd {version}");
                println!("runtime {}", workload.runtime());
                println!("shim {}", shim.display());
                Ok(())
            })
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_optional_settings_are_not_set() {
        assert_eq!(given(None), None);
        assert_eq!(given(Some(String::new())), None);
        assert_eq!(given(Some("  ".into())), None);
        assert_eq!(
            given(Some("opngw/workerd:local".into())).as_deref(),
            Some("opngw/workerd:local")
        );
    }
}
