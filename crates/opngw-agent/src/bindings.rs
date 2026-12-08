//! `opngw-agent bindings`: the shared bindings proxy of a runner host (opngw ADR-0083).
//!
//! One process serves every application environment of the host, like workerd's binding layer.
//! The runner connects its container to each environment network that has bindings, with the
//! bindings' names as aliases, and writes the environments with their identities to a file this
//! process reloads. A connection is attributed to an environment by the address it arrives on
//! (the proxy's address in exactly one environment network) and must come from that network's
//! subnet. HTTP connections (S3, the SQLite query API, service bindings) are routed by `Host`,
//! PostgreSQL connections by the database of the startup message; each is then passed on over
//! mutual TLS to the gateways' bindings listener, presenting the environment's identity and naming
//! the binding by SNI.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, RootCertStore, SignatureScheme};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// SNI suffix that names a binding at the gateways.
pub const SNI_SUFFIX: &str = ".binding.opngw";
/// Name of the SDK endpoint in every environment network.
pub const RPC_HOST: &str = "opngw-bindings";
/// Start of an HTTP/2 connection with prior knowledge.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n";
const SSL_REQUEST: u32 = 80_877_103;
const GSSENC_REQUEST: u32 = 80_877_104;
const CANCEL_REQUEST: u32 = 80_877_102;
/// Largest HTTP request head or PostgreSQL startup message read before routing.
const MAX_HEAD: usize = 16 * 1024;
/// Time for a client to send what routes it.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT: Duration = Duration::from_secs(5);
const RELOAD: Duration = Duration::from_secs(2);

/// The file the runner writes and the proxy reads.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    /// The gateways' bindings listener.
    pub gateway: String,
    /// Infrastructure CA (PEM) the gateways' node identities chain to.
    pub ca_pem: String,
    pub environments: Vec<Environment>,
}

/// One environment network the proxy is attached to.
#[allow(clippy::struct_field_names)] // the environment's name is `environment`
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Environment {
    pub application: String,
    pub environment: String,
    /// The proxy's address in the environment's network with its prefix, e.g. `10.234.3.2/24`.
    pub address: String,
    pub cert_pem: String,
    pub key_pem: String,
    pub bindings: Vec<Binding>,
    /// Unix socket of the environment's isolates (opngw ADR-0086), relative to the configuration
    /// file's directory; the caller is known by the socket. Empty: none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub socket: String,
    /// The class hosts of the environment's container components (opngw ADR-0121): where the
    /// proxy delivers the events of their objects.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub object_hosts: Vec<ObjectHost>,
    /// The environment's own PostgreSQL instances (opngw ADR-0121 §11).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub postgres_instances: Vec<PostgresInstance>,
}

/// An own PostgreSQL instance of the environment (opngw ADR-0068): its database and its address
/// in the environment's network, for isolates' connections (opngw ADR-0121 §11).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostgresInstance {
    pub database: String,
    pub address: String,
    /// The resource it runs (a vector index names its store by it, opngw ADR-0126).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resource: String,
}

/// A class host in the environment's network (opngw ADR-0121 §2).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectHost {
    /// The component whose classes it hosts.
    pub component: String,
    /// `ip:port` in the environment's network; empty while it starts or sleeps (the proxy waits
    /// for it).
    pub address: String,
    /// Its environment sleeps (opngw ADR-0121 §2): the runner stops it when idle, and the proxy
    /// asks for it ([`crate::bindings_rpc::objects`]'s wake requests) when an event comes.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub asleep: bool,
}

/// One binding of an environment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    pub name: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub database: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub user: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub password: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner_user: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner_password: String,
    /// Bucket: its name and the environment's access key (the SDK endpoint signs with it).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bucket: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub access_key_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub secret_access_key: String,
    /// SQLite: the database id and the environment's token.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub database_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
    /// Service (opngw ADR-0087): the target component (sent as `host`) and the caller,
    /// `<application id>/<environment>` (sent as `x-opngw-caller`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub component: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caller: String,
    /// Durable Object namespace (opngw ADR-0121): its class, where its objects live
    /// (`isolate` or `container`) and its unique key; `component` defines the class and `token`
    /// is the environment's invocation token.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub class_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub runtime: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub unique_key: String,
    /// Service (opngw ADR-0122): the target's named entrypoint, sent as `x-opngw-entrypoint`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub entrypoint: String,
    /// Kind-specific settings as JSON; a vector index's dimensions, metric and metadata indexes
    /// (opngw ADR-0126).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub settings: String,
}

/// An environment ready to serve.
#[derive(Debug)]
pub(crate) struct Served {
    pub(crate) id: String,
    address: IpAddr,
    prefix: u8,
    pub(crate) tls: Arc<rustls::ClientConfig>,
    pub(crate) bindings: Vec<Binding>,
    pub(crate) object_hosts: Vec<ObjectHost>,
    pub(crate) postgres_instances: Vec<PostgresInstance>,
    /// Reused HTTP/2 connections of its service bindings (opngw ADR-0162 §4).
    pub(crate) h2: crate::bindings_rpc::h2pool::Pool,
}

#[derive(Debug, Default)]
pub(crate) struct State {
    pub(crate) gateway: String,
    pub(crate) by_address: HashMap<IpAddr, Arc<Served>>,
    /// Environments by their isolates' socket (relative path).
    pub(crate) by_socket: HashMap<String, Arc<Served>>,
}

/// Settings of `opngw-agent bindings`.
#[derive(Debug)]
pub struct Options {
    pub config: PathBuf,
    pub http: String,
    pub postgres: String,
}

/// Serves until the process ends.
///
/// # Errors
///
/// A listener cannot be bound.
pub async fn run(options: Options) -> Result<(), String> {
    let state = Arc::new(RwLock::new(Arc::new(State::default())));
    let http = TcpListener::bind(&options.http)
        .await
        .map_err(|e| format!("{}: {e}", options.http))?;
    let postgres = TcpListener::bind(&options.postgres)
        .await
        .map_err(|e| format!("{}: {e}", options.postgres))?;
    tracing::info!(
        http = options.http,
        postgres = options.postgres,
        "bindings proxy"
    );
    tokio::spawn(reload(options.config.clone(), Arc::clone(&state)));
    let base = options
        .config
        .parent()
        .map_or_else(|| PathBuf::from("."), std::path::Path::to_path_buf);
    crate::queue_signal::set_dir(&base);
    crate::classhosts::set_dir(&base);
    crate::bindings_rpc::browser::set_dir(&base);
    crate::bindings_rpc::containers::set_dir(&base);
    tokio::spawn(sockets(base, Arc::clone(&state)));
    tokio::spawn(accept(http, Arc::clone(&state), Kind::Http));
    accept(postgres, state, Kind::Postgres).await;
    Ok(())
}

/// Reads the configuration whenever the file changes.
async fn reload(path: PathBuf, state: Arc<RwLock<Arc<State>>>) {
    let mut last: Option<Vec<u8>> = None;
    loop {
        if let Ok(bytes) = tokio::fs::read(&path).await
            && last.as_ref() != Some(&bytes)
        {
            match serde_json::from_slice::<Config>(&bytes)
                .map_err(|e| e.to_string())
                .and_then(|c| build(&c))
            {
                Ok(next) => {
                    tracing::info!(environments = next.by_address.len(), "bindings loaded");
                    let mut served: Vec<Arc<Served>> = next
                        .by_address
                        .values()
                        .chain(next.by_socket.values())
                        .cloned()
                        .collect();
                    served.sort_by(|a, b| a.id.cmp(&b.id));
                    served.dedup_by(|a, b| Arc::ptr_eq(a, b));
                    crate::bindings_rpc::objects::hosts_changed(&served);
                    *state
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(next);
                }
                Err(error) => tracing::warn!(error, "cannot load the bindings"),
            }
            last = Some(bytes);
        }
        tokio::time::sleep(RELOAD).await;
    }
}

pub(crate) fn build(config: &Config) -> Result<State, String> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(config.ca_pem.as_bytes()) {
        roots
            .add(cert.map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    }
    let roots = Arc::new(roots);
    let mut by_address = HashMap::new();
    let mut by_socket = HashMap::new();
    for env in &config.environments {
        // An environment with isolates only has no network on this host, only its socket.
        let (address, prefix) = if env.address.is_empty() {
            (IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 32)
        } else {
            parse_address(&env.address)
                .ok_or_else(|| format!("invalid address {:?}", env.address))?
        };
        if !env.socket.is_empty() && !socket_path(&env.socket) {
            return Err(format!("invalid socket {:?}", env.socket));
        }
        let chain: Vec<CertificateDer<'static>> =
            CertificateDer::pem_slice_iter(env.cert_pem.as_bytes())
                .collect::<Result<_, _>>()
                .map_err(|e| e.to_string())?;
        let key =
            PrivateKeyDer::from_pem_slice(env.key_pem.as_bytes()).map_err(|e| e.to_string())?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| e.to_string())?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Gateways::new(Arc::clone(&roots))))
            .with_client_auth_cert(chain, key)
            .map_err(|e| e.to_string())?;
        let served = Arc::new(Served {
            id: format!("{}/{}", env.application, env.environment),
            address,
            prefix,
            tls: Arc::new(tls),
            bindings: env.bindings.clone(),
            object_hosts: env.object_hosts.clone(),
            postgres_instances: env.postgres_instances.clone(),
            h2: crate::bindings_rpc::h2pool::Pool::default(),
        });
        if !env.socket.is_empty() {
            by_socket.insert(env.socket.clone(), Arc::clone(&served));
        }
        if !env.address.is_empty() {
            by_address.insert(address, served);
        }
    }
    Ok(State {
        gateway: config.gateway.clone(),
        by_address,
        by_socket,
    })
}

/// A relative path of plain segments (`sockets/<tenant>/<network>.sock`).
fn socket_path(path: &str) -> bool {
    path.len() <= 200
        && std::path::Path::new(path)
            .extension()
            .is_some_and(|e| e == "sock")
        && path.split('/').all(|p| {
            !p.is_empty()
                && p != "."
                && p != ".."
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        })
}

/// Keeps one Unix listener per environment socket of the configuration (opngw ADR-0086): binds
/// new ones (readable and writable for the isolate hosts' user), closes and deletes old ones.
pub(crate) async fn sockets(base: PathBuf, state: Arc<RwLock<Arc<State>>>) {
    let mut open: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
    loop {
        let wanted: std::collections::BTreeSet<String> = state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .by_socket
            .keys()
            .cloned()
            .collect();
        open.retain(|path, task| {
            let keep = wanted.contains(path) && !task.is_finished();
            if !keep {
                task.abort();
                let _ = std::fs::remove_file(base.join(path));
            }
            keep
        });
        for path in wanted {
            if open.contains_key(&path) {
                continue;
            }
            match listen(&base.join(&path)) {
                Ok(listener) => {
                    tracing::info!(socket = path, "isolate bindings socket");
                    let task =
                        tokio::spawn(accept_socket(listener, path.clone(), Arc::clone(&state)));
                    open.insert(path, task);
                }
                Err(error) => tracing::warn!(socket = path, error, "cannot open the socket"),
            }
        }
        tokio::time::sleep(RELOAD).await;
    }
}

fn listen(path: &std::path::Path) -> Result<tokio::net::UnixListener, String> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| e.to_string())?;
    }
    let _ = std::fs::remove_file(path);
    let listener = tokio::net::UnixListener::bind(path).map_err(|e| e.to_string())?;
    // The isolate hosts run as another user; the socket's directory is mounted into the
    // tenant's hosts only.
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o666))
        .map_err(|e| e.to_string())?;
    Ok(listener)
}

async fn accept_socket(
    listener: tokio::net::UnixListener,
    path: String,
    state: Arc<RwLock<Arc<State>>>,
) {
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                tracing::warn!(%error, "accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let current = Arc::clone(
            &state
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let path = path.clone();
        tokio::spawn(async move {
            if let Err(error) = serve_socket(stream, &path, &current).await {
                tracing::debug!(socket = path, error, "isolate binding connection closed");
            }
        });
    }
}

/// An isolate's connection: the SDK endpoint, or PostgreSQL through a hyperdrive binding (opngw
/// ADR-0121 §11: a startup message starts with its length, whose first byte is 0, where HTTP
/// starts with a method), for the socket's environment.
async fn serve_socket(
    mut stream: tokio::net::UnixStream,
    path: &str,
    state: &State,
) -> Result<(), String> {
    let env = state
        .by_socket
        .get(path)
        .cloned()
        .ok_or("no environment on this socket")?;
    let mut first = [0u8; 1];
    tokio::time::timeout(HEAD_TIMEOUT, stream.read_exact(&mut first))
        .await
        .map_err(|_| "nothing sent in time")?
        .map_err(|e| e.to_string())?;
    if first[0] == 0 {
        let stream = crate::bindings_rpc::Prefixed::new(first.to_vec(), stream);
        return postgres_socket(stream, state, &env).await;
    }
    let mut stream = crate::bindings_rpc::Prefixed::new(first.to_vec(), stream);
    let head = tokio::time::timeout(HEAD_TIMEOUT, read_head(&mut stream))
        .await
        .map_err(|_| "no request head in time")??;
    if !(head.starts_with(H2_PREFACE) || host(&head).as_deref() == Some(RPC_HOST)) {
        return Err("isolates reach the SDK endpoint only".into());
    }
    let caller = crate::bindings_rpc::Caller {
        gateway: state.gateway.clone(),
        env,
    };
    crate::bindings_rpc::serve(stream, head, Arc::new(caller)).await
}

/// PostgreSQL from an isolate: a standalone database's binding through the pool, as on the
/// `:5432` listener (opngw ADR-0083, ADR-0121 §11).
async fn postgres_socket<S>(mut stream: S, state: &State, env: &Arc<Served>) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let start = tokio::time::timeout(HEAD_TIMEOUT, startup(&mut stream))
        .await
        .map_err(|_| "no startup message in time")??;
    if let Some(key) = start.cancel {
        crate::bindings_pg::cancel(key).await;
        return Ok(());
    }
    let database = start.database.as_deref().or(start.user.as_deref());
    let all: Vec<&Binding> = env
        .bindings
        .iter()
        .filter(|b| b.kind == "postgres")
        .collect();
    // The environment's own instance: straight to it in the environment's network, unpooled
    // like a container's connection; PostgreSQL checks the password.
    if let Some(instance) = env
        .postgres_instances
        .iter()
        .find(|i| database == Some(i.database.as_str()))
    {
        let mut upstream = tokio::time::timeout(CONNECT, TcpStream::connect(&instance.address))
            .await
            .map_err(|_| "the PostgreSQL instance did not answer")?
            .map_err(|e| e.to_string())?;
        upstream
            .write_all(&start.raw)
            .await
            .map_err(|e| e.to_string())?;
        let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
        return Ok(());
    }
    let binding = all
        .iter()
        .find(|b| database == Some(b.database.as_str()))
        .or_else(|| (all.len() == 1).then(|| &all[0]))
        .ok_or_else(|| format!("{} has no PostgreSQL binding for {database:?}", env.id))?;
    if !binding.password.is_empty() {
        return crate::bindings_pg::serve(stream, &state.gateway, env, binding, &start).await;
    }
    let mut tls = connect(&state.gateway, env, &binding.name).await?;
    tls.write_all(&start.raw).await.map_err(|e| e.to_string())?;
    let _ = tokio::io::copy_bidirectional(&mut stream, &mut tls).await;
    Ok(())
}

/// `10.234.3.2/24` → (address, prefix).
fn parse_address(text: &str) -> Option<(IpAddr, u8)> {
    let (address, prefix) = text.split_once('/')?;
    let address: IpAddr = address.parse().ok()?;
    let prefix: u8 = prefix.parse().ok()?;
    let max = if address.is_ipv4() { 32 } else { 128 };
    (prefix <= max).then_some((address, prefix))
}

/// Whether `peer` lies in the network of `address`/`prefix`.
fn same_network(address: IpAddr, prefix: u8, peer: IpAddr) -> bool {
    match (address, peer) {
        (IpAddr::V4(a), IpAddr::V4(p)) => {
            let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
            u32::from(a) & mask == u32::from(p) & mask
        }
        (IpAddr::V6(a), IpAddr::V6(p)) => {
            let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
            u128::from(a) & mask == u128::from(p) & mask
        }
        _ => false,
    }
}

/// Only gateway node identities of the infrastructure CA; the dialed name plays no role.
#[derive(Debug)]
struct Gateways {
    roots: Arc<RootCertStore>,
    algorithms: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl Gateways {
    fn new(roots: Arc<RootCertStore>) -> Self {
        Self {
            roots,
            algorithms: rustls::crypto::ring::default_provider().signature_verification_algorithms,
        }
    }
}

/// Whether a certificate names a gateway node (`spiffe://opngw/gateway/<id>`).
fn is_gateway(cert: &CertificateDer<'_>) -> bool {
    let Ok((_, parsed)) = x509_parser::parse_x509_certificate(cert) else {
        return false;
    };
    parsed
        .subject_alternative_name()
        .ok()
        .flatten()
        .is_some_and(|san| {
            san.value.general_names.iter().any(|name| {
                matches!(name, x509_parser::extensions::GeneralName::URI(uri)
                    if uri.strip_prefix("spiffe://opngw/gateway/").is_some_and(|id| !id.is_empty() && !id.contains('/')))
            })
        })
}

impl ServerCertVerifier for Gateways {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let parsed = rustls::server::ParsedCertificate::try_from(end_entity)?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &parsed,
            &self.roots,
            intermediates,
            now,
            self.algorithms.all,
        )?;
        if is_gateway(end_entity) {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Http,
    Postgres,
}

async fn accept(listener: TcpListener, state: Arc<RwLock<Arc<State>>>, kind: Kind) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(%error, "accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let current = Arc::clone(
            &state
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        tokio::spawn(async move {
            if let Err(error) = serve(stream, peer, &current, kind).await {
                tracing::debug!(%peer, error, "binding connection closed");
            }
        });
    }
}

/// The environment a connection belongs to: by the address it arrived on, from that network.
fn environment(state: &State, local: SocketAddr, peer: SocketAddr) -> Option<Arc<Served>> {
    let local = canonical(local.ip());
    let served = state.by_address.get(&local)?;
    same_network(served.address, served.prefix, canonical(peer.ip())).then(|| Arc::clone(served))
}

fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

async fn serve(
    mut stream: TcpStream,
    peer: SocketAddr,
    state: &State,
    kind: Kind,
) -> Result<(), String> {
    let local = stream.local_addr().map_err(|e| e.to_string())?;
    let env = environment(state, local, peer).ok_or("no environment on this address")?;
    let _ = stream.set_nodelay(true);
    let (name, head) = match kind {
        Kind::Http => {
            let head = tokio::time::timeout(HEAD_TIMEOUT, read_head(&mut stream))
                .await
                .map_err(|_| "no request head in time")??;
            // HTTP/2 with prior knowledge is only spoken by the SDK endpoint.
            if head.starts_with(H2_PREFACE) || host(&head).as_deref() == Some(RPC_HOST) {
                let caller = crate::bindings_rpc::Caller {
                    gateway: state.gateway.clone(),
                    env,
                };
                return crate::bindings_rpc::serve(stream, head, Arc::new(caller)).await;
            }
            let host = host(&head).ok_or("no Host")?;
            let binding = env
                .bindings
                .iter()
                .find(|b| {
                    b.name == host && matches!(b.kind.as_str(), "bucket" | "sqlite" | "service")
                })
                .ok_or_else(|| format!("{} has no HTTP binding {host}", env.id))?;
            // A service binding's requests are forwarded one by one (opngw ADR-0087).
            if binding.kind == "service" {
                let name = binding.name.clone();
                let caller = crate::bindings_rpc::Caller {
                    gateway: state.gateway.clone(),
                    env,
                };
                return crate::bindings_rpc::serve_service(stream, head, Arc::new(caller), name)
                    .await;
            }
            (binding.name.clone(), head)
        }
        Kind::Postgres => {
            let start = tokio::time::timeout(HEAD_TIMEOUT, startup(&mut stream))
                .await
                .map_err(|_| "no startup message in time")??;
            if let Some(key) = start.cancel {
                crate::bindings_pg::cancel(key).await;
                return Ok(());
            }
            let database = start.database.as_deref().or(start.user.as_deref());
            let all: Vec<&Binding> = env
                .bindings
                .iter()
                .filter(|b| b.kind == "postgres")
                .collect();
            let binding = all
                .iter()
                .find(|b| database == Some(b.database.as_str()))
                .or_else(|| (all.len() == 1).then(|| &all[0]))
                .ok_or_else(|| format!("{} has no PostgreSQL binding for {database:?}", env.id))?;
            // Pooled when the proxy knows the roles (ADR-0083); spliced otherwise.
            if !binding.password.is_empty() {
                return crate::bindings_pg::serve(stream, &state.gateway, &env, binding, &start)
                    .await;
            }
            (binding.name.clone(), start.raw)
        }
    };
    let mut tls = connect(&state.gateway, &env, &name).await?;
    tls.write_all(&head).await.map_err(|e| e.to_string())?;
    let _ = tokio::io::copy_bidirectional(&mut stream, &mut tls).await;
    Ok(())
}

/// Opens the mutual-TLS connection to the gateways' bindings listener for one binding.
pub(crate) async fn connect(
    gateway: &str,
    env: &Served,
    name: &str,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    connect_with(gateway, env, name, None).await
}

/// [`connect`] offering the application protocol `alpn`: `h2` tells the gateways that HTTP/2
/// follows, so they ask a target with TLS for it as well (opngw ADR-0162 §4).
pub(crate) async fn connect_with(
    gateway: &str,
    env: &Served,
    name: &str,
    alpn: Option<&[u8]>,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    let config = match alpn {
        Some(protocol) => {
            let mut config = (*env.tls).clone();
            config.alpn_protocols = vec![protocol.to_vec()];
            Arc::new(config)
        }
        None => Arc::clone(&env.tls),
    };
    let upstream = tokio::time::timeout(CONNECT, TcpStream::connect(gateway))
        .await
        .map_err(|_| "gateway not reached in time")?
        .map_err(|e| format!("{gateway}: {e}"))?;
    let _ = upstream.set_nodelay(true);
    let server = ServerName::try_from(format!("{name}{SNI_SUFFIX}")).map_err(|e| e.to_string())?;
    tokio::time::timeout(
        CONNECT,
        tokio_rustls::TlsConnector::from(config).connect(server, upstream),
    )
    .await
    .map_err(|_| "no TLS handshake with the gateway in time".to_owned())?
    .map_err(|e| format!("mutual TLS with the gateway: {e}"))
}

/// Reads up to the end of the first HTTP request head.
async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>, String> {
    let mut head = Vec::with_capacity(1024);
    let mut buffer = [0u8; 2048];
    loop {
        let n = stream.read(&mut buffer).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("closed".into());
        }
        head.extend_from_slice(&buffer[..n]);
        if head.windows(4).any(|w| w == b"\r\n\r\n") {
            return Ok(head);
        }
        if head.len() > MAX_HEAD {
            return Err("request head too large".into());
        }
    }
}

/// The `Host` of a request head, without port, lowercase.
fn host(head: &[u8]) -> Option<String> {
    let text =
        std::str::from_utf8(&head[..head.windows(4).position(|w| w == b"\r\n\r\n")?]).ok()?;
    text.split("\r\n").skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim().eq_ignore_ascii_case("host").then(|| {
            let value = value.trim();
            let value = value.rsplit_once(':').map_or(value, |(h, port)| {
                if port.bytes().all(|b| b.is_ascii_digit()) {
                    h
                } else {
                    value
                }
            });
            value.to_ascii_lowercase()
        })
    })
}

/// The start of a PostgreSQL client connection.
#[derive(Debug, Default)]
pub(crate) struct Startup {
    pub(crate) database: Option<String>,
    pub(crate) user: Option<String>,
    /// The startup (or cancel) message as received.
    pub(crate) raw: Vec<u8>,
    /// A cancel request: process id and secret key.
    pub(crate) cancel: Option<(u32, u32)>,
}

/// Reads the client's start: declines `SSLRequest` and `GSSENCRequest` (the environment's network
/// is private and plain) and returns the startup or cancel message.
pub(crate) async fn startup(
    stream: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin),
) -> Result<Startup, String> {
    loop {
        let mut length = [0u8; 4];
        stream
            .read_exact(&mut length)
            .await
            .map_err(|e| e.to_string())?;
        let length = u32::from_be_bytes(length) as usize;
        if !(8..=MAX_HEAD).contains(&length) {
            return Err("invalid startup length".into());
        }
        let mut body = vec![0u8; length - 4];
        stream
            .read_exact(&mut body)
            .await
            .map_err(|e| e.to_string())?;
        let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        match code {
            SSL_REQUEST | GSSENC_REQUEST => {
                stream.write_all(b"N").await.map_err(|e| e.to_string())?;
            }
            CANCEL_REQUEST => {
                if body.len() < 12 {
                    return Err("invalid cancel request".into());
                }
                let mut raw = u32::try_from(length).unwrap_or(0).to_be_bytes().to_vec();
                raw.extend_from_slice(&body);
                let word =
                    |i: usize| u32::from_be_bytes([body[i], body[i + 1], body[i + 2], body[i + 3]]);
                return Ok(Startup {
                    cancel: Some((word(4), word(8))),
                    raw,
                    ..Startup::default()
                });
            }
            _ => {
                let mut params = body[4..].split(|b| *b == 0);
                let mut database = None;
                let mut user = None;
                while let (Some(key), Some(value)) = (params.next(), params.next()) {
                    if key.is_empty() {
                        break;
                    }
                    let value = String::from_utf8_lossy(value).into_owned();
                    match key {
                        b"database" => database = Some(value),
                        b"user" => user = Some(value),
                        _ => {}
                    }
                }
                let mut raw = u32::try_from(length).unwrap_or(0).to_be_bytes().to_vec();
                raw.extend_from_slice(&body);
                return Ok(Startup {
                    database,
                    user,
                    raw,
                    cancel: None,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An isolate's socket (opngw ADR-0086): the caller is the socket's environment, and only
    /// the SDK endpoint answers.
    #[tokio::test]
    async fn isolates_reach_their_environment_through_its_socket() {
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::AsyncReadExt;

        let pki = crate::testing::pki();
        let config = Config {
            gateway: "127.0.0.1:9".into(),
            ca_pem: pki.ca_pem.clone(),
            environments: vec![Environment {
                application: "a".into(),
                environment: "production".into(),
                address: String::new(),
                cert_pem: pki.environment.0.clone(),
                key_pem: pki.environment.1.clone(),
                object_hosts: Vec::new(),
                postgres_instances: Vec::new(),
                bindings: vec![Binding {
                    name: "cache".into(),
                    kind: "sqlite".into(),
                    database_id: "d1".into(),
                    token: "t".into(),
                    ..Binding::default()
                }],
                socket: "sockets/t1/net-a.sock".into(),
            }],
        };
        let state = build(&config).unwrap_or_else(|e| crate::testing::fail(e));
        assert!(state.by_address.is_empty());
        let base = std::env::temp_dir().join(format!("opngw-sockets-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let state = Arc::new(RwLock::new(Arc::new(state)));
        let task = tokio::spawn(sockets(base.clone(), state));
        let path = base.join("sockets/t1/net-a.sock");
        for _ in 0..50 {
            if path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let ask = |request: &'static str| {
            let path = path.clone();
            async move {
                let mut stream = tokio::net::UnixStream::connect(&path)
                    .await
                    .unwrap_or_else(|e| crate::testing::fail(e));
                stream
                    .write_all(request.as_bytes())
                    .await
                    .unwrap_or_else(|e| crate::testing::fail(e));
                let mut out = String::new();
                let _ = stream.read_to_string(&mut out).await;
                out
            }
        };
        let listing =
            ask("GET /v1/bindings HTTP/1.1\r\nhost: opngw-bindings\r\nconnection: close\r\n\r\n")
                .await;
        assert!(listing.starts_with("HTTP/1.1 200"), "{listing}");
        assert!(
            listing.contains(r#""cache":{"kind":"sqlite"}"#),
            "{listing}"
        );
        // Native protocols and other hosts are not served on a socket.
        let other = ask("GET / HTTP/1.1\r\nhost: cache\r\nconnection: close\r\n\r\n").await;
        assert_eq!(other, "");
        // PostgreSQL is (opngw ADR-0121 §11): an SSLRequest is declined like on `:5432`, and a
        // startup for a database the environment has no binding of ends the connection.
        let mut pg = tokio::net::UnixStream::connect(&path)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        pg.write_all(&[0, 0, 0, 8, 4, 210, 22, 47])
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let mut answer = [0u8; 1];
        pg.read_exact(&mut answer)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        assert_eq!(&answer, b"N");
        let mut startup = vec![0u8, 3, 0, 0];
        startup.extend_from_slice(b"user\0app\0database\0shop\0\0");
        let mut message = u32::try_from(startup.len() + 4)
            .unwrap_or_default()
            .to_be_bytes()
            .to_vec();
        message.extend_from_slice(&startup);
        pg.write_all(&message)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let mut rest = Vec::new();
        let _ = pg.read_to_end(&mut rest).await;
        assert!(rest.is_empty(), "{rest:?}");
        let mode = std::fs::metadata(&path).map(|m| m.permissions().mode() & 0o777);
        assert_eq!(mode.ok(), Some(0o666));
        task.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    /// opngw ADR-0121 §11: an isolate's PostgreSQL connection for the environment's own instance
    /// goes straight to the instance, startup message first.
    #[tokio::test]
    async fn isolates_reach_their_own_postgresql_instance() {
        use tokio::io::AsyncReadExt;

        let instance = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let address = instance
            .local_addr()
            .unwrap_or_else(|e| crate::testing::fail(e));
        let (seen_tx, seen) = tokio::sync::oneshot::channel::<Vec<u8>>();
        tokio::spawn(async move {
            let Ok((mut stream, _)) = instance.accept().await else {
                return;
            };
            let mut buffer = vec![0u8; 64];
            let n = stream.read(&mut buffer).await.unwrap_or(0);
            buffer.truncate(n);
            let _ = stream.write_all(b"R").await;
            let _ = seen_tx.send(buffer);
        });
        let pki = crate::testing::pki();
        let config = Config {
            gateway: "127.0.0.1:9".into(),
            ca_pem: pki.ca_pem.clone(),
            environments: vec![Environment {
                application: "a".into(),
                environment: "pg".into(),
                address: String::new(),
                cert_pem: pki.environment.0.clone(),
                key_pem: pki.environment.1.clone(),
                object_hosts: Vec::new(),
                postgres_instances: vec![PostgresInstance {
                    database: "app".into(),
                    address: address.to_string(),
                    resource: String::new(),
                }],
                bindings: Vec::new(),
                socket: "sockets/t1/net-pg.sock".into(),
            }],
        };
        let state = build(&config).unwrap_or_else(|e| crate::testing::fail(e));
        let base = std::env::temp_dir().join(format!("opngw-pgsock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let task = tokio::spawn(sockets(
            base.clone(),
            Arc::new(RwLock::new(Arc::new(state))),
        ));
        let path = base.join("sockets/t1/net-pg.sock");
        for _ in 0..50 {
            if path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut pg = tokio::net::UnixStream::connect(&path)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let mut startup = vec![0u8, 3, 0, 0];
        startup.extend_from_slice(b"user\0app_user\0database\0app\0\0");
        let mut message = u32::try_from(startup.len() + 4)
            .unwrap_or_default()
            .to_be_bytes()
            .to_vec();
        message.extend_from_slice(&startup);
        pg.write_all(&message)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let mut answer = [0u8; 1];
        pg.read_exact(&mut answer)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        assert_eq!(&answer, b"R");
        assert_eq!(seen.await.unwrap_or_default(), message);
        task.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    /// `http://payments/…` in the environment's network: the proxy forwards each request to the
    /// binding's component through the gateway, as `host: api` from `app1/production` (opngw
    /// ADR-0087).
    #[tokio::test]
    async fn service_bindings_are_reached_by_their_name() {
        use tokio::io::AsyncReadExt;

        // The target: records the request head, answers with a fixed body.
        let target = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let target_address = target
            .local_addr()
            .unwrap_or_else(|e| crate::testing::fail(e));
        let (seen_tx, seen) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let Ok((mut stream, _)) = target.accept().await else {
                return;
            };
            let head = read_head(&mut stream).await.unwrap_or_default();
            let _ = seen_tx.send(String::from_utf8_lossy(&head).into_owned());
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\npaid")
                .await;
        });
        let pki = crate::testing::pki();
        let gateway =
            crate::testing::gateway(&pki, vec![("payments.binding.opngw", target_address)]).await;
        let config = Config {
            gateway: gateway.to_string(),
            ca_pem: pki.ca_pem.clone(),
            environments: vec![Environment {
                application: "app1".into(),
                environment: "production".into(),
                address: "127.0.0.1/8".into(),
                cert_pem: pki.environment.0.clone(),
                key_pem: pki.environment.1.clone(),
                object_hosts: Vec::new(),
                postgres_instances: Vec::new(),
                bindings: vec![Binding {
                    name: "payments".into(),
                    kind: "service".into(),
                    component: "api".into(),
                    caller: "app1/production".into(),
                    ..Binding::default()
                }],
                socket: String::new(),
            }],
        };
        let state = build(&config).unwrap_or_else(|e| crate::testing::fail(e));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let proxy = listener
            .local_addr()
            .unwrap_or_else(|e| crate::testing::fail(e));
        let task = tokio::spawn(accept(
            listener,
            Arc::new(RwLock::new(Arc::new(state))),
            Kind::Http,
        ));
        let mut stream = TcpStream::connect(proxy)
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        stream
            .write_all(
                b"GET /invoices?open=1 HTTP/1.1\r\nhost: payments\r\nx-opngw-caller: forged\r\nconnection: close\r\n\r\n",
            )
            .await
            .unwrap_or_else(|e| crate::testing::fail(e));
        let mut answer = String::new();
        let _ = stream.read_to_string(&mut answer).await;
        assert!(answer.starts_with("HTTP/1.1 200 OK"), "{answer}");
        assert!(answer.ends_with("paid"), "{answer}");
        let head = seen.await.unwrap_or_default().to_ascii_lowercase();
        assert!(
            head.starts_with("get /invoices?open=1 http/1.1\r\n"),
            "{head}"
        );
        assert!(head.contains("\r\nhost: api\r\n"), "{head}");
        assert!(
            head.contains("\r\nx-opngw-caller: app1/production\r\n"),
            "{head}"
        );
        assert!(
            !head.contains("forged") && !head.contains("connection: close"),
            "{head}"
        );
        task.abort();
    }

    #[test]
    fn hosts_and_networks() {
        assert_eq!(
            host(b"GET /x HTTP/1.1\r\nHOST: Files:80\r\nA: b\r\n\r\n").as_deref(),
            Some("files")
        );
        assert_eq!(
            host(b"GET / HTTP/1.1\r\nhost: cache\r\n\r\n").as_deref(),
            Some("cache")
        );
        assert_eq!(host(b"GET / HTTP/1.1\r\n\r\n"), None);
        let (address, prefix) = parse_address("10.234.3.2/24").unwrap_or_else(|| panic!());
        assert!(same_network(
            address,
            prefix,
            "10.234.3.77".parse().unwrap_or_else(|_| panic!())
        ));
        assert!(!same_network(
            address,
            prefix,
            "10.234.4.77".parse().unwrap_or_else(|_| panic!())
        ));
        assert!(!same_network(
            address,
            prefix,
            "::1".parse().unwrap_or_else(|_| panic!())
        ));
    }
}
