//! `opngw-agent bindings`: the shared bindings proxy of a runner host (opngw ADR-0083).
//!
//! One process serves every application environment of the host, like workerd's binding layer.
//! The runner connects its container to each environment network that has bindings, with the
//! bindings' names as aliases, and writes the environments with their identities to a file this
//! process reloads. A connection is attributed to an environment by the address it arrives on
//! (the proxy's address in exactly one environment network) and must come from that network's
//! subnet. HTTP connections (S3, the SQLite query API) are routed by `Host`, PostgreSQL connections
//! by the database of the startup message; each is then passed on over mutual TLS to the gateways'
//! bindings listener, presenting the environment's identity and naming the binding by SNI.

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
}

/// An environment ready to serve.
#[derive(Debug)]
pub(crate) struct Served {
    pub(crate) id: String,
    address: IpAddr,
    prefix: u8,
    pub(crate) tls: Arc<rustls::ClientConfig>,
    pub(crate) bindings: Vec<Binding>,
}

#[derive(Debug, Default)]
pub(crate) struct State {
    pub(crate) gateway: String,
    pub(crate) by_address: HashMap<IpAddr, Arc<Served>>,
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
    for env in &config.environments {
        let (address, prefix) = parse_address(&env.address)
            .ok_or_else(|| format!("invalid address {:?}", env.address))?;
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
        by_address.insert(
            address,
            Arc::new(Served {
                id: format!("{}/{}", env.application, env.environment),
                address,
                prefix,
                tls: Arc::new(tls),
                bindings: env.bindings.clone(),
            }),
        );
    }
    Ok(State {
        gateway: config.gateway.clone(),
        by_address,
    })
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
                .find(|b| b.name == host && (b.kind == "bucket" || b.kind == "sqlite"))
                .ok_or_else(|| format!("{} has no HTTP binding {host}", env.id))?;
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
    let upstream = tokio::time::timeout(CONNECT, TcpStream::connect(gateway))
        .await
        .map_err(|_| "gateway not reached in time")?
        .map_err(|e| format!("{gateway}: {e}"))?;
    let _ = upstream.set_nodelay(true);
    let server = ServerName::try_from(format!("{name}{SNI_SUFFIX}")).map_err(|e| e.to_string())?;
    tokio::time::timeout(
        CONNECT,
        tokio_rustls::TlsConnector::from(Arc::clone(&env.tls)).connect(server, upstream),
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
pub(crate) async fn startup(stream: &mut TcpStream) -> Result<Startup, String> {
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
