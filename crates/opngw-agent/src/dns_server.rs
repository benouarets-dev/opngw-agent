//! The internal DNS resolver of a runner host (opngw ADR-0118), `opngw-agent dns`: answers
//! `.internal` and `.opngw` from the file the runner writes and forwards every other name.
//!
//! It listens on its address in each environment network separately (UDP and TCP, port 53); the
//! listener picks the tenant view and the peer must be in that network's subnet. An optional
//! platform listener has the platform view (node names). An optional shared listener, and the
//! resolver's address in the shared networks the runner attaches it to, have the shared view
//! (ADR-0118 addendum 2026-12-06) for peers in the file's shared subnets. Nothing else is bound.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};

use hickory_proto::op::{Edns, Message, MessageType, OpCode, ResponseCode};
use hickory_proto::rr::rdata::{A, AAAA, SOA};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use ring::rand::{SecureRandom, SystemRandom};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::internal_dns::{NetworkView, ResolverFile, in_subnet};

/// Port of the shared listener inside the resolver container; compose publishes it on the
/// runner's publish address as port 53.
pub const SHARED_PORT: u16 = 5353;

/// How long one upstream gets, per transport (UDP first, then TCP).
const UPSTREAM_TIMEOUT: Duration = Duration::from_millis(1500);
/// How often the file is checked for changes.
const RELOAD: Duration = Duration::from_secs(1);
/// An idle TCP connection is closed after this.
const TCP_IDLE: Duration = Duration::from_secs(10);
/// Queries in flight at the same time.
const MAX_INFLIGHT: usize = 1024;
/// UDP payload of local answers with EDNS.
const EDNS_PAYLOAD: u16 = 1232;

#[derive(Debug)]
pub struct Options {
    pub file: PathBuf,
    pub platform_listen: Option<SocketAddr>,
    pub shared_listen: Option<SocketAddr>,
}

/// Which names a listener answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum View {
    /// An environment network (Docker's name): its tenant's `.internal` names and the services.
    Network(String),
    /// Node names and the services.
    Platform,
    /// The services only, for workloads outside environment networks (isolate hosts, container
    /// jobs, build steps, the browsers' egress): no `.internal` names, no node names.
    Shared,
}

/// What to do with a query.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Reply(Vec<u8>),
    Forward,
}

/// The current file and the upstreams to use.
#[derive(Debug, Default)]
struct State {
    file: ResolverFile,
    upstreams: Vec<SocketAddr>,
}

type Shared = Arc<RwLock<Arc<State>>>;

/// Runs the resolver until the process ends.
///
/// # Errors
///
/// Returns an error when the platform listener cannot be bound.
pub async fn run(options: Options) -> Result<(), String> {
    // Until the runner's file is there, every name goes to the container's own resolver.
    let state: Shared = Arc::new(RwLock::new(Arc::new(State {
        file: ResolverFile::default(),
        upstreams: system_upstreams(),
    })));
    let limit = Arc::new(Semaphore::new(MAX_INFLIGHT));
    let mut listeners: HashMap<IpAddr, Vec<JoinHandle<()>>> = HashMap::new();
    if let Some(address) = options.platform_listen {
        // Kept for the life of the process.
        let tasks = listen(address, View::Platform, &state, &limit).await?;
        tracing::info!(%address, "platform view listening");
        listeners.insert(IpAddr::from([0, 0, 0, 0]), tasks);
    }
    let mut fixed = Vec::new();
    if let Some(address) = options.shared_listen {
        // Kept for the life of the process.
        fixed = listen(address, View::Shared, &state, &limit).await?;
        tracing::info!(%address, "shared view listening");
    }
    let mut loaded: Option<SystemTime> = None;
    loop {
        let modified = std::fs::metadata(&options.file)
            .and_then(|m| m.modified())
            .ok();
        if modified.is_some() && modified != loaded {
            match std::fs::read(&options.file)
                .map_err(|e| e.to_string())
                .and_then(|b| serde_json::from_slice::<ResolverFile>(&b).map_err(|e| e.to_string()))
            {
                Ok(file) => {
                    loaded = modified;
                    let upstreams = if file.upstreams.is_empty() {
                        system_upstreams()
                    } else {
                        file.upstreams.clone()
                    };
                    if let Ok(mut slot) = state.write() {
                        *slot = Arc::new(State { file, upstreams });
                    }
                }
                Err(error) => tracing::warn!(error, "cannot read the DNS file"),
            }
        }
        // Listeners follow the networks: one per address, closed when the network is gone.
        let current = state
            .read()
            .map_or_else(|_| Arc::default(), |s| Arc::clone(&s));
        let mut wanted: HashMap<IpAddr, View> = current
            .file
            .networks
            .iter()
            .map(|n| (IpAddr::V4(n.address), View::Network(n.network.clone())))
            .collect();
        for shared in &current.file.shared {
            if let Some(address) = shared.address {
                wanted.insert(IpAddr::V4(address), View::Shared);
            }
        }
        listeners.retain(|address, tasks| {
            let keep = wanted.contains_key(address) || address.is_unspecified();
            if !keep {
                tasks.iter().for_each(JoinHandle::abort);
                tracing::info!(%address, "listener closed");
            }
            keep
        });
        for (address, view) in &wanted {
            if listeners.contains_key(address) {
                continue;
            }
            // The address appears once the runner has attached this container to the network.
            let socket = SocketAddr::new(*address, 53);
            if let Ok(tasks) = listen(socket, view.clone(), &state, &limit).await {
                tracing::info!(%socket, ?view, "listening");
                listeners.insert(*address, tasks);
            }
        }
        tokio::time::sleep(RELOAD).await;
        if fixed.iter().any(JoinHandle::is_finished) {
            return Err("the shared listener stopped".into());
        }
    }
}

/// The resolvers of this container's `/etc/resolv.conf` (Docker's, which forwards to the host's).
fn system_upstreams() -> Vec<SocketAddr> {
    std::fs::read_to_string("/etc/resolv.conf")
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.trim().strip_prefix("nameserver"))
        .filter_map(|rest| rest.trim().parse::<IpAddr>().ok())
        .map(|ip| SocketAddr::new(ip, 53))
        .collect()
}

async fn listen(
    address: SocketAddr,
    view: View,
    state: &Shared,
    limit: &Arc<Semaphore>,
) -> Result<Vec<JoinHandle<()>>, String> {
    let udp = Arc::new(
        UdpSocket::bind(address)
            .await
            .map_err(|e| format!("{address}: {e}"))?,
    );
    let tcp = TcpListener::bind(address)
        .await
        .map_err(|e| format!("{address}: {e}"))?;
    let udp_task = {
        let (state, limit, view) = (Arc::clone(state), Arc::clone(limit), view.clone());
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            loop {
                let Ok((len, peer)) = udp.recv_from(&mut buf).await else {
                    continue;
                };
                let Ok(permit) = Arc::clone(&limit).try_acquire_owned() else {
                    continue;
                };
                let query = buf[..len].to_vec();
                let (udp, state, view) = (Arc::clone(&udp), Arc::clone(&state), view.clone());
                tokio::spawn(async move {
                    if let Some(reply) = handle(&state, &view, peer, &query, false).await {
                        let _ = udp.send_to(&reply, peer).await;
                    }
                    drop(permit);
                });
            }
        })
    };
    let tcp_task = {
        let (state, limit) = (Arc::clone(state), Arc::clone(limit));
        tokio::spawn(async move {
            loop {
                let Ok((stream, peer)) = tcp.accept().await else {
                    continue;
                };
                let Ok(permit) = Arc::clone(&limit).try_acquire_owned() else {
                    continue;
                };
                let (state, view) = (Arc::clone(&state), view.clone());
                tokio::spawn(async move {
                    let _ = serve_tcp(stream, &state, &view, peer).await;
                    drop(permit);
                });
            }
        })
    };
    Ok(vec![udp_task, tcp_task])
}

async fn serve_tcp(
    mut stream: TcpStream,
    state: &Shared,
    view: &View,
    peer: SocketAddr,
) -> std::io::Result<()> {
    loop {
        let mut len = [0u8; 2];
        match tokio::time::timeout(TCP_IDLE, stream.read_exact(&mut len)).await {
            Ok(Ok(_)) => {}
            _ => return Ok(()),
        }
        let mut query = vec![0u8; usize::from(u16::from_be_bytes(len))];
        tokio::time::timeout(TCP_IDLE, stream.read_exact(&mut query))
            .await
            .map_err(|_| std::io::ErrorKind::TimedOut)??;
        let Some(reply) = handle(state, view, peer, &query, true).await else {
            return Ok(());
        };
        let Ok(size) = u16::try_from(reply.len()) else {
            return Ok(());
        };
        stream.write_all(&size.to_be_bytes()).await?;
        stream.write_all(&reply).await?;
    }
}

/// Answers one query: locally, by forwarding it, or not at all (a peer outside the network).
async fn handle(
    state: &Shared,
    view: &View,
    peer: SocketAddr,
    query: &[u8],
    tcp: bool,
) -> Option<Vec<u8>> {
    let state = state.read().ok().map(|s| Arc::clone(&s))?;
    if !admitted(&state.file, view, peer.ip()) {
        return None;
    }
    match answer(&state.file, view, query, tcp)? {
        Outcome::Reply(reply) => Some(reply),
        Outcome::Forward => match forward(&state.upstreams, query, tcp).await {
            Some(reply) => Some(reply),
            None => failure(query, ResponseCode::ServFail),
        },
    }
}

/// Whether `peer` may ask a listener with `view`: from inside the environment network, from one
/// of the shared subnets; the platform listener is bound where only the platform reaches it.
#[must_use]
pub fn admitted(file: &ResolverFile, view: &View, peer: IpAddr) -> bool {
    match view {
        View::Network(network) => file
            .networks
            .iter()
            .find(|n| &n.network == network)
            .is_some_and(|n| in_subnet(peer, &n.subnet)),
        View::Shared => file.shared.iter().any(|n| in_subnet(peer, &n.subnet)),
        View::Platform => true,
    }
}

/// A response with just the header and question of `query`.
fn failure(query: &[u8], code: ResponseCode) -> Option<Vec<u8>> {
    let request = Message::from_vec(query).ok()?;
    let mut response = Message::error_msg(request.metadata.id, request.metadata.op_code, code);
    response.metadata.recursion_desired = request.metadata.recursion_desired;
    response.metadata.recursion_available = true;
    response.queries = request.queries;
    response.to_vec().ok()
}

/// Whether a name may be forwarded: not under the private namespaces, not a single label (bare
/// names of the resolver's own networks) and not under a label starting with `opngw` (Docker's
/// `<container>.<network>` names).
fn forwardable(name: &str) -> bool {
    let last = name.rsplit('.').next().unwrap_or_default();
    name.contains('.') && last != "internal" && !last.starts_with("opngw")
}

/// The local answer to `query`, or [`Outcome::Forward`]; `None` for something that is no query.
#[must_use]
#[allow(clippy::too_many_lines)] // one answer, step by step
pub fn answer(file: &ResolverFile, view: &View, query: &[u8], tcp: bool) -> Option<Outcome> {
    let request = Message::from_vec(query).ok()?;
    if request.metadata.message_type != MessageType::Query {
        return None;
    }
    if request.metadata.op_code != OpCode::Query || request.queries.len() != 1 {
        return failure(query, ResponseCode::NotImp).map(Outcome::Reply);
    }
    let question = &request.queries[0];
    let name = question
        .name()
        .to_ascii()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let (apex, ttl, found) = if name == "internal" || name.ends_with(".internal") {
        let network = match view {
            View::Network(network) => file.networks.iter().find(|n| &n.network == network),
            View::Platform | View::Shared => None,
        };
        let rest = name.strip_suffix("internal").unwrap_or_default();
        let found = match network {
            Some(caller) => internal(file, caller, rest.trim_end_matches('.')),
            None if rest.is_empty() => Some(Vec::new()),
            None => None,
        };
        ("internal", file.component_ttl, found)
    } else if name == "opngw" || name.rsplit('.').next() == Some("opngw") {
        ("opngw", file.ttl, platform(file, view, &name))
    } else if forwardable(&name) {
        return Some(Outcome::Forward);
    } else {
        ("", 0, None)
    };
    let mut response = Message::response(request.metadata.id, request.metadata.op_code);
    response.metadata.recursion_desired = request.metadata.recursion_desired;
    response.metadata.recursion_available = true;
    response.metadata.checking_disabled = request.metadata.checking_disabled;
    response.metadata.authoritative = !apex.is_empty();
    response.queries.clone_from(&request.queries);
    if request.edns.is_some() {
        let mut edns = Edns::new();
        edns.set_max_payload(EDNS_PAYLOAD);
        response.edns = Some(edns);
    }
    let owner = question.name().clone();
    let soa = |apex: &str| {
        let zone = Name::from_ascii(format!("{apex}.")).unwrap_or_else(|_| Name::root());
        let minimum = ttl.max(1);
        Record::from_rdata(
            zone,
            minimum,
            RData::SOA(SOA::new(
                Name::from_ascii("ns.opngw.").unwrap_or_else(|_| Name::root()),
                Name::from_ascii("hostmaster.opngw.").unwrap_or_else(|_| Name::root()),
                1,
                3600,
                600,
                86_400,
                minimum,
            )),
        )
    };
    match found {
        None => {
            response.metadata.response_code = ResponseCode::NXDomain;
            if !apex.is_empty() {
                response.authorities.push(soa(apex));
            }
        }
        Some(addresses) => {
            let records: Vec<Record> =
                match question.query_type() {
                    RecordType::A => addresses
                        .iter()
                        .filter_map(|a| match a.to_canonical() {
                            IpAddr::V4(v4) => {
                                Some(Record::from_rdata(owner.clone(), ttl, RData::A(A(v4))))
                            }
                            IpAddr::V6(_) => None,
                        })
                        .collect(),
                    RecordType::AAAA => addresses
                        .iter()
                        .filter_map(|a| match a {
                            IpAddr::V6(v6) if a.to_canonical().is_ipv6() => Some(
                                Record::from_rdata(owner.clone(), ttl, RData::AAAA(AAAA(*v6))),
                            ),
                            _ => None,
                        })
                        .collect(),
                    RecordType::SOA if name == apex => vec![soa(apex)],
                    _ => Vec::new(),
                };
            if records.is_empty() {
                response.authorities.push(soa(apex));
            }
            response.answers = records;
        }
    }
    let mut bytes = response.to_vec().ok()?;
    if !tcp && bytes.len() > usize::from(request.max_payload()) {
        bytes = response.truncate().to_vec().ok()?;
    }
    Some(Outcome::Reply(bytes))
}

/// `.internal` below the apex (`rest` without the trailing `.internal`) for a caller in `caller`:
/// `Some(addresses)` for an existing name (empty: no data), `None` for no such name.
fn internal(file: &ResolverFile, caller: &NetworkView, rest: &str) -> Option<Vec<IpAddr>> {
    let tenant = |n: &&NetworkView| n.tenant == caller.tenant;
    let environment = |application: &str, environment: &str| {
        file.networks
            .iter()
            .filter(tenant)
            .find(|n| n.application == application && n.environment == environment)
    };
    let labels: Vec<&str> = if rest.is_empty() {
        Vec::new()
    } else {
        rest.split('.').collect()
    };
    match labels.as_slice() {
        [] => Some(Vec::new()),
        [application] => file
            .networks
            .iter()
            .filter(tenant)
            .any(|n| n.application == *application)
            .then(Vec::new),
        // A component in the caller's environment, else an environment of the application.
        [first, application] => environment(application, &caller.environment)
            .and_then(|n| n.names.get(*first).cloned())
            .or_else(|| environment(application, first).map(|_| Vec::new())),
        [component, env, application] => {
            environment(application, env).and_then(|n| n.names.get(*component).cloned())
        }
        _ => None,
    }
}

/// `.opngw` names: services for every view, nodes for the platform view.
fn platform(file: &ResolverFile, view: &View, name: &str) -> Option<Vec<IpAddr>> {
    if name == "opngw" || (name == "node.opngw" && *view == View::Platform) {
        return Some(Vec::new());
    }
    let nodes = if *view == View::Platform {
        file.nodes.as_slice()
    } else {
        &[]
    };
    file.services
        .iter()
        .chain(nodes)
        .find(|r| r.name == name)
        .map(|r| r.addresses.clone())
}

/// Forwards `query` byte for byte apart from its id to the first upstream that answers; the
/// answer goes back unchanged apart from the id (DNSSEC passthrough). A UDP query tries every
/// upstream over UDP first and then, when none answered, over TCP; a TCP query only over TCP.
pub async fn forward(upstreams: &[SocketAddr], query: &[u8], tcp: bool) -> Option<Vec<u8>> {
    if query.len() < 12 {
        return None;
    }
    let rounds: &[bool] = if tcp { &[true] } else { &[false, true] };
    for &over_tcp in rounds {
        for upstream in upstreams {
            let mut id = [0u8; 2];
            SystemRandom::new().fill(&mut id).ok()?;
            let mut outgoing = query.to_vec();
            outgoing[..2].copy_from_slice(&id);
            let exchange = async {
                if over_tcp {
                    exchange_tcp(*upstream, &outgoing).await
                } else {
                    exchange_udp(*upstream, &outgoing, id).await
                }
            };
            if let Ok(Ok(mut reply)) = tokio::time::timeout(UPSTREAM_TIMEOUT, exchange).await
                && reply.len() >= 12
                && reply[..2] == id
            {
                reply[..2].copy_from_slice(&query[..2]);
                return Some(reply);
            }
        }
    }
    None
}

async fn exchange_udp(upstream: SocketAddr, query: &[u8], id: [u8; 2]) -> std::io::Result<Vec<u8>> {
    let local: SocketAddr = if upstream.is_ipv4() {
        "0.0.0.0:0".parse().map_err(std::io::Error::other)?
    } else {
        "[::]:0".parse().map_err(std::io::Error::other)?
    };
    let socket = UdpSocket::bind(local).await?;
    socket.connect(upstream).await?;
    socket.send(query).await?;
    let mut buf = vec![0u8; 65_535];
    loop {
        let len = socket.recv(&mut buf).await?;
        if len >= 12 && buf[..2] == id {
            buf.truncate(len);
            return Ok(buf);
        }
    }
}

async fn exchange_tcp(upstream: SocketAddr, query: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect(upstream).await?;
    let size = u16::try_from(query.len()).map_err(std::io::Error::other)?;
    stream.write_all(&size.to_be_bytes()).await?;
    stream.write_all(query).await?;
    let mut len = [0u8; 2];
    stream.read_exact(&mut len).await?;
    let mut reply = vec![0u8; usize::from(u16::from_be_bytes(len))];
    stream.read_exact(&mut reply).await?;
    Ok(reply)
}

#[cfg(test)]
mod tests;
