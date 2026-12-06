//! Egress of the browsers (opngw ADR-0130 addendum E1): their network is internal (no route out),
//! Chromium reaches the internet only through this HTTP proxy on the network's gateway, which
//! resolves every host itself and connects only to public addresses: never to private,
//! loopback, link-local (the cloud metadata service 169.254.169.254), CGNAT, unique-local or
//! reserved ranges, to the runner's own addresses or to the control plane's, unless the
//! session's environment allows the network explicitly (`allow_networks` of the binding).

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Largest request head the proxy reads.
const MAX_HEAD: usize = 64 << 10;
/// Longest a client may take to send its request head, and an upstream to accept.
const TIMEOUT: Duration = Duration::from_secs(30);

/// A network in CIDR notation (`10.0.5.0/24`, `fd00::/8`, a bare address).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cidr {
    address: IpAddr,
    prefix: u8,
}

impl Cidr {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (address, prefix) = match text.trim().split_once('/') {
            Some((a, p)) => (a.parse::<IpAddr>().ok()?, Some(p.parse::<u8>().ok()?)),
            None => (text.trim().parse::<IpAddr>().ok()?, None),
        };
        let max = if address.is_ipv4() { 32 } else { 128 };
        let prefix = prefix.unwrap_or(max);
        (prefix <= max).then_some(Self { address, prefix })
    }

    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        match (self.address, canonical(ip)) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

/// IPv4-mapped IPv6 addresses as IPv4.
fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

fn in_v4(ip: Ipv4Addr, net: [u8; 4], prefix: u32) -> bool {
    let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
    u32::from(ip) & mask == u32::from(Ipv4Addr::from(net)) & mask
}

/// Whether an address is on the public internet: globally routable unicast, outside every
/// special-purpose range (RFC 6890 and its successors).
pub(crate) fn is_public(ip: IpAddr) -> bool {
    match canonical(ip) {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => is_public_v6(v6),
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    const SPECIAL: [([u8; 4], u32); 16] = [
        ([0, 0, 0, 0], 8),       // "this network"
        ([10, 0, 0, 0], 8),      // RFC 1918
        ([100, 64, 0, 0], 10),   // CGNAT (RFC 6598)
        ([127, 0, 0, 0], 8),     // loopback
        ([169, 254, 0, 0], 16),  // link-local, cloud metadata services
        ([172, 16, 0, 0], 12),   // RFC 1918
        ([192, 0, 0, 0], 24),    // IETF protocol assignments
        ([192, 0, 2, 0], 24),    // documentation
        ([192, 31, 196, 0], 24), // AS112
        ([192, 52, 193, 0], 24), // AMT
        ([192, 88, 99, 0], 24),  // 6to4 relay anycast
        ([192, 168, 0, 0], 16),  // RFC 1918
        ([198, 18, 0, 0], 15),   // benchmarking
        ([198, 51, 100, 0], 24), // documentation
        ([203, 0, 113, 0], 24),  // documentation
        ([224, 0, 0, 0], 3),     // multicast, reserved and broadcast (224/4, 240/4)
    ];
    !SPECIAL.iter().any(|(net, prefix)| in_v4(ip, *net, *prefix))
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    let bits = u128::from(ip);
    let in_net = |net: u128, prefix: u32| {
        let mask = u128::MAX.checked_shl(128 - prefix).unwrap_or(0);
        bits & mask == net & mask
    };
    // Only global unicast (2000::/3) is public, minus its special ranges.
    if !in_net(0x2000 << 112, 3) {
        return false;
    }
    // NAT64 (64:ff9b::/96) is outside 2000::/3; 6to4 (2002::/16) embeds an IPv4 address.
    if in_net(0x2002 << 112, 16) {
        let embedded = u32::try_from((bits >> 80) & 0xffff_ffff).unwrap_or(0);
        return is_public_v4(Ipv4Addr::from(embedded));
    }
    ![
        (0x2001_0db8_u128 << 96, 32), // documentation
        (0x2001_u128 << 112, 23),     // IETF protocol assignments (incl. Teredo, ORCHID)
        (0x3fff_u128 << 112, 20),     // documentation (RFC 9637)
    ]
    .iter()
    .any(|(net, prefix)| in_net(*net, *prefix))
}

/// Resolves `host` through the internal resolver's shared view (ADR-0118 addendum 2026-12-06),
/// or with the runner's own resolver while there is none.
async fn resolve(host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
    match crate::internal_dns::lookup(host).await {
        Some(found) => found.map(|ips| {
            ips.into_iter()
                .map(|ip| SocketAddr::new(ip, port))
                .collect()
        }),
        None => tokio::net::lookup_host((host, port))
            .await
            .map(Iterator::collect)
            .map_err(|e| e.to_string()),
    }
}

/// Whether an address belongs to this host: binding a socket to it works only then.
fn is_own(ip: IpAddr) -> bool {
    std::net::UdpSocket::bind(SocketAddr::new(ip, 0)).is_ok()
}

/// The proxy and the allowed networks of the browsers by their address.
#[derive(Debug)]
pub(crate) struct Egress {
    /// Where the browsers reach the proxy (`http://<gateway>:<port>`).
    pub address: SocketAddr,
    allowed: Mutex<HashMap<IpAddr, Vec<Cidr>>>,
    /// Hosts never reached, whatever is allowed (the control plane).
    denied_hosts: Vec<String>,
}

impl Egress {
    /// Listens on `gateway` (a free port) and serves the browsers until the process ends.
    pub(crate) async fn start(
        gateway: IpAddr,
        denied_hosts: Vec<String>,
    ) -> Result<Arc<Self>, String> {
        // The gateway is the host's address on the browsers' bridge: a runner in a container
        // of its own network namespace (the compose installation) cannot listen on it.
        if !is_own(gateway) {
            return Err(format!(
                "the browsers' gateway {gateway} is not an address of this runner (it runs in a \
                 container without the host network), so it cannot serve their egress proxy; \
                 Browser Run needs a runner on the host network"
            ));
        }
        let listener = TcpListener::bind(SocketAddr::new(gateway, 0))
            .await
            .map_err(|e| format!("egress proxy on {gateway}: {e}"))?;
        let egress = Arc::new(Self {
            address: listener.local_addr().map_err(|e| e.to_string())?,
            allowed: Mutex::new(HashMap::new()),
            denied_hosts,
        });
        tokio::spawn(Arc::clone(&egress).serve(listener));
        Ok(egress)
    }

    /// Networks a browser at `ip` may reach although they are not public.
    pub(crate) fn allow(&self, ip: IpAddr, networks: Vec<Cidr>) {
        self.allowed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(ip, networks);
    }

    pub(crate) fn forget(&self, ip: IpAddr) {
        self.allowed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&ip);
    }

    async fn serve(self: Arc<Self>, listener: TcpListener) {
        loop {
            let Ok((stream, peer)) = listener.accept().await else {
                continue;
            };
            let egress = Arc::clone(&self);
            tokio::spawn(async move {
                let _ = egress.relay(stream, peer.ip()).await;
            });
        }
    }

    /// Whether a browser at `peer` may connect to `ip`.
    pub(crate) async fn permits(&self, peer: IpAddr, ip: IpAddr) -> bool {
        for host in &self.denied_hosts {
            if let Ok(found) = resolve(host, 0).await
                && found.iter().any(|a| canonical(a.ip()) == canonical(ip))
            {
                return false;
            }
        }
        if is_own(canonical(ip)) {
            return false;
        }
        if is_public(ip) {
            return true;
        }
        self.allowed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&peer)
            .is_some_and(|networks| networks.iter().any(|n| n.contains(ip)))
    }

    /// Resolves `host` with the runner's resolver and connects to its first address that answers,
    /// if every address is permitted.
    async fn connect(&self, peer: IpAddr, host: &str, port: u16) -> Result<TcpStream, Refusal> {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let addresses: Vec<SocketAddr> =
            match tokio::time::timeout(TIMEOUT, resolve(host, port)).await {
                Ok(Ok(found)) => found,
                Ok(Err(_)) | Err(_) => Vec::new(),
            };
        if addresses.is_empty() {
            tracing::info!(%peer, host, "browser egress: the host does not resolve");
            return Err(Refusal::Unresolved);
        }
        for address in &addresses {
            if !self.permits(peer, address.ip()).await {
                tracing::info!(%peer, host, %address, "browser egress refused");
                return Err(Refusal::Denied);
            }
        }
        for address in &addresses {
            if let Ok(Ok(stream)) = tokio::time::timeout(TIMEOUT, TcpStream::connect(address)).await
            {
                return Ok(stream);
            }
        }
        tracing::info!(%peer, host, ?addresses, "browser egress: no address answered");
        Err(Refusal::Unreachable)
    }

    /// One proxied connection: `CONNECT host:port` (TLS, `WebSockets`) or a plain HTTP request in
    /// absolute form, sent on with `Connection: close`.
    async fn relay(&self, mut client: TcpStream, peer: IpAddr) -> Result<(), String> {
        let head = tokio::time::timeout(TIMEOUT, read_head(&mut client))
            .await
            .map_err(|_| "timeout".to_owned())??;
        let text = String::from_utf8_lossy(&head.0).into_owned();
        let mut lines = text.split("\r\n");
        let request_line = lines.next().unwrap_or_default();
        let mut parts = request_line.split(' ');
        let (method, target, version) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or("HTTP/1.1"),
        );
        if method.eq_ignore_ascii_case("CONNECT") {
            let Some((host, port)) = split_host_port(target, 443) else {
                return refuse(&mut client, Refusal::Invalid).await;
            };
            let mut upstream = match self.connect(peer, &host, port).await {
                Ok(upstream) => upstream,
                Err(refusal) => return refuse(&mut client, refusal).await,
            };
            client
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .map_err(|e| e.to_string())?;
            upstream
                .write_all(&head.1)
                .await
                .map_err(|e| e.to_string())?;
            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            return Ok(());
        }
        let Some(rest) = target.strip_prefix("http://") else {
            return refuse(&mut client, Refusal::Invalid).await;
        };
        let (authority, path) = rest.find('/').map_or((rest, "/"), |i| rest.split_at(i));
        let Some((host, port)) = split_host_port(authority, 80) else {
            return refuse(&mut client, Refusal::Invalid).await;
        };
        let mut upstream = match self.connect(peer, &host, port).await {
            Ok(upstream) => upstream,
            Err(refusal) => return refuse(&mut client, refusal).await,
        };
        let mut out = format!("{method} {path} {version}\r\n");
        for line in lines.take_while(|l| !l.is_empty()) {
            let name = line.split(':').next().unwrap_or_default().trim();
            if [
                "connection",
                "proxy-connection",
                "proxy-authorization",
                "keep-alive",
            ]
            .iter()
            .any(|n| name.eq_ignore_ascii_case(n))
            {
                continue;
            }
            out.push_str(line);
            out.push_str("\r\n");
        }
        out.push_str("Connection: close\r\n\r\n");
        upstream
            .write_all(out.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        upstream
            .write_all(&head.1)
            .await
            .map_err(|e| e.to_string())?;
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        Ok(())
    }
}

/// The request head (through the empty line) and whatever followed it in the same reads.
async fn read_head(client: &mut TcpStream) -> Result<(Vec<u8>, Vec<u8>), String> {
    let mut buffer = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    loop {
        let n = client.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("closed".into());
        }
        buffer.extend_from_slice(&chunk[..n]);
        if let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            let rest = buffer.split_off(end + 4);
            return Ok((buffer, rest));
        }
        if buffer.len() > MAX_HEAD {
            return Err("head too large".into());
        }
    }
}

fn split_host_port(authority: &str, default: u16) -> Option<(String, u16)> {
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        let port = after
            .strip_prefix(':')
            .map_or(Some(default), |p| p.parse().ok())?;
        (host.to_owned(), port)
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        (host.to_owned(), port.parse().ok()?)
    } else {
        (authority.to_owned(), default)
    };
    (!host.is_empty()).then_some((host, port))
}

/// Why the proxy did not connect a browser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// Not a proxy request it serves.
    Invalid,
    /// An address of the host is not public (nor allowed).
    Denied,
    /// The runner's resolver does not know the host.
    Unresolved,
    /// No address of the host accepted the connection.
    Unreachable,
}

async fn refuse(client: &mut TcpStream, refusal: Refusal) -> Result<(), String> {
    let (status, reason, text) = match refusal {
        Refusal::Invalid => (400, "Bad Request", "opngw: invalid proxy request"),
        Refusal::Denied => (
            403,
            "Forbidden",
            "opngw: the browser may reach public addresses only (ADR-0130)",
        ),
        Refusal::Unresolved => (
            502,
            "Bad Gateway",
            "opngw: the host name does not resolve (DNS of the runner)",
        ),
        Refusal::Unreachable => (502, "Bad Gateway", "opngw: the host did not answer"),
    };
    let answer = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
        text.len()
    );
    client
        .write_all(answer.as_bytes())
        .await
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    #[test]
    fn only_public_addresses_are_public() {
        for private in [
            "10.1.2.3",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "127.0.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "100.127.255.255",
            "0.0.0.0",
            "224.0.0.1",
            "255.255.255.255",
            "198.18.0.1",
            "::1",
            "::",
            "fd00::1",
            "fc00::1",
            "fe80::1",
            "ff02::1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "2002:0a00:0001::1",
            "2001:db8::1",
            "64:ff9b::a00:1",
        ] {
            assert!(!is_public(ip(private)), "{private} must not be public");
        }
        for public in [
            "1.1.1.1",
            "8.8.8.8",
            "172.32.0.1",
            "100.128.0.1",
            "2606:4700:4700::1111",
            "2a00:1450:4001::1",
            "2002:0808:0808::1",
        ] {
            assert!(is_public(ip(public)), "{public} must be public");
        }
    }

    #[test]
    fn networks() {
        let net = Cidr::parse("10.0.5.0/24").unwrap_or_else(|| panic!("cidr"));
        assert!(net.contains(ip("10.0.5.9")));
        assert!(net.contains(ip("::ffff:10.0.5.9")));
        assert!(!net.contains(ip("10.0.6.1")));
        assert!(Cidr::parse("fd00::/8").is_some_and(|n| n.contains(ip("fd12::1"))));
        assert!(Cidr::parse("127.0.0.1").is_some_and(|n| n.contains(ip("127.0.0.1"))));
        assert!(Cidr::parse("10.0.0.0/33").is_none());
        assert!(Cidr::parse("nonsense").is_none());
        assert_eq!(
            split_host_port("[::1]:8080", 443),
            Some(("::1".into(), 8080))
        );
        assert_eq!(
            split_host_port("example.com", 80),
            Some(("example.com".into(), 80))
        );
    }

    async fn ask(proxy: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(proxy)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        stream
            .write_all(request.as_bytes())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let mut answer = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut answer)).await;
        String::from_utf8_lossy(&answer).into_owned()
    }

    /// Loopback and the metadata service are refused; an explicitly allowed network is reached.
    #[tokio::test]
    async fn refuses_private_addresses_unless_allowed() {
        let origin = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let port = origin.local_addr().unwrap_or_else(|e| panic!("{e}")).port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = origin.accept().await {
                tokio::spawn(async move {
                    let mut buffer = [0u8; 1024];
                    let _ = stream.read(&mut buffer).await;
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecret")
                        .await;
                });
            }
        });
        let egress = Egress::start(ip("127.0.0.1"), vec!["control.invalid".into()])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let plain = format!("GET http://127.0.0.1:{port}/ HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
        let answer = ask(egress.address, &plain).await;
        assert!(answer.starts_with("HTTP/1.1 403"), "{answer}");
        assert!(!answer.contains("secret"));
        let metadata = "GET http://169.254.169.254/latest/meta-data/ HTTP/1.1\r\nHost: 169.254.169.254\r\n\r\n";
        assert!(
            ask(egress.address, metadata)
                .await
                .starts_with("HTTP/1.1 403")
        );
        let tunnel = "CONNECT 169.254.169.254:443 HTTP/1.1\r\nHost: 169.254.169.254:443\r\n\r\n";
        assert!(
            ask(egress.address, tunnel)
                .await
                .starts_with("HTTP/1.1 403")
        );
        let tunnel = "CONNECT 10.0.0.1:443 HTTP/1.1\r\n\r\n";
        assert!(
            ask(egress.address, tunnel)
                .await
                .starts_with("HTTP/1.1 403")
        );
        // Loopback stays the runner's own even when "allowed"; another private network opens.
        egress.allow(
            ip("127.0.0.1"),
            vec![Cidr::parse("127.0.0.0/8").unwrap_or_else(|| panic!())],
        );
        assert!(
            ask(egress.address, &plain)
                .await
                .starts_with("HTTP/1.1 403")
        );
        assert!(!egress.permits(ip("127.0.0.1"), ip("127.0.0.1")).await);
        egress.allow(
            ip("127.0.0.1"),
            vec![Cidr::parse("10.9.0.0/16").unwrap_or_else(|| panic!())],
        );
        assert!(egress.permits(ip("127.0.0.1"), ip("10.9.1.2")).await);
        assert!(!egress.permits(ip("127.0.0.1"), ip("10.8.1.2")).await);
        assert!(!egress.permits(ip("127.0.0.2"), ip("10.9.1.2")).await);
        assert!(egress.permits(ip("127.0.0.1"), ip("1.1.1.1")).await);
        egress.forget(ip("127.0.0.1"));
        assert!(!egress.permits(ip("127.0.0.1"), ip("10.9.1.2")).await);
        // A name the resolver does not know is not reported as a private address.
        let unknown = "GET http://opngw-egress-test.invalid/ HTTP/1.1\r\nHost: x\r\n\r\n";
        let answer = ask(egress.address, unknown).await;
        assert!(answer.starts_with("HTTP/1.1 502"), "{answer}");
        assert!(answer.contains("does not resolve"), "{answer}");
    }
}
