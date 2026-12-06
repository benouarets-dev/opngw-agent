//! The runner's side of the internal DNS zone (opngw ADR-0118): takes the zone from the signed
//! assignment (field `internal_dns`), attaches the resolver container (`opngw-agent dns`) to every
//! environment network of the zone at the network's `.254`, points new containers at it and
//! writes the file the resolver answers from (`dns.json`): the zone plus the names Docker reports
//! in each network.
//!
//! Workloads outside environment networks (isolate hosts, container jobs, build steps, the
//! browsers' egress) get the shared view (ADR-0118 addendum 2026-12-06): through the shared
//! listener the compose file publishes on the runner's publish address, or the resolver's address
//! in a shared network the runner attaches it to (`opngw-build`).
//!
//! The zone's types are defined here until the opngw dependency moves to a tag that has them in
//! `opngw_core::internal_dns`; the JSON is the same.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::docker::Docker;

/// How often the runner checks networks and names.
const INTERVAL: Duration = Duration::from_secs(3);
/// Most environments, services, nodes or upstreams one zone may carry.
const MAX_ENTRIES: usize = 4096;
/// The file the resolver reads, in [`Settings::dir`].
pub const FILE: &str = "dns.json";

/// A runner's part of the internal zone (`opngw_core::internal_dns::RunnerZone`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Zone {
    pub ttl: u32,
    pub component_ttl: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstreams: Vec<SocketAddr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub environments: Vec<ZoneEnvironment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<ZoneRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<ZoneRecord>,
}

/// An environment network of the zone (without Docker's `opngw-` prefix).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ZoneEnvironment {
    pub network: String,
    pub tenant: String,
    pub application: String,
    pub environment: String,
}

/// A name under `.opngw` with its addresses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ZoneRecord {
    pub name: String,
    pub addresses: Vec<IpAddr>,
}

/// `dns.json`: what the resolver answers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolverFile {
    pub ttl: u32,
    pub component_ttl: u32,
    #[serde(default)]
    pub upstreams: Vec<SocketAddr>,
    #[serde(default)]
    pub services: Vec<ZoneRecord>,
    #[serde(default)]
    pub nodes: Vec<ZoneRecord>,
    #[serde(default)]
    pub networks: Vec<NetworkView>,
    /// Networks whose containers may ask the shared view.
    #[serde(default)]
    pub shared: Vec<SharedNetwork>,
}

/// A network with the shared view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedNetwork {
    /// Docker's name.
    pub network: String,
    pub subnet: String,
    /// The resolver's address in the network when the runner attached it there; without one the
    /// containers reach the shared listener through the publish address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<Ipv4Addr>,
}

/// One environment network as the resolver sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkView {
    /// Docker's name (`opngw-<network>`).
    pub network: String,
    pub tenant: String,
    pub application: String,
    pub environment: String,
    /// The network's subnet: queries must come from it.
    pub subnet: String,
    /// The resolver's address in the network.
    pub address: Ipv4Addr,
    /// Names (aliases) in the network with their addresses.
    #[serde(default)]
    pub names: BTreeMap<String, Vec<IpAddr>>,
}

/// The resolver container and the directory shared with it.
#[derive(Debug, Clone, Default)]
pub struct Settings {
    pub container: String,
    pub dir: PathBuf,
    /// Where workloads outside environment networks reach the shared listener (port 53): the
    /// publish address when the compose file publishes it there; `None`: they keep Docker's
    /// resolver.
    pub shared_address: Option<IpAddr>,
    /// Networks whose subnets may ask the shared view through that address.
    pub shared_networks: Vec<String>,
    /// Networks the resolver is attached to at their last host address, with the shared view.
    pub attach_networks: Vec<String>,
}

/// The zone of the last verified assignment; `None` without one or without the field.
static ZONE: RwLock<Option<Arc<Zone>>> = RwLock::new(None);
/// Set once [`run`] starts: new containers are pointed at the resolver only then.
static SETTINGS: OnceLock<Settings> = OnceLock::new();
/// Set once the resolver's file has been written: until then the resolver binds no address, so
/// pointing a container at it would leave the container without any name resolution.
static SERVING: AtomicBool = AtomicBool::new(false);

fn label(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 63
        && !text.starts_with('-')
        && !text.ends_with('-')
        && text
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Zone {
    fn check(&self) -> Result<(), String> {
        if [
            self.upstreams.len(),
            self.environments.len(),
            self.services.len(),
            self.nodes.len(),
        ]
        .iter()
        .any(|n| *n > MAX_ENTRIES)
        {
            return Err(format!("internal_dns: more than {MAX_ENTRIES} entries"));
        }
        for env in &self.environments {
            if !label(&env.application) || !label(&env.environment) || env.network.is_empty() {
                return Err(format!(
                    "internal_dns: {}.{} is not a DNS name",
                    env.environment, env.application
                ));
            }
        }
        for record in self.services.iter().chain(&self.nodes) {
            let under = record
                .name
                .strip_suffix(".opngw")
                .is_some_and(|rest| rest.split('.').all(label));
            if !under || record.name.len() > 253 {
                return Err(format!(
                    "internal_dns: {:?} is not a name under .opngw",
                    record.name
                ));
            }
        }
        Ok(())
    }
}

/// Takes the field `internal_dns` out of a verified assignment (the pinned opngw-core does not
/// know it) and keeps the zone; an assignment without it clears the zone.
///
/// # Errors
///
/// Returns an error for invalid JSON or an invalid zone.
pub fn split_zone(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut value: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let zone = match value.as_object_mut().and_then(|o| o.remove("internal_dns")) {
        Some(field) => {
            let zone: Zone = serde_json::from_value(field).map_err(|e| e.to_string())?;
            zone.check()?;
            Some(Arc::new(zone))
        }
        None => None,
    };
    let changed = zone.is_some();
    if let Ok(mut slot) = ZONE.write() {
        *slot = zone;
    }
    if changed {
        serde_json::to_vec(&value).map_err(|e| e.to_string())
    } else {
        Ok(bytes.to_vec())
    }
}

fn zone() -> Option<Arc<Zone>> {
    ZONE.read().ok().and_then(|z| z.clone())
}

/// The resolver's address in a network: the last host address of its IPv4 subnet (`.254` of a
/// `/24`).
#[must_use]
pub fn resolver_address(subnet: &str) -> Option<Ipv4Addr> {
    let (base, prefix) = subnet.split_once('/')?;
    let base: Ipv4Addr = base.parse().ok()?;
    let prefix: u32 = prefix.parse().ok()?;
    if !(8..=29).contains(&prefix) {
        return None;
    }
    let mask = u32::MAX << (32 - prefix);
    let broadcast = (u32::from(base) & mask) | !mask;
    Some(Ipv4Addr::from(broadcast - 1))
}

/// Whether `address` lies in `subnet` (`a.b.c.d/n`, IPv4).
#[must_use]
pub fn in_subnet(address: IpAddr, subnet: &str) -> bool {
    let IpAddr::V4(address) = address.to_canonical() else {
        return false;
    };
    let Some((base, prefix)) = subnet.split_once('/') else {
        return false;
    };
    let (Ok(base), Ok(prefix)) = (base.parse::<Ipv4Addr>(), prefix.parse::<u32>()) else {
        return false;
    };
    if prefix > 32 {
        return false;
    }
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    u32::from(address) & mask == u32::from(base) & mask
}

/// The IPv4 subnet of a network as the engine describes it.
fn subnet_of(network: &Value) -> Option<String> {
    network["IPAM"]["Config"]
        .as_array()?
        .iter()
        .filter_map(|c| c["Subnet"].as_str())
        .find(|s| s.contains('.'))
        .map(str::to_owned)
}

/// The zone environment of a Docker network, if the zone has one.
fn environment_of<'a>(zone: &'a Zone, network: &str) -> Option<&'a ZoneEnvironment> {
    let plain = network.strip_prefix("opngw-")?;
    zone.environments.iter().find(|e| e.network == plain)
}

/// Points a new container at the resolver of its network (`HostConfig.Dns`), attaching the
/// resolver first; leaves the configuration unchanged without internal DNS, before the resolver's
/// file is written, or when that fails.
pub async fn configure(docker: &Docker, network: &str, config: &mut Value) {
    let (Some(settings), Some(zone)) = (SETTINGS.get(), zone()) else {
        return;
    };
    if !SERVING.load(Ordering::Relaxed) {
        tracing::warn!(
            network,
            "container without internal DNS: the resolver's file is not written yet"
        );
        return;
    }
    if environment_of(&zone, network).is_none() {
        return;
    }
    let address = async {
        let described = docker.network(network).await?;
        let subnet = subnet_of(&described).ok_or("the network has no IPv4 subnet")?;
        let address = resolver_address(&subnet).ok_or("the subnet is too small")?;
        docker
            .connect_at(network, &settings.container, address)
            .await?;
        Ok::<_, String>(address)
    }
    .await;
    match address {
        Ok(address) => config["HostConfig"]["Dns"] = serde_json::json!([address.to_string()]),
        Err(error) => tracing::warn!(network, error, "container without internal DNS"),
    }
}

/// Points a new container outside the environment networks at the shared listener
/// (`HostConfig.Dns`); unchanged without internal DNS, before the resolver's file is written or
/// without a shared address.
pub fn configure_shared(config: &mut Value) {
    let (Some(settings), Some(_)) = (SETTINGS.get(), zone()) else {
        return;
    };
    let Some(address) = settings.shared_address else {
        return;
    };
    if !SERVING.load(Ordering::Relaxed) {
        tracing::warn!("container without internal DNS: the resolver's file is not written yet");
        return;
    }
    config["HostConfig"]["Dns"] = serde_json::json!([address.to_string()]);
}

/// How long the shared view gets for one lookup of the runner itself.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Resolves `host` through the resolver's shared listener for the runner itself (the browsers'
/// egress); `None` when the runner has no shared view (internal DNS off, or not serving yet), so
/// the caller resolves with the system resolver.
pub async fn lookup(host: &str) -> Option<Result<Vec<IpAddr>, String>> {
    let settings = SETTINGS.get()?;
    zone()?;
    if settings.shared_address.is_none() || !SERVING.load(Ordering::Relaxed) {
        return None;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(Ok(vec![ip]));
    }
    let server = (settings.container.as_str(), crate::dns_server::SHARED_PORT);
    Some(
        tokio::time::timeout(LOOKUP_TIMEOUT, resolve(server, host))
            .await
            .unwrap_or_else(|_| Err("the internal resolver did not answer".into())),
    )
}

async fn resolve(server: (&str, u16), host: &str) -> Result<Vec<IpAddr>, String> {
    use hickory_proto::op::{Message, MessageType, OpCode, Query};
    use hickory_proto::rr::{Name, RData, RecordType};
    let server = tokio::net::lookup_host(server)
        .await
        .map_err(|e| e.to_string())?
        .next()
        .ok_or("the internal resolver has no address")?;
    let name =
        Name::from_ascii(format!("{}.", host.trim_end_matches('.'))).map_err(|e| e.to_string())?;
    let mut found = Vec::new();
    for (n, kind) in [RecordType::A, RecordType::AAAA].into_iter().enumerate() {
        let mut query = Message::new(
            u16::try_from(n).unwrap_or_default() + 1,
            MessageType::Query,
            OpCode::Query,
        );
        query.metadata.recursion_desired = true;
        query.add_query(Query::query(name.clone(), kind));
        let bytes = query.to_vec().map_err(|e| e.to_string())?;
        let reply = crate::dns_server::forward(&[server], &bytes, false)
            .await
            .ok_or("the internal resolver did not answer")?;
        let reply = Message::from_vec(&reply).map_err(|e| e.to_string())?;
        for record in &reply.answers {
            match &record.data {
                RData::A(a) => found.push(IpAddr::V4(a.0)),
                RData::AAAA(a) => found.push(IpAddr::V6(a.0)),
                _ => {}
            }
        }
    }
    Ok(found)
}

/// Endpoint aliases already read, by container id and network.
type AliasCache = HashMap<(String, String), Vec<String>>;

/// Points new containers at the resolver from now on and keeps it attached to the zone's
/// networks and its file current.
pub fn start(settings: Settings, docker: Docker) {
    let settings = SETTINGS.get_or_init(|| settings).clone();
    tokio::spawn(run(settings, docker));
}

async fn run(settings: Settings, docker: Docker) {
    let mut aliases = AliasCache::new();
    let mut written: Option<ResolverFile> = None;
    let mut warned = false;
    loop {
        match pass(&settings, &docker, &mut aliases).await {
            Ok(file) => {
                warned = false;
                if written.as_ref() != Some(&file) {
                    match write(&settings, &file) {
                        Ok(()) => {
                            written = Some(file);
                            SERVING.store(true, Ordering::Relaxed);
                        }
                        Err(error) => tracing::error!(
                            error,
                            dir = %settings.dir.display(),
                            "cannot write the DNS file (the directory must be writable by the runner's user, 65532)"
                        ),
                    }
                }
            }
            Err(error) if !warned => {
                warned = true;
                tracing::warn!(error, "internal DNS not updated");
            }
            Err(_) => {}
        }
        tokio::time::sleep(INTERVAL).await;
    }
}

fn write(settings: &Settings, file: &ResolverFile) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(file).map_err(|e| e.to_string())?;
    std::fs::create_dir_all(&settings.dir).map_err(|e| e.to_string())?;
    let tmp = settings.dir.join(format!("{FILE}.tmp"));
    std::fs::write(&tmp, bytes).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, settings.dir.join(FILE)).map_err(|e| e.to_string())
}

/// One pass: attach and detach the resolver, read the names of the zone's networks.
async fn pass(
    settings: &Settings,
    docker: &Docker,
    aliases: &mut AliasCache,
) -> Result<ResolverFile, String> {
    let zone = zone().unwrap_or_default();
    let existing: BTreeSet<String> = docker.networks().await?.into_iter().collect();
    let wanted: BTreeMap<String, &ZoneEnvironment> = zone
        .environments
        .iter()
        .map(|e| (format!("opngw-{}", e.network), e))
        .filter(|(name, _)| existing.contains(name))
        .collect();
    let attached = docker.attachments(&settings.container).await?;
    for network in attached.keys() {
        // Managed networks only: the platform network the resolver starts in stays.
        if !wanted.contains_key(network) && existing.contains(network) {
            docker.disconnect(network, &settings.container).await?;
            tracing::info!(network, "DNS resolver detached");
        }
    }
    let mut networks = Vec::new();
    let mut seen = BTreeSet::new();
    for (name, env) in &wanted {
        let described = docker.network(name).await?;
        let Some(subnet) = subnet_of(&described) else {
            continue;
        };
        let Some(address) = resolver_address(&subnet) else {
            continue;
        };
        if !attached.contains_key(name) {
            docker
                .connect_at(name, &settings.container, address)
                .await?;
            tracing::info!(network = name, %address, "DNS resolver attached");
        }
        let mut names: BTreeMap<String, Vec<IpAddr>> = BTreeMap::new();
        if let Some(containers) = described["Containers"].as_object() {
            for (id, endpoint) in containers {
                let Some(ip) = endpoint["IPv4Address"]
                    .as_str()
                    .and_then(|a| a.split('/').next())
                    .and_then(|a| a.parse::<IpAddr>().ok())
                else {
                    continue;
                };
                if ip == IpAddr::V4(address) {
                    continue;
                }
                let key = (id.clone(), name.clone());
                seen.insert(key.clone());
                if !aliases.contains_key(&key) {
                    let Ok(found) = docker.attachments(id).await else {
                        continue;
                    };
                    let list = found.get(name).map_or_else(Vec::new, |(_, a)| a.clone());
                    aliases.insert(key.clone(), list);
                }
                for alias in aliases.get(&key).into_iter().flatten() {
                    if label(alias) {
                        names.entry(alias.clone()).or_default().push(ip);
                    }
                }
            }
        }
        for addresses in names.values_mut() {
            addresses.sort();
            addresses.dedup();
        }
        networks.push(NetworkView {
            network: name.clone(),
            tenant: env.tenant.clone(),
            application: env.application.clone(),
            environment: env.environment.clone(),
            subnet,
            address,
            names,
        });
    }
    aliases.retain(|key, _| seen.contains(key));
    let shared = if zone_present() {
        shared_networks(settings, docker, &attached).await
    } else {
        Vec::new()
    };
    Ok(ResolverFile {
        ttl: zone.ttl,
        component_ttl: zone.component_ttl,
        upstreams: zone.upstreams.clone(),
        services: zone.services.clone(),
        nodes: zone.nodes.clone(),
        networks,
        shared,
    })
}

fn zone_present() -> bool {
    zone().is_some()
}

/// The shared networks: the ones the resolver is attached to at their last host address (attached
/// here when missing) and the ones that reach the shared listener; a network that does not exist
/// (yet) is left out.
async fn shared_networks(
    settings: &Settings,
    docker: &Docker,
    attached: &BTreeMap<String, (String, Vec<String>)>,
) -> Vec<SharedNetwork> {
    let mut shared = Vec::new();
    for name in &settings.attach_networks {
        let Ok(described) = docker.network(name).await else {
            continue;
        };
        let Some(subnet) = subnet_of(&described) else {
            continue;
        };
        let Some(address) = resolver_address(&subnet) else {
            continue;
        };
        if !attached.contains_key(name) {
            match docker.connect_at(name, &settings.container, address).await {
                Ok(()) => tracing::info!(network = name, %address, "DNS resolver attached"),
                Err(error) => {
                    tracing::warn!(network = name, error, "DNS resolver not attached");
                    continue;
                }
            }
        }
        shared.push(SharedNetwork {
            network: name.clone(),
            subnet,
            address: Some(address),
        });
    }
    if settings.shared_address.is_some() {
        for name in &settings.shared_networks {
            let Ok(described) = docker.network(name).await else {
                continue;
            };
            if let Some(subnet) = subnet_of(&described) {
                shared.push(SharedNetwork {
                    network: name.clone(),
                    subnet,
                    address: None,
                });
            }
        }
    }
    shared
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_zone_is_taken_out_of_the_assignment() {
        let bytes = br#"{"version":2,"workloads":[],"internal_dns":{"ttl":60,"component_ttl":5,
            "environments":[{"network":"a1-production","tenant":"t1","application":"shop",
            "environment":"production"}],"services":[{"name":"smtp.opngw","addresses":["10.0.0.2"]}]}}"#;
        let rest = split_zone(bytes).unwrap();
        let value: Value = serde_json::from_slice(&rest).unwrap();
        assert!(value.get("internal_dns").is_none());
        assert_eq!(value["version"], 2);
        let current = zone().unwrap();
        assert_eq!(current.services[0].name, "smtp.opngw");
        assert!(environment_of(&current, "opngw-a1-production").is_some());
        assert!(environment_of(&current, "a1-production").is_none());
        // Without the field the zone is gone and the bytes stay as they were.
        let plain = br#"{"version":3,"workloads":[]}"#;
        assert_eq!(split_zone(plain).unwrap(), plain.to_vec());
        assert!(zone().is_none());
        // Names outside .opngw and environments that are no DNS labels are refused.
        let bad = br#"{"version":4,"workloads":[],"internal_dns":{"ttl":60,"component_ttl":5,
            "services":[{"name":"smtp.example.com","addresses":["10.0.0.2"]}]}}"#;
        assert!(split_zone(bad).is_err());
        let bad = br#"{"version":4,"workloads":[],"internal_dns":{"ttl":60,"component_ttl":5,
            "environments":[{"network":"n","tenant":"t","application":"Shop","environment":"p"}]}}"#;
        assert!(split_zone(bad).is_err());
    }

    #[test]
    fn the_resolver_takes_the_last_host_address() {
        assert_eq!(
            resolver_address("10.234.3.0/24"),
            Some(Ipv4Addr::new(10, 234, 3, 254))
        );
        assert_eq!(
            resolver_address("10.234.0.0/16"),
            Some(Ipv4Addr::new(10, 234, 255, 254))
        );
        assert_eq!(resolver_address("10.234.3.0/31"), None);
        assert_eq!(resolver_address("fd00::/64"), None);
        assert!(in_subnet("10.234.3.7".parse().unwrap(), "10.234.3.0/24"));
        assert!(!in_subnet("10.234.4.7".parse().unwrap(), "10.234.3.0/24"));
        assert!(in_subnet(
            "::ffff:10.234.3.7".parse().unwrap(),
            "10.234.3.0/24"
        ));
        assert!(!in_subnet("fd00::1".parse().unwrap(), "10.234.3.0/24"));
    }
}
