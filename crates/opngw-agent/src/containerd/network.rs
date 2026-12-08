//! Networks of the containerd engine (opngw ADR-0169 addendum, B2): one Linux bridge per
//! application network with a `/24` of the runner's pool, set up by the pinned CNI plugins
//! (`bridge` with `host-local` addresses and masquerading, `portmap` for published ports) in a
//! network namespace per container.
//!
//! Isolation stays with the host firewall (`opngw-firewall` with `OPNGW_FIREWALL_HOOK=FORWARD`,
//! ADR-0072): its rules are the only ones for the pool's traffic. The CNI `firewall` plugin is not
//! used, because its accept rules in `FORWARD` would come before them.
//!
//! The engine keeps its records as files below its root: `networks/<name>.json` and
//! `attachments/<container>.json` (the namespace, the addresses, the CNI results for removal, the
//! published ports).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::docker::SubnetPool;

/// The CNI specification version of the generated configurations.
const CNI_VERSION: &str = "1.0.0";
/// Where the CNI plugins are installed (deploy/host/install-runner.sh).
pub const CNI_BIN: &str = "/opt/cni/bin";
/// The container's interface in its first network.
const INTERFACE: &str = "eth0";

/// An application network.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Network {
    pub name: String,
    /// `a.b.c.0/24`.
    pub subnet: String,
    /// The bridge's address (`a.b.c.1`), the containers' gateway.
    pub gateway: String,
    /// The Linux bridge (at most 15 characters).
    pub bridge: String,
}

/// A container's networks.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Attachment {
    /// `/run/netns/<name>`.
    pub netns: String,
    /// Network → its endpoint.
    pub endpoints: BTreeMap<String, Endpoint>,
    /// Container port → host port.
    pub ports: BTreeMap<u16, u16>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Endpoint {
    pub interface: String,
    /// `a.b.c.d/24`.
    pub address: String,
    pub aliases: Vec<String>,
    /// The port mappings given to `portmap` (needed again for removal).
    pub port_mappings: Vec<Value>,
    /// The CNI result of ADD, the `prevResult` of DEL.
    pub result: Value,
}

/// A published port: container port and protocol, and where on the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    pub container_port: u16,
    pub protocol: String,
    pub host_ip: String,
    /// `None`: a free port of the host.
    pub host_port: Option<u16>,
}

/// One CNI command for one container in one network.
#[derive(Clone, Copy)]
struct Call<'a> {
    command: &'a str,
    list: &'a Value,
    container: &'a str,
    netns: &'a str,
    interface: &'a str,
    port_mappings: &'a [Value],
}

/// The records and the CNI plugins of the engine.
#[derive(Debug, Clone)]
pub struct Networks {
    pub root: PathBuf,
    pub cni_bin: PathBuf,
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// The bridge of a network: a stable, short name from its name.
#[must_use]
pub fn bridge_name(network: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, network.as_bytes());
    let hex = hex(&digest.as_ref()[..5]);
    format!("opngw{hex}")
}

/// The network namespace of a container.
#[must_use]
pub fn netns_name(container: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, container.as_bytes());
    let hex = hex(&digest.as_ref()[..8]);
    format!("opngw-{hex}")
}

/// The CNI configuration list of a network.
#[must_use]
pub fn conflist(network: &Network, ipam_dir: &Path) -> Value {
    json!({
        "cniVersion": CNI_VERSION,
        "name": network.name,
        "plugins": [
            {
                "type": "bridge",
                "bridge": network.bridge,
                "isGateway": true,
                "ipMasq": true,
                "hairpinMode": true,
                "ipam": {
                    "type": "host-local",
                    "ranges": [[{ "subnet": network.subnet, "gateway": network.gateway }]],
                    "routes": [{ "dst": "0.0.0.0/0" }],
                    "dataDir": ipam_dir.to_string_lossy(),
                },
            },
            { "type": "portmap", "capabilities": { "portMappings": true }, "snat": true },
        ],
    })
}

/// Published ports of a create body's `PortBindings` (`"8080/tcp": [{HostIp, HostPort}]`).
///
/// # Errors
///
/// A port or protocol that is not valid.
pub fn published(
    bindings: &BTreeMap<String, Vec<crate::engine::PortBinding>>,
) -> Result<Vec<Published>, String> {
    let mut ports = Vec::new();
    for (key, list) in bindings {
        let (port, protocol) = key.split_once('/').unwrap_or((key, "tcp"));
        let container_port: u16 = port.parse().map_err(|_| format!("port {key:?}"))?;
        if !matches!(protocol, "tcp" | "udp") {
            return Err(format!("port {key:?}: protocol"));
        }
        for binding in list {
            let host_port = if binding.host_port.is_empty() {
                None
            } else {
                Some(
                    binding
                        .host_port
                        .parse()
                        .map_err(|_| format!("host port {:?}", binding.host_port))?,
                )
            };
            let host_ip = if binding.host_ip.is_empty() {
                "0.0.0.0".into()
            } else {
                binding.host_ip.clone()
            };
            ports.push(Published {
                container_port,
                protocol: protocol.into(),
                host_ip,
                host_port,
            });
        }
    }
    Ok(ports)
}

/// A free TCP port on `ip` (or UDP for `udp`), for a binding without a host port.
fn free_port(ip: &str, protocol: &str) -> Result<u16, String> {
    let address = format!("{ip}:0");
    let port = if protocol == "udp" {
        std::net::UdpSocket::bind(&address).and_then(|s| s.local_addr())
    } else {
        std::net::TcpListener::bind(&address).and_then(|s| s.local_addr())
    }
    .map_err(|e| format!("no free port on {ip}: {e}"))?
    .port();
    Ok(port)
}

async fn command(program: &str, args: &[&str]) -> Result<String, String> {
    let output = tokio::process::Command::new(program)
        .args(args)
        .output()
        .await
        .map_err(|e| format!("{program}: {e}"))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(format!(
            "{program} {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

impl Networks {
    fn network_path(&self, name: &str) -> Result<PathBuf, String> {
        if name.is_empty() || name.contains('/') || name.starts_with('.') {
            return Err(format!("network name {name:?}"));
        }
        Ok(self.root.join("networks").join(format!("{name}.json")))
    }

    fn attachment_path(&self, container: &str) -> PathBuf {
        self.root
            .join("attachments")
            .join(format!("{container}.json"))
    }

    fn ipam_dir(&self) -> PathBuf {
        self.root.join("ipam")
    }

    /// The network `name`, if it exists.
    ///
    /// # Errors
    ///
    /// Its record cannot be read.
    pub fn get(&self, name: &str) -> Result<Option<Network>, String> {
        let path = self.network_path(name)?;
        match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    /// Every network.
    ///
    /// # Errors
    ///
    /// The records cannot be read.
    pub fn list(&self) -> Result<Vec<Network>, String> {
        let dir = self.root.join("networks");
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(format!("{}: {e}", dir.display())),
        };
        let mut networks = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(name) = name.strip_suffix(".json")
                && let Some(network) = self.get(name)?
            {
                networks.push(network);
            }
        }
        networks.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(networks)
    }

    /// Creates the network with a free `/24` of `pool` unless it exists. The caller serialises
    /// calls (one lock per engine), so two networks never take one subnet.
    ///
    /// # Errors
    ///
    /// The pool is used up, or the record cannot be written.
    pub fn ensure(&self, name: &str, pool: SubnetPool) -> Result<Network, String> {
        if let Some(network) = self.get(name)? {
            return Ok(network);
        }
        let used: Vec<String> = self.list()?.into_iter().map(|n| n.subnet).collect();
        let subnet = pool
            .free(&used)
            .ok_or("the address pool of application networks is used up")?;
        let base = subnet.split('/').next().unwrap_or_default();
        let gateway = format!(
            "{}.1",
            base.rsplit_once('.').map_or(base, |(prefix, _)| prefix)
        );
        let network = Network {
            name: name.to_owned(),
            subnet,
            gateway,
            bridge: bridge_name(name),
        };
        let path = self.network_path(name)?;
        std::fs::create_dir_all(path.parent().unwrap_or(&self.root))
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let bytes = serde_json::to_vec_pretty(&network).map_err(|e| e.to_string())?;
        std::fs::write(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(network)
    }

    /// Removes a network no container is attached to, with its bridge.
    ///
    /// # Errors
    ///
    /// A container is still attached, or the bridge cannot be removed.
    pub async fn remove(&self, name: &str) -> Result<(), String> {
        let Some(network) = self.get(name)? else {
            return Ok(());
        };
        for attachment in self.attachments()? {
            if attachment.1.endpoints.contains_key(name) {
                return Err(format!("network {name} has active endpoints"));
            }
        }
        // The bridge plugin leaves the bridge behind; it may not exist (never used).
        let _ = command("ip", &["link", "delete", &network.bridge]).await;
        let _ = std::fs::remove_dir_all(self.ipam_dir().join(name));
        let path = self.network_path(name)?;
        std::fs::remove_file(&path).map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Every container's attachment.
    ///
    /// # Errors
    ///
    /// The records cannot be read.
    pub fn attachments(&self) -> Result<Vec<(String, Attachment)>, String> {
        let dir = self.root.join("attachments");
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(format!("{}: {e}", dir.display())),
        };
        let mut all = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(container) = name.strip_suffix(".json")
                && let Some(attachment) = self.attachment(container)?
            {
                all.push((container.to_owned(), attachment));
            }
        }
        Ok(all)
    }

    /// A container's attachment, if it has one.
    ///
    /// # Errors
    ///
    /// Its record cannot be read.
    pub fn attachment(&self, container: &str) -> Result<Option<Attachment>, String> {
        let path = self.attachment_path(container);
        match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    fn save(&self, container: &str, attachment: &Attachment) -> Result<(), String> {
        let path = self.attachment_path(container);
        std::fs::create_dir_all(path.parent().unwrap_or(&self.root))
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let bytes = serde_json::to_vec_pretty(attachment).map_err(|e| e.to_string())?;
        std::fs::write(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Runs one plugin of a configuration list.
    async fn plugin(
        &self,
        call: &Call<'_>,
        plugin: &Value,
        previous: Option<&Value>,
    ) -> Result<Value, String> {
        let Call {
            command,
            list,
            container,
            netns,
            interface,
            port_mappings,
        } = *call;
        let kind = plugin["type"].as_str().ok_or("a CNI plugin without type")?;
        if kind.contains('/') {
            return Err(format!("CNI plugin {kind:?}"));
        }
        let mut config = plugin.clone();
        config["cniVersion"] = list["cniVersion"].clone();
        config["name"] = list["name"].clone();
        if let Some(previous) = previous {
            config["prevResult"] = previous.clone();
        }
        if plugin["capabilities"]["portMappings"] == true {
            config["runtimeConfig"] = json!({ "portMappings": port_mappings });
        }
        let mut child = tokio::process::Command::new(self.cni_bin.join(kind))
            .env_clear()
            .env("CNI_COMMAND", command)
            .env("CNI_CONTAINERID", container)
            .env("CNI_NETNS", netns)
            .env("CNI_IFNAME", interface)
            .env("CNI_PATH", &self.cni_bin)
            .env("PATH", "/usr/sbin:/usr/bin:/sbin:/bin")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| format!("CNI plugin {kind}: {e}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            use tokio::io::AsyncWriteExt;
            stdin
                .write_all(config.to_string().as_bytes())
                .await
                .map_err(|e| format!("CNI plugin {kind}: {e}"))?;
        }
        let output = child
            .wait_with_output()
            .await
            .map_err(|e| format!("CNI plugin {kind}: {e}"))?;
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
        if !output.status.success() {
            let message = answer["msg"].as_str().map_or_else(
                || String::from_utf8_lossy(&output.stderr).trim().to_owned(),
                str::to_owned,
            );
            return Err(format!("CNI {command} {kind}: {message}"));
        }
        Ok(answer)
    }

    /// Adds a container (its namespace `netns`) to a network: ADD through every plugin.
    async fn add(
        &self,
        network: &Network,
        container: &str,
        netns: &str,
        interface: &str,
        port_mappings: &[Value],
    ) -> Result<Value, String> {
        let list = conflist(network, &self.ipam_dir().join(&network.name));
        let call = Call {
            command: "ADD",
            list: &list,
            container,
            netns,
            interface,
            port_mappings,
        };
        let mut result: Option<Value> = None;
        for plugin in list["plugins"].as_array().into_iter().flatten() {
            result = Some(self.plugin(&call, plugin, result.as_ref()).await?);
        }
        result.ok_or_else(|| "a CNI configuration without plugins".into())
    }

    /// Removes a container from a network: DEL through every plugin, last first.
    async fn delete(
        &self,
        network: &Network,
        container: &str,
        netns: &str,
        endpoint: &Endpoint,
    ) -> Result<(), String> {
        let list = conflist(network, &self.ipam_dir().join(&network.name));
        let plugins: Vec<&Value> = list["plugins"].as_array().into_iter().flatten().collect();
        let call = Call {
            command: "DEL",
            list: &list,
            container,
            netns,
            interface: &endpoint.interface,
            port_mappings: &endpoint.port_mappings,
        };
        let mut first_error = None;
        for plugin in plugins.into_iter().rev() {
            if let Err(error) = self.plugin(&call, plugin, Some(&endpoint.result)).await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Creates the container's network namespace and adds it to `network` with its published
    /// ports; records the attachment. Undone again on failure.
    ///
    /// # Errors
    ///
    /// The network does not exist, or the namespace or a plugin fails.
    pub async fn attach(
        &self,
        container: &str,
        network: &str,
        aliases: &[String],
        ports: &[Published],
    ) -> Result<Attachment, String> {
        let network = self
            .get(network)?
            .ok_or_else(|| format!("network {network} not found"))?;
        let name = netns_name(container);
        // A namespace left by an interrupted create of the same container.
        if Path::new("/run/netns").join(&name).exists() {
            self.detach(container).await?;
        }
        command("ip", &["netns", "add", &name]).await?;
        let netns = format!("/run/netns/{name}");
        let mut mappings = Vec::new();
        let mut host_ports = BTreeMap::new();
        for port in ports {
            let host_port = match port.host_port {
                Some(p) => p,
                None => free_port(&port.host_ip, &port.protocol)?,
            };
            host_ports.insert(port.container_port, host_port);
            mappings.push(json!({
                "hostPort": host_port,
                "containerPort": port.container_port,
                "protocol": port.protocol,
                "hostIP": port.host_ip,
            }));
        }
        let result = match self
            .add(&network, container, &netns, INTERFACE, &mappings)
            .await
        {
            Ok(result) => result,
            Err(error) => {
                let _ = command("ip", &["netns", "delete", &name]).await;
                return Err(error);
            }
        };
        let address = result["ips"]
            .as_array()
            .and_then(|ips| ips.first())
            .and_then(|ip| ip["address"].as_str())
            .unwrap_or_default()
            .to_owned();
        let attachment = Attachment {
            netns,
            endpoints: BTreeMap::from([(
                network.name.clone(),
                Endpoint {
                    interface: INTERFACE.into(),
                    address,
                    aliases: aliases.to_vec(),
                    port_mappings: mappings,
                    result,
                },
            )]),
            ports: host_ports,
        };
        self.save(container, &attachment)?;
        Ok(attachment)
    }

    /// Removes the container from its networks and deletes its namespace and record; nothing to
    /// do without one.
    ///
    /// # Errors
    ///
    /// A plugin or the namespace removal fails (the record stays for another attempt).
    pub async fn detach(&self, container: &str) -> Result<(), String> {
        let name = netns_name(container);
        let netns = format!("/run/netns/{name}");
        if let Some(attachment) = self.attachment(container)? {
            for (network, endpoint) in &attachment.endpoints {
                if let Some(network) = self.get(network)? {
                    self.delete(&network, container, &attachment.netns, endpoint)
                        .await?;
                }
            }
        }
        if Path::new(&netns).exists() {
            command("ip", &["netns", "delete", &name]).await?;
        }
        let path = self.attachment_path(container);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_fit_the_kernels_limits() {
        let bridge = bridge_name("opngw-t1-shop-production");
        assert!(bridge.len() <= 15, "{bridge}");
        assert_eq!(bridge, bridge_name("opngw-t1-shop-production"), "stable");
        assert_ne!(bridge, bridge_name("opngw-t1-shop-staging"));
        assert!(netns_name("opngw-web-0").starts_with("opngw-"));
    }

    #[test]
    fn networks_take_free_subnets_and_keep_them() {
        let root = std::env::temp_dir().join(format!("opngw-networks-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let networks = Networks {
            root: root.clone(),
            cni_bin: CNI_BIN.into(),
        };
        let pool = SubnetPool::parse("10.234.0.0/16").unwrap();
        let a = networks.ensure("a", pool).unwrap();
        let b = networks.ensure("b", pool).unwrap();
        assert_ne!(a.subnet, b.subnet);
        assert_eq!(
            networks.ensure("a", pool).unwrap(),
            a,
            "an existing network stays"
        );
        assert!(
            a.gateway.ends_with(".1") && a.subnet.ends_with(".0/24"),
            "{a:?}"
        );
        assert_eq!(networks.list().unwrap().len(), 2);
        assert!(networks.ensure("../x", pool).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn published_ports_follow_dockers_bindings() {
        use crate::engine::PortBinding;
        let bindings = BTreeMap::from([(
            "8080/tcp".to_owned(),
            vec![PortBinding {
                host_ip: "10.0.0.5".into(),
                host_port: String::new(),
            }],
        )]);
        let ports = published(&bindings).unwrap();
        assert_eq!(
            ports,
            [Published {
                container_port: 8080,
                protocol: "tcp".into(),
                host_ip: "10.0.0.5".into(),
                host_port: None,
            }]
        );
        let bad = BTreeMap::from([("x/tcp".to_owned(), vec![])]);
        assert!(published(&bad).is_err());
    }

    #[test]
    fn the_configuration_masquerades_and_maps_ports_without_the_firewall_plugin() {
        let network = Network {
            name: "env".into(),
            subnet: "10.234.3.0/24".into(),
            gateway: "10.234.3.1".into(),
            bridge: bridge_name("env"),
        };
        let list = conflist(&network, Path::new("/var/lib/opngw/ipam/env"));
        let kinds: Vec<&str> = list["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            ["bridge", "portmap"],
            "no CNI firewall plugin ahead of opngw-firewall"
        );
        assert_eq!(list["plugins"][0]["ipMasq"], true);
        assert_eq!(
            list["plugins"][0]["ipam"]["ranges"][0][0]["subnet"],
            "10.234.3.0/24"
        );
    }
}
