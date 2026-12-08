//! Minimal Docker Engine API client over the local Unix socket: only the calls the runner needs
//! (ADR-0053). Every object the runner creates carries the label `com.opngw.managed=true`, and the
//! runner only lists, changes and removes objects with that label (or the `io.opngw.` labels of
//! objects created before the project moved to opngw.com; listed labels are read under the new
//! names, so those keep running until they are replaced).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::{Value, json};

/// Prefix of every label the runner sets.
pub const PREFIX: &str = "com.opngw.";
/// Prefix of the labels of objects created before the move to opngw.com.
const LEGACY_PREFIX: &str = "io.opngw.";
pub const MANAGED: &str = "com.opngw.managed";
pub const WORKLOAD: &str = "com.opngw.workload";
pub const REPLICA: &str = "com.opngw.replica";
pub const FINGERPRINT: &str = "com.opngw.fingerprint";

/// Label filters for managed objects: current and legacy (Docker joins filters with AND, so each
/// is a query of its own).
fn managed_filters() -> [String; 2] {
    [PREFIX, LEGACY_PREFIX]
        .map(|prefix| encode(&json!({ "label": [format!("{prefix}managed=true")] }).to_string()))
}

/// Whether labels mark an object as managed by the runner.
pub fn is_managed(labels: &std::collections::HashMap<String, String>) -> bool {
    [PREFIX, LEGACY_PREFIX]
        .iter()
        .any(|prefix| labels.get(&format!("{prefix}managed")).map(String::as_str) == Some("true"))
}

/// Labels with legacy names read under the current ones.
fn current_labels(labels: BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut current = BTreeMap::new();
    for (key, value) in labels {
        match key.strip_prefix(LEGACY_PREFIX) {
            Some(rest) => {
                current.entry(format!("{PREFIX}{rest}")).or_insert(value);
            }
            None => {
                current.insert(key, value);
            }
        }
    }
    current
}

/// Longest a single API call may take (image pulls have their own limit).
const CALL: Duration = Duration::from_secs(60);
const PULL: Duration = Duration::from_mins(15);

/// Connection to the Docker Engine.
#[derive(Debug, Clone)]
pub struct Docker {
    socket: PathBuf,
}

/// A managed container as listed by the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub id: String,
    pub labels: BTreeMap<String, String>,
    /// `created`, `running`, `exited`, `restarting`, …
    pub state: String,
    /// Host port the container port is published on.
    pub published: Option<u16>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListedRaw {
    id: String,
    #[serde(default)]
    labels: Option<BTreeMap<String, String>>,
    #[serde(default)]
    state: String,
    #[serde(default)]
    ports: Vec<PortRaw>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PortRaw {
    #[serde(default)]
    public_port: Option<u16>,
}

fn encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

impl Docker {
    #[must_use]
    pub fn new(socket: &Path) -> Self {
        Self {
            socket: socket.to_owned(),
        }
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        headers: &[(&str, String)],
        limit: Duration,
    ) -> Result<(StatusCode, Bytes), String> {
        let exchange = async {
            let stream = tokio::net::UnixStream::connect(&self.socket)
                .await
                .map_err(|e| {
                    format!("cannot connect to Docker at {}: {e}", self.socket.display())
                })?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| format!("Docker handshake: {e}"))?;
            tokio::spawn(connection);
            let mut request = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "docker");
            for (name, value) in headers {
                request = request.header(*name, value);
            }
            let bytes = match body {
                Some(body) => {
                    request = request.header("content-type", "application/json");
                    Bytes::from(serde_json::to_vec(body).map_err(|e| e.to_string())?)
                }
                None => Bytes::new(),
            };
            let request = request
                .body(Full::new(bytes))
                .map_err(|e| format!("Docker request: {e}"))?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|e| format!("Docker API: {e}"))?;
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("Docker API: {e}"))?
                .to_bytes();
            Ok((status, body))
        };
        tokio::time::timeout(limit, exchange)
            .await
            .map_err(|_| format!("Docker API call {path} timed out"))?
    }

    /// Calls the API and fails on a status other than 2xx (or 304), with the engine's message.
    async fn expect(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Bytes, String> {
        let (status, bytes) = self.call(method, path, body, &[], CALL).await?;
        if status.is_success() || status == StatusCode::NOT_MODIFIED {
            Ok(bytes)
        } else {
            Err(engine_error(status, &bytes))
        }
    }

    /// Engine version, to check the connection.
    pub async fn version(&self) -> Result<String, String> {
        let bytes = self.expect(Method::GET, "/version", None).await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(value["Version"].as_str().unwrap_or("unknown").to_owned())
    }

    /// The OCI runtimes the Docker Engine knows (`runc`, `runsc`, …; opngw ADR-0169).
    pub async fn runtimes(&self) -> Result<Vec<String>, String> {
        let bytes = self.expect(Method::GET, "/info", None).await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(value["Runtimes"]
            .as_object()
            .map_or_default(|r| r.keys().cloned().collect()))
    }

    /// All managed containers, also stopped ones.
    pub async fn containers(&self) -> Result<Vec<Listed>, String> {
        let mut listed: Vec<Listed> = Vec::new();
        for filters in managed_filters() {
            let bytes = self
                .expect(
                    Method::GET,
                    &format!("/containers/json?all=1&filters={filters}"),
                    None,
                )
                .await?;
            let raw: Vec<ListedRaw> = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            for c in raw {
                if listed.iter().any(|l| l.id == c.id) {
                    continue;
                }
                listed.push(Listed {
                    id: c.id,
                    labels: current_labels(c.labels.unwrap_or_default()),
                    state: c.state,
                    published: c.ports.iter().find_map(|p| p.public_port),
                });
            }
        }
        Ok(listed)
    }

    /// Whether a container runs, and its exit code once it stopped.
    pub async fn status(&self, id: &str) -> Result<(bool, Option<i64>), String> {
        let bytes = self
            .expect(
                Method::GET,
                &format!("/containers/{}/json", encode(id)),
                None,
            )
            .await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok((
            value["State"]["Running"].as_bool().unwrap_or(false),
            value["State"]["ExitCode"].as_i64(),
        ))
    }

    /// Exit code of a stopped container.
    pub async fn exit_code(&self, id: &str) -> Result<Option<i64>, String> {
        let bytes = self
            .expect(
                Method::GET,
                &format!("/containers/{}/json", encode(id)),
                None,
            )
            .await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(value["State"]["ExitCode"].as_i64())
    }

    /// Whether the image is present locally.
    pub async fn has_image(&self, image: &str) -> Result<bool, String> {
        let (status, bytes) = self
            .call(
                Method::GET,
                &format!("/images/{}/json", encode(image)),
                None,
                &[],
                CALL,
            )
            .await?;
        match status {
            s if s.is_success() => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            s => Err(engine_error(s, &bytes)),
        }
    }

    /// The local image's id (`sha256:…`), `None` when it is not present.
    pub async fn image_id(&self, image: &str) -> Result<Option<String>, String> {
        let (status, bytes) = self
            .call(
                Method::GET,
                &format!("/images/{}/json", encode(image)),
                None,
                &[],
                CALL,
            )
            .await?;
        match status {
            s if s.is_success() => {
                let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                Ok(value["Id"].as_str().map(str::to_owned))
            }
            StatusCode::NOT_FOUND => Ok(None),
            s => Err(engine_error(s, &bytes)),
        }
    }

    /// Pulls an image by digest; `auth` is the registry login, if any.
    pub async fn pull(&self, image: &str, auth: Option<&Value>) -> Result<(), String> {
        let headers: Vec<(&str, String)> = auth
            .map(|auth| ("x-registry-auth", URL_SAFE.encode(auth.to_string())))
            .into_iter()
            .collect();
        let (status, bytes) = self
            .call(
                Method::POST,
                &format!("/images/create?fromImage={}", encode(image)),
                None,
                &headers,
                PULL,
            )
            .await?;
        if !status.is_success() {
            return Err(engine_error(status, &bytes));
        }
        // The engine streams progress as JSON lines; a failure arrives as a line with "error".
        for line in bytes.split(|b| *b == b'\n') {
            if let Ok(value) = serde_json::from_slice::<Value>(line)
                && let Some(error) = value["error"].as_str()
            {
                return Err(format!("pull {image}: {error}"));
            }
        }
        Ok(())
    }

    /// Creates a bridge network unless it exists.
    /// Creates a managed network with a free `/24` of `pool` (no-op if it exists).
    pub async fn ensure_network(&self, name: &str, pool: &SubnetPool) -> Result<(), String> {
        let (status, bytes) = self
            .call(
                Method::GET,
                &format!("/networks/{}", encode(name)),
                None,
                &[],
                CALL,
            )
            .await?;
        if status.is_success() {
            return Ok(());
        }
        if status != StatusCode::NOT_FOUND {
            return Err(engine_error(status, &bytes));
        }
        let mut used = self.subnets().await?;
        // Another network may take a subnet between listing and creating; try the next one.
        for _ in 0..8 {
            let subnet = pool
                .free(&used)
                .ok_or("the address pool of application networks is used up")?;
            let body = json!({
                "Name": name,
                "Driver": "bridge",
                "CheckDuplicate": true,
                "Labels": { MANAGED: "true" },
                "IPAM": { "Config": [{ "Subnet": subnet }] },
            });
            match self
                .expect(Method::POST, "/networks/create", Some(&body))
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) if error.contains("overlap") => used.push(subnet),
                Err(error) => return Err(error),
            }
        }
        Err("no free subnet for the application network".to_owned())
    }

    /// Subnets of all networks on the host.
    async fn subnets(&self) -> Result<Vec<String>, String> {
        let bytes = self.expect(Method::GET, "/networks", None).await?;
        let networks: Vec<Value> = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(networks
            .iter()
            .flat_map(|n| n["IPAM"]["Config"].as_array().cloned().unwrap_or_default())
            .filter_map(|c| c["Subnet"].as_str().map(str::to_owned))
            .collect())
    }

    /// Names of the managed networks.
    pub async fn networks(&self) -> Result<Vec<String>, String> {
        let mut names: Vec<String> = Vec::new();
        for filters in managed_filters() {
            let bytes = self
                .expect(Method::GET, &format!("/networks?filters={filters}"), None)
                .await?;
            let value: Vec<Value> = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            for name in value.iter().filter_map(|n| n["Name"].as_str()) {
                if !names.iter().any(|n| n == name) {
                    names.push(name.to_owned());
                }
            }
        }
        Ok(names)
    }

    /// Connects a container to a network with these aliases (ADR-0083: the bindings proxy);
    /// a container that is attached already keeps its endpoint.
    pub async fn connect(
        &self,
        network: &str,
        container: &str,
        aliases: &[String],
    ) -> Result<(), String> {
        let body = json!({ "Container": container, "EndpointConfig": { "Aliases": aliases } });
        let (status, bytes) = self
            .call(
                Method::POST,
                &format!("/networks/{}/connect", encode(network)),
                Some(&body),
                &[],
                CALL,
            )
            .await?;
        if status.is_success() || String::from_utf8_lossy(&bytes).contains("already exists") {
            Ok(())
        } else {
            Err(engine_error(status, &bytes))
        }
    }

    /// Connects a container to a network at a fixed IPv4 address (opngw ADR-0118: the internal
    /// DNS resolver); a container that is attached already keeps its endpoint.
    pub async fn connect_at(
        &self,
        network: &str,
        container: &str,
        address: std::net::Ipv4Addr,
    ) -> Result<(), String> {
        let body = json!({
            "Container": container,
            "EndpointConfig": { "IPAMConfig": { "IPv4Address": address.to_string() } },
        });
        let (status, bytes) = self
            .call(
                Method::POST,
                &format!("/networks/{}/connect", encode(network)),
                Some(&body),
                &[],
                CALL,
            )
            .await?;
        if status.is_success() || String::from_utf8_lossy(&bytes).contains("already exists") {
            Ok(())
        } else {
            Err(engine_error(status, &bytes))
        }
    }

    /// A network as the engine describes it (`IPAM`, `Containers`).
    pub async fn network(&self, name: &str) -> Result<Value, String> {
        let bytes = self
            .expect(Method::GET, &format!("/networks/{}", encode(name)), None)
            .await?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    }

    /// Disconnects a container from a network (no-op if it is not attached).
    pub async fn disconnect(&self, network: &str, container: &str) -> Result<(), String> {
        let body = json!({ "Container": container, "Force": true });
        let (status, bytes) = self
            .call(
                Method::POST,
                &format!("/networks/{}/disconnect", encode(network)),
                Some(&body),
                &[],
                CALL,
            )
            .await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(engine_error(status, &bytes))
        }
    }

    /// The networks a container is attached to: name → (its address with the prefix length,
    /// e.g. `10.234.3.2/24`, and its aliases there).
    pub async fn attachments(
        &self,
        container: &str,
    ) -> Result<std::collections::BTreeMap<String, (String, Vec<String>)>, String> {
        let bytes = self
            .expect(
                Method::GET,
                &format!("/containers/{}/json", encode(container)),
                None,
            )
            .await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        let mut out = std::collections::BTreeMap::new();
        if let Some(networks) = value["NetworkSettings"]["Networks"].as_object() {
            for (name, endpoint) in networks {
                let address = format!(
                    "{}/{}",
                    endpoint["IPAddress"].as_str().unwrap_or_default(),
                    endpoint["IPPrefixLen"].as_u64().unwrap_or(32)
                );
                let aliases = endpoint["Aliases"].as_array().map_or_else(Vec::new, |a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                });
                out.insert(name.clone(), (address, aliases));
            }
        }
        Ok(out)
    }

    pub async fn remove_network(&self, name: &str) -> Result<(), String> {
        self.expect(Method::DELETE, &format!("/networks/{}", encode(name)), None)
            .await
            .map(drop)
    }

    /// Names of the managed volumes (current and legacy label).
    pub async fn volumes(&self) -> Result<std::collections::BTreeSet<String>, String> {
        let mut names = std::collections::BTreeSet::new();
        for filters in managed_filters() {
            let bytes = self
                .expect(Method::GET, &format!("/volumes?filters={filters}"), None)
                .await?;
            let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            for volume in value["Volumes"].as_array().into_iter().flatten() {
                if let Some(name) = volume["Name"].as_str() {
                    names.insert(name.to_owned());
                }
            }
        }
        Ok(names)
    }

    /// The space each managed volume uses (`GET /system/df`; the engine walks every volume, so
    /// with a long time limit); volumes the engine has not measured are left out.
    pub async fn volume_usage(&self) -> Result<std::collections::BTreeMap<String, u64>, String> {
        let managed = self.volumes().await?;
        let (status, bytes) = self
            .call(
                Method::GET,
                "/system/df?type=volume",
                None,
                &[],
                std::time::Duration::from_secs(300),
            )
            .await?;
        if !status.is_success() {
            return Err(engine_error(status, &bytes));
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(value["Volumes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| {
                let name = v["Name"].as_str()?;
                let size = v["UsageData"]["Size"].as_i64()?;
                (managed.contains(name) && size >= 0)
                    .then(|| (name.to_owned(), u64::try_from(size).unwrap_or_default()))
            })
            .collect())
    }

    /// Removes a volume; one that is gone already counts as removed. Docker refuses a volume a
    /// container still uses (opngw ADR-0120 addendum: only retired volumes are removed).
    pub async fn remove_volume(&self, name: &str) -> Result<(), String> {
        let (status, bytes) = self
            .call(
                Method::DELETE,
                &format!("/volumes/{}", encode(name)),
                None,
                &[],
                CALL,
            )
            .await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(engine_error(status, &bytes))
        }
    }

    /// Creates a managed volume (no-op if it exists). The runner removes only volumes the control
    /// plane retired (opngw ADR-0120 addendum).
    pub async fn ensure_volume(&self, name: &str) -> Result<(), String> {
        let body = json!({ "Name": name, "Labels": { MANAGED: "true" } });
        self.expect(Method::POST, "/volumes/create", Some(&body))
            .await
            .map(drop)
    }

    /// Creates a container and returns its id.
    pub async fn create(&self, name: &str, config: &Value) -> Result<String, String> {
        let bytes = self
            .expect(
                Method::POST,
                &format!("/containers/create?name={}", encode(name)),
                Some(config),
            )
            .await?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        value["Id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| "Docker returned no container id".into())
    }

    pub async fn start(&self, id: &str) -> Result<(), String> {
        self.expect(
            Method::POST,
            &format!("/containers/{}/start", encode(id)),
            None,
        )
        .await
        .map(drop)
    }

    /// Stops (SIGTERM, 20 s grace) and removes a container; its volumes stay.
    pub async fn remove(&self, id: &str) -> Result<(), String> {
        let (status, bytes) = self
            .call(
                Method::POST,
                &format!("/containers/{}/stop?t=20", encode(id)),
                None,
                &[],
                CALL,
            )
            .await?;
        if !(status.is_success()
            || status == StatusCode::NOT_MODIFIED
            || status == StatusCode::NOT_FOUND)
        {
            return Err(engine_error(status, &bytes));
        }
        let (status, bytes) = self
            .call(
                Method::DELETE,
                &format!("/containers/{}?force=1", encode(id)),
                None,
                &[],
                CALL,
            )
            .await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(engine_error(status, &bytes))
        }
    }
}

impl Docker {
    /// The last `tail` lines of a container's output with timestamps.
    pub async fn logs(&self, id: &str, tail: u32) -> Result<Vec<LogEntry>, String> {
        let bytes = self
            .expect(
                Method::GET,
                &format!(
                    "/containers/{}/logs?stdout=1&stderr=1&timestamps=1&tail={tail}",
                    encode(id)
                ),
                None,
            )
            .await?;
        Ok(parse_logs(&bytes))
    }
}

/// A line of a container's output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    /// `stdout` or `stderr`.
    pub stream: &'static str,
    /// RFC 3339 time from Docker.
    pub time: String,
    pub text: String,
}

/// Splits Docker's multiplexed log stream (containers without a TTY): frames with an 8-byte
/// header (stream, 3 zero bytes, big-endian length), each line starting with a timestamp.
#[must_use]
pub fn parse_logs(mut bytes: &[u8]) -> Vec<LogEntry> {
    let mut entries = Vec::new();
    while bytes.len() >= 8 {
        let stream = match bytes[0] {
            2 => "stderr",
            _ => "stdout",
        };
        let size = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
        let end = (8 + size).min(bytes.len());
        let payload = String::from_utf8_lossy(&bytes[8..end]);
        for line in payload.lines() {
            let (time, text) = line.split_once(' ').unwrap_or(("", line));
            entries.push(LogEntry {
                stream,
                time: time.to_owned(),
                text: text.chars().take(8192).collect(),
            });
        }
        bytes = &bytes[end..];
    }
    entries
}

fn engine_error(status: StatusCode, body: &[u8]) -> String {
    let message = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| v["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| String::from_utf8_lossy(body).chars().take(200).collect());
    format!("Docker API {status}: {message}")
}

/// HTTP GET against a published port; `Ok` for a 2xx or 3xx answer. With `tls`, over TLS with
/// that configuration and server name: a component with `mtls` (opngw ADR-0162 §3), checked with
/// its own identity.
pub async fn probe(
    address: &str,
    path: &str,
    timeout: Duration,
    tls: Option<(
        std::sync::Arc<rustls::ClientConfig>,
        rustls_pki_types::ServerName<'static>,
    )>,
) -> Result<(), String> {
    let exchange = async {
        let stream = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|e| e.to_string())?;
        match tls {
            Some((config, name)) => {
                let stream = tokio_rustls::TlsConnector::from(config)
                    .connect(name, stream)
                    .await
                    .map_err(|e| format!("TLS: {e}"))?;
                get(stream, address, path).await
            }
            None => get(stream, address, path).await,
        }
    };
    tokio::time::timeout(timeout, exchange)
        .await
        .map_err(|_| "timed out".to_owned())?
}

async fn get<S>(stream: S, address: &str, path: &str) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    {
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| e.to_string())?;
        tokio::spawn(connection);
        let request = Request::builder()
            .method(Method::GET)
            .uri(path)
            .header("host", address)
            .header("user-agent", "opngw-runner")
            .body(Full::new(Bytes::new()))
            .map_err(|e| e.to_string())?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| e.to_string())?;
        let status = response.status();
        if status.is_success() || status.is_redirection() {
            Ok(())
        } else {
            Err(format!("status {}", status.as_u16()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn application_networks_take_free_subnets_of_the_pool() {
        let pool = SubnetPool::parse("10.234.0.0/16").unwrap();
        assert_eq!(pool.free(&[]).as_deref(), Some("10.234.0.0/24"));
        let used = [
            "10.234.0.0/24".to_owned(),
            "172.17.0.0/16".to_owned(),
            "fd00::/64".to_owned(),
        ];
        assert_eq!(pool.free(&used).as_deref(), Some("10.234.1.0/24"));
        // A larger network overlapping the pool takes all of its /24s.
        assert_eq!(
            pool.free(&["10.234.0.0/23".to_owned()]).as_deref(),
            Some("10.234.2.0/24")
        );
        let small = SubnetPool::parse("10.9.9.0/24").unwrap();
        assert_eq!(small.free(&["10.9.9.0/24".to_owned()]), None);
        assert!(SubnetPool::parse("10.0.0.0/25").is_err());
        assert!(SubnetPool::parse("nonsense").is_err());
    }

    #[test]
    fn legacy_labels_are_read_under_current_names() {
        let labels = current_labels(BTreeMap::from([
            ("io.opngw.managed".to_owned(), "true".to_owned()),
            ("io.opngw.workload".to_owned(), "old".to_owned()),
            ("com.opngw.workload".to_owned(), "new".to_owned()),
            ("other".to_owned(), "x".to_owned()),
        ]));
        assert_eq!(labels.get(MANAGED).map(String::as_str), Some("true"));
        assert_eq!(labels.get(WORKLOAD).map(String::as_str), Some("new"));
        assert_eq!(labels.get("other").map(String::as_str), Some("x"));
        assert!(!labels.keys().any(|k| k.starts_with(LEGACY_PREFIX)));
        let legacy =
            std::collections::HashMap::from([("io.opngw.managed".to_owned(), "true".to_owned())]);
        assert!(is_managed(&legacy));
        assert!(!is_managed(&std::collections::HashMap::new()));
    }

    fn frame(stream: u8, text: &str) -> Vec<u8> {
        let mut frame = vec![stream, 0, 0, 0];
        frame.extend_from_slice(&u32::try_from(text.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(text.as_bytes());
        frame
    }

    #[test]
    fn parses_multiplexed_logs() {
        let mut bytes = frame(1, "2026-12-01T02:00:00.1Z listening on :8080\n");
        bytes.extend(frame(
            2,
            "2026-12-01T02:00:01.2Z warn: slow query\n2026-12-01T02:00:01.3Z second\n",
        ));
        let entries = parse_logs(&bytes);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].stream, "stdout");
        assert_eq!(entries[0].time, "2026-12-01T02:00:00.1Z");
        assert_eq!(entries[0].text, "listening on :8080");
        assert_eq!(entries[1].stream, "stderr");
        assert_eq!(entries[2].text, "second");
        // A cut-off frame is read as far as it goes.
        assert_eq!(parse_logs(&bytes[..12]).len(), 1);
    }
}

/// The address pool application networks take a `/24` from (ADR-0072).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubnetPool {
    base: std::net::Ipv4Addr,
    prefix: u8,
}

impl SubnetPool {
    /// `a.b.c.d/n` with `n` between 8 and 24.
    ///
    /// # Errors
    ///
    /// Not an IPv4 network of that size.
    pub fn parse(text: &str) -> Result<Self, String> {
        let (address, prefix) = text
            .split_once('/')
            .ok_or_else(|| format!("{text}: expected a.b.c.d/n"))?;
        let base: std::net::Ipv4Addr = address
            .parse()
            .map_err(|_| format!("{text}: not an IPv4 address"))?;
        let prefix: u8 = prefix
            .parse()
            .ok()
            .filter(|p| (8..=24).contains(p))
            .ok_or_else(|| format!("{text}: the prefix is between /8 and /24"))?;
        let mask = u32::MAX << (32 - prefix);
        Ok(Self {
            base: std::net::Ipv4Addr::from(u32::from(base) & mask),
            prefix,
        })
    }

    /// The first `/24` of the pool that `used` (subnets in `a.b.c.d/n` form) does not overlap.
    #[must_use]
    pub fn free(self, used: &[String]) -> Option<String> {
        let taken: Vec<(u32, u32)> = used.iter().filter_map(|s| Self::parse_any(s)).collect();
        (0..1u32 << (24 - self.prefix))
            .map(|i| u32::from(self.base) + (i << 8))
            .find(|start| {
                let end = start + 255;
                !taken.iter().any(|(s, e)| *s <= end && *start <= *e)
            })
            .map(|start| format!("{}/24", std::net::Ipv4Addr::from(start)))
    }

    /// First and last address of any IPv4 subnet (IPv6 ones are ignored).
    fn parse_any(text: &str) -> Option<(u32, u32)> {
        let (address, prefix) = text.split_once('/')?;
        let address: std::net::Ipv4Addr = address.parse().ok()?;
        let prefix: u32 = prefix.parse().ok().filter(|p| *p <= 32)?;
        let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
        let start = u32::from(address) & mask;
        Some((start, start | !mask))
    }
}

/// Standard output kept in memory, with a limit.
pub(crate) struct Bounded(pub(crate) Vec<u8>);

impl std::io::Write for Bounded {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.0.len() + data.len() > 96 * 1024 * 1024 {
            return Err(std::io::Error::other("the command printed too much"));
        }
        self.0.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Longest time of one command run in a container (base backups of large databases).
pub(crate) const EXEC: Duration = Duration::from_hours(6);
/// Most bytes of a command's standard error kept for the message.
pub(crate) const MAX_STDERR: usize = 16 * 1024;

/// Writes the frames of Docker's multiplexed stream: standard output to `out`, standard error
/// (shortened) to `err`. Returns the unparsed rest of `buffer`.
fn demultiplex(
    buffer: &mut Vec<u8>,
    out: &mut dyn std::io::Write,
    err: &mut Vec<u8>,
) -> std::io::Result<()> {
    let mut at = 0;
    while buffer.len() >= at + 8 {
        let size = u32::from_be_bytes([
            buffer[at + 4],
            buffer[at + 5],
            buffer[at + 6],
            buffer[at + 7],
        ]) as usize;
        if buffer.len() < at + 8 + size {
            break;
        }
        let payload = &buffer[at + 8..at + 8 + size];
        if buffer[at] == 2 {
            let room = MAX_STDERR.saturating_sub(err.len());
            err.extend_from_slice(&payload[..payload.len().min(room)]);
        } else {
            out.write_all(payload)?;
        }
        at += 8 + size;
    }
    buffer.drain(..at);
    Ok(())
}

impl Docker {
    /// Runs a command in a running container as `user` and writes its standard output to `out`
    /// as it arrives (large outputs never sit in memory). Fails with the standard error unless the
    /// command exits with 0.
    pub async fn exec(
        &self,
        id: &str,
        user: &str,
        command: &[&str],
        out: &mut (dyn std::io::Write + Send),
    ) -> Result<(), String> {
        let created = self
            .expect(
                Method::POST,
                &format!("/containers/{}/exec", encode(id)),
                Some(&json!({
                    "Cmd": command,
                    "User": user,
                    "AttachStdout": true,
                    "AttachStderr": true,
                })),
            )
            .await?;
        let exec: Value = serde_json::from_slice(&created).map_err(|e| e.to_string())?;
        let exec_id = exec["Id"]
            .as_str()
            .ok_or("Docker created no exec")?
            .to_owned();
        let mut err = Vec::new();
        let streamed = async {
            let stream = tokio::net::UnixStream::connect(&self.socket)
                .await
                .map_err(|e| format!("cannot connect to Docker: {e}"))?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| format!("Docker handshake: {e}"))?;
            tokio::spawn(connection);
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("/exec/{}/start", encode(&exec_id)))
                .header("host", "docker")
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from_static(
                    br#"{"Detach":false,"Tty":false}"#,
                )))
                .map_err(|e| e.to_string())?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|e| format!("Docker API: {e}"))?;
            if !response.status().is_success() {
                return Err(format!("Docker API {}", response.status()));
            }
            let mut body = response.into_body();
            let mut buffer = Vec::new();
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|e| format!("Docker API: {e}"))?;
                if let Some(data) = frame.data_ref() {
                    buffer.extend_from_slice(data);
                    demultiplex(&mut buffer, out, &mut err).map_err(|e| e.to_string())?;
                }
            }
            Ok::<(), String>(())
        };
        tokio::time::timeout(EXEC, streamed)
            .await
            .map_err(|_| "the command did not finish in time".to_owned())??;
        let inspected = self
            .expect(
                Method::GET,
                &format!("/exec/{}/json", encode(&exec_id)),
                None,
            )
            .await?;
        let inspected: Value = serde_json::from_slice(&inspected).map_err(|e| e.to_string())?;
        match inspected["ExitCode"].as_i64() {
            Some(0) => Ok(()),
            code => Err(format!(
                "{} exited with {}: {}",
                command.first().unwrap_or(&""),
                code.map_or_else(|| "?".to_owned(), |c| c.to_string()),
                String::from_utf8_lossy(&err).trim()
            )),
        }
    }

    /// Like [`Docker::exec`], with the standard output in memory, at most 96 MiB (the
    /// container may be controlled by a tenant).
    pub async fn exec_output(
        &self,
        id: &str,
        user: &str,
        command: &[&str],
    ) -> Result<Vec<u8>, String> {
        let mut out = Bounded(Vec::new());
        self.exec(id, user, command, &mut out).await?;
        Ok(out.0)
    }
}

#[cfg(test)]
mod exec_tests {
    use super::*;

    #[test]
    fn multiplexed_streams_are_split_across_chunks() {
        let frame = |stream: u8, data: &[u8]| {
            let mut f = vec![stream, 0, 0, 0];
            f.extend_from_slice(&u32::try_from(data.len()).unwrap_or(0).to_be_bytes());
            f.extend_from_slice(data);
            f
        };
        let mut all = frame(1, b"hello ");
        all.extend(frame(2, b"warning"));
        all.extend(frame(1, b"world"));
        let (mut out, mut err, mut buffer) = (Vec::new(), Vec::new(), Vec::new());
        for chunk in all.chunks(5) {
            buffer.extend_from_slice(chunk);
            demultiplex(&mut buffer, &mut out, &mut err).unwrap_or(());
        }
        assert_eq!(out, b"hello world");
        assert_eq!(err, b"warning");
        assert_eq!(buffer.len(), 0);
    }
}

impl Docker {
    /// Copies a tar archive (a file on disk, streamed) into a container below `path`
    /// (`PUT /containers/{id}/archive`); the container may be created but not started.
    pub async fn put_archive(&self, id: &str, path: &str, archive: &Path) -> Result<(), String> {
        use tokio::io::AsyncReadExt;

        let mut file = tokio::fs::File::open(archive)
            .await
            .map_err(|e| format!("{}: {e}", archive.display()))?;
        let (tx, rx) =
            tokio::sync::mpsc::channel::<Result<hyper::body::Frame<Bytes>, std::io::Error>>(4);
        tokio::spawn(async move {
            loop {
                let mut chunk = vec![0u8; 1024 * 1024];
                match file.read(&mut chunk).await {
                    Ok(0) => break,
                    Ok(n) => {
                        chunk.truncate(n);
                        if tx
                            .send(Ok(hyper::body::Frame::data(Bytes::from(chunk))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                }
            }
        });
        let body = http_body_util::StreamBody::new(tokio_stream::wrappers::ReceiverStream::new(rx));
        let upload = async {
            let stream = tokio::net::UnixStream::connect(&self.socket)
                .await
                .map_err(|e| format!("cannot connect to Docker: {e}"))?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| format!("Docker handshake: {e}"))?;
            tokio::spawn(connection);
            let request = Request::builder()
                .method(Method::PUT)
                .uri(format!(
                    "/containers/{}/archive?path={}",
                    encode(id),
                    encode(path)
                ))
                .header("host", "docker")
                .header("content-type", "application/x-tar")
                .body(body)
                .map_err(|e| e.to_string())?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|e| format!("Docker API: {e}"))?;
            let status = response.status();
            let bytes = response
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("Docker API: {e}"))?
                .to_bytes();
            if status.is_success() {
                Ok(())
            } else {
                Err(engine_error(status, &bytes))
            }
        };
        tokio::time::timeout(EXEC, upload)
            .await
            .map_err(|_| "copying into the container timed out".to_owned())?
    }
}

/// A container of an isolate host (opngw ADR-0086) with its published ports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostContainer {
    pub id: String,
    pub labels: BTreeMap<String, String>,
    pub state: String,
    /// Container port → host port.
    pub ports: BTreeMap<u16, u16>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct HostRaw {
    id: String,
    #[serde(default)]
    labels: Option<BTreeMap<String, String>>,
    #[serde(default)]
    state: String,
    #[serde(default)]
    ports: Vec<HostPortRaw>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct HostPortRaw {
    private_port: u16,
    #[serde(default)]
    public_port: Option<u16>,
}

impl Docker {
    /// Containers that carry `label=true`, also stopped ones, with their published ports.
    pub async fn labeled(&self, label: &str) -> Result<Vec<HostContainer>, String> {
        let filters = encode(&json!({ "label": [format!("{label}=true")] }).to_string());
        let bytes = self
            .expect(
                Method::GET,
                &format!("/containers/json?all=1&filters={filters}"),
                None,
            )
            .await?;
        let raw: Vec<HostRaw> = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(raw
            .into_iter()
            .map(|c| HostContainer {
                id: c.id,
                labels: c.labels.unwrap_or_default(),
                state: c.state,
                ports: c
                    .ports
                    .iter()
                    .filter_map(|p| Some((p.private_port, p.public_port?)))
                    .collect(),
            })
            .collect())
    }

    /// Wakes `wake` whenever a container labelled `label` stops (Docker's `die` and `oom`
    /// events). Streams the events and reconnects after an error; runs until dropped.
    pub async fn watch_stops(&self, label: &str, wake: &tokio::sync::Notify) {
        let filters = json!({
            "type": ["container"],
            "event": ["die", "oom"],
            "label": [label],
        })
        .to_string();
        loop {
            if let Err(error) = self.stream_events(&filters, wake).await {
                tracing::debug!(%error, "Docker events ended; reconnecting");
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    async fn stream_events(&self, filters: &str, wake: &tokio::sync::Notify) -> Result<(), String> {
        let stream = tokio::net::UnixStream::connect(&self.socket)
            .await
            .map_err(|e| format!("cannot connect to Docker: {e}"))?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| format!("Docker handshake: {e}"))?;
        tokio::spawn(connection);
        let request = Request::builder()
            .method(Method::GET)
            .uri(format!("/events?filters={}", encode(filters)))
            .header("host", "docker")
            .body(Full::new(Bytes::new()))
            .map_err(|e| e.to_string())?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| format!("Docker API: {e}"))?;
        if !response.status().is_success() {
            return Err(format!("Docker API {}", response.status()));
        }
        let mut body = response.into_body();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|e| format!("Docker API: {e}"))?;
            if frame.data_ref().is_some_and(|d| !d.is_empty()) {
                wake.notify_one();
            }
        }
        Ok(())
    }

    /// Sends a signal (its number) to a container's main process.
    pub async fn signal(&self, id: &str, signal: u8) -> Result<(), String> {
        self.expect(
            Method::POST,
            &format!("/containers/{}/kill?signal={signal}", encode(id)),
            None,
        )
        .await
        .map(drop)
    }

    /// Removes a container at once (SIGKILL), e.g. a process that no longer answers.
    pub async fn kill_remove(&self, id: &str) -> Result<(), String> {
        let (status, bytes) = self
            .call(
                Method::DELETE,
                &format!("/containers/{}?force=1", encode(id)),
                None,
                &[],
                CALL,
            )
            .await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(engine_error(status, &bytes))
        }
    }

    /// A container's configuration and state (`GET /containers/{id}/json`).
    pub async fn inspect(&self, id: &str) -> Result<Value, String> {
        let bytes = self
            .expect(
                Method::GET,
                &format!("/containers/{}/json", encode(id)),
                None,
            )
            .await?;
        serde_json::from_slice(&bytes).map_err(|e| e.to_string())
    }

    /// A tar archive of `path` in a container streamed into the file `dest` (replaced), failing
    /// once it passes `max` bytes: memory stays bounded however large the archive is.
    pub async fn get_archive_to(
        &self,
        id: &str,
        path: &str,
        dest: &Path,
        max: u64,
    ) -> Result<(), String> {
        use tokio::io::AsyncWriteExt;
        let uri = format!("/containers/{}/archive?path={}", encode(id), encode(path));
        let exchange = async {
            let stream = tokio::net::UnixStream::connect(&self.socket)
                .await
                .map_err(|e| {
                    format!("cannot connect to Docker at {}: {e}", self.socket.display())
                })?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| format!("Docker handshake: {e}"))?;
            tokio::spawn(connection);
            let request = Request::builder()
                .method(Method::GET)
                .uri(&uri)
                .header("host", "docker")
                .body(Full::new(Bytes::new()))
                .map_err(|e| format!("Docker request: {e}"))?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|e| format!("Docker API: {e}"))?;
            let status = response.status();
            let mut body = response.into_body();
            if !status.is_success() {
                let bytes = body
                    .collect()
                    .await
                    .map_err(|e| format!("Docker API: {e}"))?
                    .to_bytes();
                return Err(engine_error(status, &bytes));
            }
            let mut file = tokio::io::BufWriter::new(
                tokio::fs::File::create(dest)
                    .await
                    .map_err(|e| format!("{}: {e}", dest.display()))?,
            );
            let mut written = 0u64;
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|e| format!("Docker API: {e}"))?;
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                written += data.len() as u64;
                if written > max {
                    return Err(format!(
                        "too_large: {path} is larger than {} MiB",
                        max >> 20
                    ));
                }
                file.write_all(&data)
                    .await
                    .map_err(|e| format!("{}: {e}", dest.display()))?;
            }
            file.flush()
                .await
                .map_err(|e| format!("{}: {e}", dest.display()))?;
            Ok(())
        };
        let result = tokio::time::timeout(PULL, exchange)
            .await
            .map_err(|_| format!("Docker API call {uri} timed out"))
            .and_then(|r| r);
        if result.is_err() {
            let _ = tokio::fs::remove_file(dest).await;
        }
        result
    }

    /// An internal bridge (no route out, no traffic between its containers), recreated when it
    /// exists without `Internal` (no container may be attached then); answers the host's address
    /// on it (the gateway), which its containers reach. Labelled `label` and not managed, so the
    /// reconcile loop never removes it.
    pub async fn ensure_internal_network(
        &self,
        name: &str,
        label: &str,
    ) -> Result<std::net::IpAddr, String> {
        let path = format!("/networks/{}", encode(name));
        let (status, bytes) = self.call(Method::GET, &path, None, &[], CALL).await?;
        let mut network: Value = if status.is_success() {
            serde_json::from_slice(&bytes).map_err(|e| e.to_string())?
        } else if status == StatusCode::NOT_FOUND {
            Value::Null
        } else {
            return Err(engine_error(status, &bytes));
        };
        if !network.is_null()
            && (network["Internal"] != json!(true) || network["Labels"][label] != json!("true"))
        {
            // Another caller may have removed it already.
            let _ = self.remove_network(name).await;
            network = Value::Null;
        }
        if network.is_null() {
            let body = json!({
                "Name": name,
                "Driver": "bridge",
                "Internal": true,
                "CheckDuplicate": true,
                "Labels": { label: "true" },
                "Options": { "com.docker.network.bridge.enable_icc": "false" },
            });
            // A conflict means another caller created it meanwhile.
            let (status, bytes) = self
                .call(Method::POST, "/networks/create", Some(&body), &[], CALL)
                .await?;
            if !status.is_success() && status != StatusCode::CONFLICT {
                return Err(engine_error(status, &bytes));
            }
            let bytes = self.expect(Method::GET, &path, None).await?;
            network = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        }
        network["IPAM"]["Config"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|c| c["Gateway"].as_str())
            .find_map(|g| g.parse::<std::net::Ipv4Addr>().ok())
            .map(std::net::IpAddr::V4)
            .ok_or_else(|| format!("network {name} has no IPv4 gateway"))
    }

    /// Creates a bridge network without traffic between its containers unless it exists; its
    /// containers reach the outside world only.
    pub async fn ensure_isolated_network(&self, name: &str) -> Result<(), String> {
        let (status, bytes) = self
            .call(
                Method::GET,
                &format!("/networks/{}", encode(name)),
                None,
                &[],
                CALL,
            )
            .await?;
        if status.is_success() {
            return Ok(());
        }
        if status != StatusCode::NOT_FOUND {
            return Err(engine_error(status, &bytes));
        }
        let body = json!({
            "Name": name,
            "Driver": "bridge",
            "CheckDuplicate": true,
            "Labels": { MANAGED: "true" },
            "Options": { "com.docker.network.bridge.enable_icc": "false" },
        });
        self.expect(Method::POST, "/networks/create", Some(&body))
            .await
            .map(drop)
    }
}
