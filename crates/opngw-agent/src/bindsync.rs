//! The runner's side of the shared bindings proxy (opngw ADR-0083): takes the binding set of its
//! environments from the control plane (`Bindings`), connects the proxy's container to every
//! environment network with the bindings' names as aliases, and writes the file the proxy reads.
//!
//! The calls go by path; a control plane without `Bindings` (an older version or no
//! `[hosting.bindings]`) is asked again later.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{RwLock, watch};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::bindings::{Binding as ProxyBinding, Config, Environment, RPC_HOST};
use crate::engine::Engine;
use crate::run::authorized;

pub use opngw_proto::runner::{BindingEnvironment, BindingSet, BindingsRequest};

const BINDINGS: &str = "/opngw.runner.v1.Runner/Bindings";
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
/// Attachments are checked this often (new networks, a recreated proxy container).
const TICK: Duration = Duration::from_secs(10);
/// The proxy's configuration file in the shared directory.
pub const CONFIG_FILE: &str = "bindings.json";

/// Where the proxy runs on this host.
#[derive(Debug, Clone)]
pub struct Proxy {
    /// Name of the proxy's container.
    pub container: String,
    /// Directory shared with the proxy (its configuration file).
    pub dir: PathBuf,
}

/// What the bindings sync shares with the reconcile loop.
#[derive(Debug)]
pub struct Shared {
    /// Docker networks of the environments in the binding set: the runner keeps them while an
    /// environment sleeps (opngw ADR-0085).
    pub bound: watch::Sender<BTreeSet<String>>,
    /// The runner created networks: attach the proxy now instead of at the next pass.
    pub networks_created: Arc<tokio::sync::Notify>,
}

/// Docker networks of the set's environments.
fn bound_networks(set: &BindingSet) -> BTreeSet<String> {
    set.environments
        .iter()
        .map(|e| format!("opngw-{}", e.network))
        .collect()
}

/// Keeps the binding set current and the proxy attached; runs until the process ends.
pub async fn run(
    channel: Channel,
    token: Arc<RwLock<String>>,
    docker: Engine,
    proxy: Proxy,
    shared: Shared,
) {
    let (sets, current) = watch::channel::<Option<Arc<BindingSet>>>(None);
    tokio::spawn(attach(docker, proxy, current, shared.networks_created));
    let mut backoff = Duration::from_secs(1);
    loop {
        let Ok(request) = authorized(BindingsRequest {}, &token.read().await) else {
            return;
        };
        let mut client = tonic::client::Grpc::new(channel.clone());
        let opened = match client.ready().await {
            Ok(()) => {
                client
                    .server_streaming(
                        request,
                        PathAndQuery::from_static(BINDINGS),
                        tonic_prost::ProstCodec::<BindingsRequest, BindingSet>::default(),
                    )
                    .await
            }
            Err(error) => Err(tonic::Status::unavailable(error.to_string())),
        };
        match opened {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                while let Ok(Some(set)) = stream.message().await {
                    tracing::info!(
                        environments = set.environments.len(),
                        "binding set received"
                    );
                    shared.bound.send_replace(bound_networks(&set));
                    let _ = sets.send(Some(Arc::new(set)));
                }
            }
            Err(status)
                if matches!(
                    status.code(),
                    tonic::Code::Unimplemented | tonic::Code::FailedPrecondition
                ) =>
            {
                tracing::debug!(
                    error = status.message(),
                    "the control plane offers no bindings"
                );
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take bindings"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// Attaches the proxy to the environments' networks and writes its configuration, after every
/// new set and every [`TICK`].
async fn attach(
    docker: Engine,
    proxy: Proxy,
    mut sets: watch::Receiver<Option<Arc<BindingSet>>>,
    networks_created: Arc<tokio::sync::Notify>,
) {
    let mut written: Option<Config> = None;
    let mut hosts = crate::classhosts::ADDRESSES.subscribe();
    let mut instances = crate::classhosts::INSTANCES.subscribe();
    loop {
        let set = sets.borrow_and_update().clone();
        if let Some(set) = set {
            match sync(&docker, &proxy, &set).await {
                Ok(config) => {
                    if written.as_ref() != Some(&config) {
                        match write(&proxy, &config) {
                            Ok(()) => written = Some(config),
                            Err(error) => tracing::warn!(error, "cannot write the bindings"),
                        }
                    }
                }
                Err(error) => tracing::warn!(error, "cannot attach the bindings proxy"),
            }
        }
        tokio::select! {
            changed = sets.changed() => if changed.is_err() { return },
            () = networks_created.notified() => {}
            // Class hosts came, went or moved (opngw ADR-0121).
            _ = hosts.changed() => {}
            _ = instances.changed() => {}
            () = tokio::time::sleep(TICK) => {}
        }
    }
}

/// The socket of an environment's isolates below the proxy's directory,
/// `sockets/<tenant>/<network>.sock`; empty if a name is not a plain label.
fn socket(tenant: &str, network: &str) -> String {
    let plain = |s: &str| {
        !s.is_empty() && s.len() <= 63 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    if plain(tenant) && plain(network) {
        format!("sockets/{tenant}/{network}.sock")
    } else {
        String::new()
    }
}

/// Aliases of an environment's bindings in its network.
fn aliases(env: &BindingEnvironment) -> Vec<String> {
    let mut aliases: Vec<String> = env.bindings.iter().map(|b| b.name.clone()).collect();
    aliases.push(RPC_HOST.to_owned());
    aliases.sort();
    aliases.dedup();
    aliases
}

/// Connects and disconnects the proxy so that it is in exactly the networks of the set (that
/// exist on this host yet) with the right aliases; returns the configuration for those.
/// Where the containers of Durable Objects of each environment run (ADR-0136 §2).
fn remember_networks(set: &BindingSet) {
    *crate::containers::NETWORKS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = set
        .environments
        .iter()
        .map(|env| {
            (
                format!("{}/{}", env.application, env.environment),
                format!("opngw-{}", env.network),
            )
        })
        .collect();
}

async fn sync(docker: &Engine, proxy: &Proxy, set: &BindingSet) -> Result<Config, String> {
    let existing: BTreeSet<String> = docker.networks().await?.into_iter().collect();
    let wanted: BTreeMap<String, &BindingEnvironment> = set
        .environments
        .iter()
        .map(|e| (format!("opngw-{}", e.network), e))
        .filter(|(network, _)| existing.contains(network))
        .collect();
    remember_networks(set);
    let attached = docker.attachments(&proxy.container).await?;
    for (network, (_, current)) in &attached {
        let keep = wanted
            .get(network)
            .is_some_and(|env| aliases(env).iter().all(|a| current.contains(a)));
        // Managed networks only: the platform network the proxy starts in stays.
        if !keep && existing.contains(network) {
            docker.disconnect(network, &proxy.container).await?;
            tracing::info!(network, "bindings proxy detached");
        }
    }
    for (network, env) in &wanted {
        let attached_ok = attached
            .get(network)
            .is_some_and(|(_, current)| aliases(env).iter().all(|a| current.contains(a)));
        if !attached_ok {
            docker
                .connect(network, &proxy.container, &aliases(env))
                .await?;
            tracing::info!(network, "bindings proxy attached");
        }
    }
    let attached = docker.attachments(&proxy.container).await?;
    // Every environment of the set: its address in its network where the network exists here,
    // and a socket for its isolates (opngw ADR-0086).
    let environments = set
        .environments
        .iter()
        .map(|env| (format!("opngw-{}", env.network), env))
        .filter_map(|(network, env)| {
            let address = attached
                .get(&network)
                .filter(|_| wanted.contains_key(&network))
                .map_or_else(String::new, |(address, _)| address.clone());
            let socket = socket(&env.tenant, &env.network);
            if address.is_empty() && socket.is_empty() {
                return None;
            }
            Some(Environment {
                socket,
                application: env.application.clone(),
                environment: env.environment.clone(),
                address,
                cert_pem: env.cert_pem.clone(),
                key_pem: env.key_pem.clone(),
                bindings: env
                    .bindings
                    .iter()
                    .map(|b| ProxyBinding {
                        name: b.name.clone(),
                        kind: b.kind.clone(),
                        database: b.database.clone(),
                        user: b.user.clone(),
                        password: b.password.clone(),
                        owner_user: b.owner_user.clone(),
                        owner_password: b.owner_password.clone(),
                        bucket: b.bucket.clone(),
                        access_key_id: b.access_key_id.clone(),
                        secret_access_key: b.secret_access_key.clone(),
                        database_id: b.database_id.clone(),
                        token: b.token.clone(),
                        component: b.component.clone(),
                        caller: b.caller.clone(),
                        class_name: b.class_name.clone(),
                        runtime: b.runtime.clone(),
                        unique_key: b.unique_key.clone(),
                        entrypoint: b.entrypoint.clone(),
                        settings: b.settings.clone(),
                    })
                    .collect(),
                object_hosts: crate::classhosts::ADDRESSES
                    .borrow()
                    .get(&format!("{}/{}", env.application, env.environment))
                    .cloned()
                    .unwrap_or_default(),
                postgres_instances: crate::classhosts::INSTANCES
                    .borrow()
                    .get(&format!("{}/{}", env.application, env.environment))
                    .cloned()
                    .unwrap_or_default(),
            })
        })
        .collect();
    Ok(Config {
        gateway: set.gateway.clone(),
        ca_pem: set.ca_pem.clone(),
        environments,
    })
}

/// Writes the configuration atomically, readable by the proxy only (same user).
fn write(proxy: &Proxy, config: &Config) -> Result<(), String> {
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;

    let path = proxy.dir.join(CONFIG_FILE);
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(&tmp)
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
    let bytes = serde_json::to_vec(config).map_err(|e| e.to_string())?;
    file.write_all(&bytes).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, &path).map_err(|e| e.to_string())?;
    tracing::info!(environments = config.environments.len(), "bindings written");
    Ok(())
}
