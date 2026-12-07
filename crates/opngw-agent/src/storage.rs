//! `opngw-agent storage`: the storage node (M19, ADR-0061). Serves the S3 API and receives the
//! buckets with their data keys and the access keys with their secrets from the control plane.
//!
//! Data keys and secrets stay in memory: after a restart the node serves no request until the
//! control plane has sent the state again. Stored objects are kept meanwhile; only a received
//! state removes buckets.
//!
//! With `--advertise-url` the node replicates (opngw ADR-0139): it serves the replication API to
//! the other storage nodes, reports its addresses and the health of its replicas every 10
//! seconds, and applies the buckets' replica sets from the control plane.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use opngw_proto::storage::storage_client::StorageClient;
use opngw_proto::storage::{BucketReport, ReplicaHealth, ReplicaReport, WatchRequest};
use opngw_storage::replication::{Cluster, Peer, Placement, Replica};
use opngw_storage::{AccessKey, Bucket, Storage};
use tokio::sync::RwLock;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use uuid::Uuid;

use crate::run::{authorized, read_trimmed};

const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// How often the node reports its addresses and replicas.
const REPORT_EVERY: Duration = Duration::from_secs(10);

/// Settings of `opngw-agent storage`.
#[derive(Debug)]
pub struct Options {
    pub endpoint: String,
    pub ca: PathBuf,
    pub state_dir: PathBuf,
    /// Metadata and encrypted blobs.
    pub data_dir: PathBuf,
    /// Where the S3 API listens (plain HTTP; the gateway terminates TLS).
    pub listen: SocketAddr,
    /// The S3 URL other storage nodes forward to; without it the node does not replicate.
    pub advertise: Option<String>,
    /// Where the replication API listens.
    pub replication_listen: SocketAddr,
    /// The URL of the replication API for other storage nodes (default: the advertised host
    /// with the replication port).
    pub replication_advertise: Option<String>,
    /// How long one scrub pass over every chunk takes (opngw ADR-0161 §3).
    pub scrub_pass: Duration,
}

/// The replication URL: given, or the advertised S3 URL's host with the replication port.
fn replication_url(advertise: &str, given: Option<&str>, port: u16) -> Result<String, String> {
    if let Some(given) = given {
        return Ok(given.trim_end_matches('/').to_owned());
    }
    let uri: tonic::codegen::http::Uri = advertise
        .parse()
        .map_err(|e| format!("invalid advertise URL {advertise}: {e}"))?;
    let scheme = uri.scheme_str().unwrap_or("http");
    let host = uri
        .host()
        .ok_or_else(|| format!("advertise URL without host: {advertise}"))?;
    Ok(format!("{scheme}://{host}:{port}"))
}

/// Runs until the process is stopped.
///
/// # Errors
///
/// Returns an error if the local setup is invalid (state or data directory, CA, listener).
pub async fn run(options: Options) -> Result<(), String> {
    let token = Arc::new(RwLock::new(read_trimmed(
        &options.state_dir.join("node.token"),
    )?));
    let storage = Storage::open(&options.data_dir)
        .await
        .map_err(|e| format!("{}: {e}", options.data_dir.display()))?;
    let ca = std::fs::read(&options.ca).map_err(|e| format!("{}: {e}", options.ca.display()))?;
    let channel = Endpoint::from_shared(options.endpoint.clone())
        .map_err(|e| format!("invalid endpoint: {e}"))?
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca)))
        .map_err(|e| format!("invalid TLS configuration: {e}"))?
        .connect_timeout(Duration::from_secs(10))
        .connect_lazy();
    let listener = tokio::net::TcpListener::bind(options.listen)
        .await
        .map_err(|e| format!("{}: {e}", options.listen))?;
    tracing::info!(listen = %options.listen, data = %options.data_dir.display(), "serving the S3 API");
    // Before anything that starts the scrub; buckets still in the node database move into their
    // own shards in the background (opngw ADR-0161 §1).
    storage.set_scrub_pass(options.scrub_pass);
    tokio::spawn(Arc::clone(&storage).split_remaining());
    tokio::spawn(crate::run::rotate(
        channel.clone(),
        Arc::clone(&token),
        options.state_dir.clone(),
    ));
    let replicating = match &options.advertise {
        Some(advertise) => {
            let s3_url = advertise.trim_end_matches('/').to_owned();
            let replication = replication_url(
                advertise,
                options.replication_advertise.as_deref(),
                options.replication_listen.port(),
            )?;
            let listener = tokio::net::TcpListener::bind(options.replication_listen)
                .await
                .map_err(|e| format!("{}: {e}", options.replication_listen))?;
            tracing::info!(listen = %options.replication_listen, s3_url, replication, "replicating");
            let router = opngw_storage::replication::router(Arc::clone(&storage));
            tokio::spawn(async move {
                if let Err(error) = axum::serve(listener, router).await {
                    tracing::error!(%error, "the replication API stopped");
                }
            });
            tokio::spawn(Arc::clone(&storage).run_replication());
            tokio::spawn(report(
                channel.clone(),
                Arc::clone(&token),
                Arc::clone(&storage),
                s3_url,
                replication,
            ));
            true
        }
        None => false,
    };
    tokio::spawn(watch_state(
        channel,
        token,
        Arc::clone(&storage),
        replicating,
    ));
    tokio::spawn(expire_uploads(Arc::clone(&storage)));
    axum::serve(listener, opngw_storage::s3::router(storage))
        .await
        .map_err(|e| e.to_string())
}

/// Multipart uploads nobody completed for a week are aborted (their parts would stay forever).
async fn expire_uploads(storage: Arc<Storage>) {
    loop {
        tokio::time::sleep(Duration::from_hours(1)).await;
        match storage.expire_uploads(Duration::from_hours(7 * 24)).await {
            Ok(0) => {}
            Ok(expired) => tracing::info!(expired, "abandoned multipart uploads removed"),
            Err(error) => tracing::warn!(error = %error, "cannot expire multipart uploads"),
        }
    }
}

/// Reports the node's addresses and the health of its replicas every 10 seconds.
async fn report(
    channel: Channel,
    token: Arc<RwLock<String>>,
    storage: Arc<Storage>,
    s3_url: String,
    replication_url: String,
) {
    loop {
        let report = ReplicaReport {
            s3_url: s3_url.clone(),
            replication_url: replication_url.clone(),
            software_version: crate::VERSION.to_owned(),
            capabilities: opngw_storage::replication::CAPABILITIES
                .iter()
                .map(|c| (*c).to_owned())
                .collect(),
            buckets: storage
                .replica_report()
                .await
                .into_iter()
                .map(|h| BucketReport {
                    bucket: h.bucket,
                    epoch: h.epoch,
                    primary: h.primary,
                    active: h.active,
                    replicas: h
                        .replicas
                        .into_iter()
                        .map(|r| ReplicaHealth {
                            node_id: r.node.to_string(),
                            in_sync: r.in_sync,
                            last_contact_ms: r.last_contact_ms,
                        })
                        .collect(),
                    stored_bytes: h.stored_bytes,
                    scrub_repaired: h.scrub_repaired,
                    scrub_failed: h.scrub_failed,
                })
                .collect(),
        };
        let mut client = StorageClient::new(channel.clone());
        match authorized(report, &token.read().await) {
            Ok(request) => {
                if let Err(status) = client.report(request).await {
                    tracing::warn!(error = status.message(), "cannot report the replicas");
                }
            }
            Err(error) => tracing::error!(error, "cannot authenticate"),
        }
        tokio::time::sleep(REPORT_EVERY).await;
    }
}

/// Buckets, access keys, the quota of each tenant and the replication, as the engine takes
/// them.
type EngineState = (
    Vec<Bucket>,
    Vec<AccessKey>,
    std::collections::HashMap<Uuid, u64>,
    Option<Cluster>,
    HashMap<String, Placement>,
);

/// The engine's form of a received state.
fn convert(state: opngw_proto::storage::StorageState) -> Result<EngineState, String> {
    let tenant = |text: &str| Uuid::parse_str(text).map_err(|_| format!("invalid tenant {text}"));
    let node = |text: &str| Uuid::parse_str(text).map_err(|_| format!("invalid node id {text}"));
    let mut placements = HashMap::new();
    for bucket in &state.buckets {
        if let Some(placement) = &bucket.placement {
            placements.insert(
                bucket.name.clone(),
                Placement {
                    epoch: placement.epoch,
                    replicas: placement
                        .replicas
                        .iter()
                        .map(|r| {
                            Ok(Replica {
                                node: node(&r.node_id)?,
                                ready: r.ready,
                            })
                        })
                        .collect::<Result<_, String>>()?,
                },
            );
        }
    }
    let cluster = if state.peers.is_empty()
        || state.replication_secret.is_empty()
        || state.node_id.is_empty()
    {
        None
    } else {
        Some(Cluster {
            node: node(&state.node_id)?,
            secret: state.replication_secret.clone(),
            peers: state
                .peers
                .iter()
                .map(|p| {
                    Ok(Peer {
                        id: node(&p.id)?,
                        s3: p.s3_url.clone(),
                        replication: p.replication_url.clone(),
                    })
                })
                .collect::<Result<_, String>>()?,
        })
    };
    let buckets = state
        .buckets
        .into_iter()
        .map(|b| {
            Ok(Bucket {
                id: Uuid::parse_str(&b.id).map_err(|_| format!("invalid bucket id {}", b.id))?,
                tenant: tenant(&b.tenant)?,
                key: b
                    .data_key
                    .as_slice()
                    .try_into()
                    .map_err(|_| format!("invalid data key of bucket {}", b.name))?,
                // A control plane before opngw ADR-0161 sends no chunk id key: the bucket keeps
                // writing blobs.
                chunks: b.chunks && b.chunk_key.len() == 32,
                chunk_key: b.chunk_key.as_slice().try_into().unwrap_or([0; 32]),
                name: b.name,
            })
        })
        .collect::<Result<_, String>>()?;
    let keys = state
        .keys
        .into_iter()
        // An empty list means every bucket to the engine; a restricted key without buckets
        // reaches none (the control plane leaves such keys out as well).
        .filter(|k| k.all_buckets || !k.buckets.is_empty())
        .map(|k| {
            Ok(AccessKey {
                tenant: tenant(&k.tenant)?,
                buckets: if k.all_buckets { Vec::new() } else { k.buckets },
                write: k.write,
                id: k.id,
                secret: k.secret,
            })
        })
        .collect::<Result<_, String>>()?;
    let quotas = state
        .quotas
        .into_iter()
        .map(|(id, bytes)| Ok((tenant(&id)?, bytes)))
        .collect::<Result<_, String>>()?;
    Ok((buckets, keys, quotas, cluster, placements))
}

/// Keeps the Watch stream open and applies every received state.
async fn watch_state(
    channel: Channel,
    token: Arc<RwLock<String>>,
    storage: Arc<Storage>,
    replicating: bool,
) {
    let mut backoff = Duration::from_secs(1);
    // Data keys are not kept across restarts, so every start asks for the full state.
    let mut known = 0;
    loop {
        let mut client = StorageClient::new(channel.clone());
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
                tracing::info!(known_version = known, "watching buckets and access keys");
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                loop {
                    match stream.message().await {
                        Ok(Some(state)) => {
                            let version = state.version;
                            match convert(state) {
                                Ok((buckets, keys, quotas, cluster, placements)) => {
                                    let counts = (buckets.len(), keys.len());
                                    storage.set_quotas(quotas);
                                    // Without replication here, every bucket is served alone.
                                    let (cluster, placements) = if replicating {
                                        (cluster, placements)
                                    } else {
                                        (None, HashMap::new())
                                    };
                                    let applied = match storage.sync(buckets, keys).await {
                                        Ok(()) => storage.set_cluster(cluster, placements).await,
                                        Err(error) => Err(error),
                                    };
                                    match applied {
                                        Ok(()) => {
                                            known = version;
                                            tracing::info!(
                                                version,
                                                buckets = counts.0,
                                                keys = counts.1,
                                                "new storage state"
                                            );
                                        }
                                        Err(error) => tracing::error!(
                                            error = %error,
                                            "cannot apply the storage state"
                                        ),
                                    }
                                }
                                Err(error) => tracing::error!(error, "storage state rejected"),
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

#[cfg(test)]
mod tests {
    use super::*;
    use opngw_proto::storage::{AccessKey as WireKey, Bucket as WireBucket, StorageState};

    #[test]
    fn received_states_are_checked() {
        let tenant = Uuid::new_v4().to_string();
        let bucket = WireBucket {
            id: Uuid::new_v4().to_string(),
            name: "media".into(),
            tenant: tenant.clone(),
            data_key: vec![7; 32],
            chunk_key: vec![9; 32],
            chunks: true,
            placement: Some(opngw_proto::storage::Placement {
                epoch: 2,
                replicas: vec![opngw_proto::storage::PlacementReplica {
                    node_id: Uuid::from_u128(5).to_string(),
                    ready: true,
                }],
            }),
        };
        let key = |buckets: Vec<String>, all_buckets| WireKey {
            id: "OGWTEST".into(),
            secret: "secret".into(),
            tenant: tenant.clone(),
            buckets,
            all_buckets,
            write: false,
        };
        let state = StorageState {
            version: 3,
            buckets: vec![bucket.clone()],
            keys: vec![
                key(vec!["media".into()], false),
                key(Vec::new(), true),
                key(Vec::new(), false),
            ],
            quotas: std::collections::HashMap::from([(Uuid::nil().to_string(), 5)]),
            node_id: Uuid::from_u128(5).to_string(),
            peers: vec![opngw_proto::storage::StoragePeer {
                id: Uuid::from_u128(5).to_string(),
                s3_url: "http://10.0.0.5:9000".into(),
                replication_url: "http://10.0.0.5:9001".into(),
            }],
            replication_secret: vec![1; 32],
        };
        let (buckets, keys, quotas, cluster, placements) = convert(state).unwrap();
        assert_eq!(cluster.map(|c| c.node), Some(Uuid::from_u128(5)));
        assert_eq!(placements["media"].epoch, 2);
        assert_eq!(quotas.get(&Uuid::nil()), Some(&5));
        assert_eq!(buckets[0].key, [7; 32]);
        assert_eq!(buckets[0].chunk_key, [9; 32]);
        assert!(buckets[0].chunks);
        assert_eq!(keys.len(), 2, "a restricted key without buckets is dropped");
        assert_eq!(keys[0].buckets, ["media"]);
        assert_eq!(keys[1].buckets, Vec::<String>::new());

        let short = StorageState {
            version: 4,
            buckets: vec![WireBucket {
                data_key: vec![7; 16],
                ..bucket
            }],
            keys: Vec::new(),
            quotas: std::collections::HashMap::new(),
            node_id: String::new(),
            peers: Vec::new(),
            replication_secret: Vec::new(),
        };
        assert!(convert(short).is_err());
        assert_eq!(
            replication_url("http://10.0.0.5:9000", None, 9001).unwrap(),
            "http://10.0.0.5:9001"
        );
        assert_eq!(
            replication_url("http://x:9000", Some("http://y:7000/"), 9001).unwrap(),
            "http://y:7000"
        );
    }
}
