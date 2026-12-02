//! `opngw-agent storage`: the storage node (M19, ADR-0061). Serves the S3 API and receives the
//! buckets with their data keys and the access keys with their secrets from the control plane.
//!
//! Data keys and secrets stay in memory: after a restart the node serves no request until the
//! control plane has sent the state again. Stored objects are kept meanwhile; only a received
//! state removes buckets.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use opngw_proto::storage::WatchRequest;
use opngw_proto::storage::storage_client::StorageClient;
use opngw_storage::{AccessKey, Bucket, Storage};
use tokio::sync::RwLock;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use uuid::Uuid;

use crate::run::{authorized, read_trimmed};

const MAX_BACKOFF: Duration = Duration::from_secs(30);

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
    tokio::spawn(crate::run::rotate(
        channel.clone(),
        Arc::clone(&token),
        options.state_dir.clone(),
    ));
    tokio::spawn(watch_state(channel, token, Arc::clone(&storage)));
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

/// Buckets, access keys and the quota of each tenant, as the engine takes them.
type EngineState = (
    Vec<Bucket>,
    Vec<AccessKey>,
    std::collections::HashMap<Uuid, u64>,
);

/// The engine's form of a received state.
fn convert(state: opngw_proto::storage::StorageState) -> Result<EngineState, String> {
    let tenant = |text: &str| Uuid::parse_str(text).map_err(|_| format!("invalid tenant {text}"));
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
    Ok((buckets, keys, quotas))
}

/// Keeps the Watch stream open and applies every received state.
async fn watch_state(channel: Channel, token: Arc<RwLock<String>>, storage: Arc<Storage>) {
    let mut backoff = Duration::from_secs(1);
    // Data keys are not kept across restarts, so every start asks for the full state.
    let mut known = 0;
    loop {
        let mut client = StorageClient::new(channel.clone());
        let request = WatchRequest {
            known_version: known,
            software_version: env!("CARGO_PKG_VERSION").to_owned(),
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
                                Ok((buckets, keys, quotas)) => {
                                    let counts = (buckets.len(), keys.len());
                                    storage.set_quotas(quotas);
                                    match storage.sync(buckets, keys).await {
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
        };
        let (buckets, keys, quotas) = convert(state).unwrap();
        assert_eq!(quotas.get(&Uuid::nil()), Some(&5));
        assert_eq!(buckets[0].key, [7; 32]);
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
        };
        assert!(convert(short).is_err());
    }
}
