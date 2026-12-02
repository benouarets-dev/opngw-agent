//! `opngw-agent database`: the database node (M19, ADR-0065). Serves the query API of
//! `opngw-database` and receives the databases with the hashes of their tokens from the control
//! plane.
//!
//! Database files stay in the data directory across restarts; only a received state removes
//! databases. Until the first state arrives after a start, the node answers 404. With a backup
//! bucket in the state every commit is shipped there, and a missing database file is restored
//! from it (ADR-0067).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use opngw_database::{DatabaseSpec, Databases, Limits};
use opngw_proto::database::WatchRequest;
use opngw_proto::database::database_client::DatabaseClient;
use tokio::sync::RwLock;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use uuid::Uuid;

use crate::run::{authorized, read_trimmed};

const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Settings of `opngw-agent database`.
#[derive(Debug)]
pub struct Options {
    pub endpoint: String,
    pub ca: PathBuf,
    pub state_dir: PathBuf,
    /// Database files.
    pub data_dir: PathBuf,
    /// Where the query API listens (plain HTTP; the gateway terminates TLS).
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
    let databases = Databases::open(&options.data_dir, Limits::default())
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
    tracing::info!(listen = %options.listen, data = %options.data_dir.display(), "serving the query API");
    tokio::spawn(crate::run::rotate(
        channel.clone(),
        Arc::clone(&token),
        options.state_dir.clone(),
    ));
    tokio::spawn(watch_state(channel, token, Arc::clone(&databases)));
    axum::serve(listener, opngw_database::router(databases))
        .await
        .map_err(|e| e.to_string())
}

/// The engine's form of a received state.
fn convert(state: opngw_proto::database::DatabaseState) -> Result<Vec<DatabaseSpec>, String> {
    state
        .databases
        .into_iter()
        .map(|d| {
            Ok(DatabaseSpec {
                id: Uuid::parse_str(&d.id).map_err(|_| format!("invalid database id {}", d.id))?,
                tenant: Uuid::parse_str(&d.tenant)
                    .map_err(|_| format!("invalid tenant {}", d.tenant))?,
                token_hashes: d
                    .token_hashes
                    .iter()
                    .map(|h| {
                        <[u8; 32]>::try_from(h.as_slice())
                            .map_err(|_| format!("invalid token hash of {}", d.id))
                    })
                    .collect::<Result<_, String>>()?,
                max_bytes: d.max_bytes,
                restore: (!d.restore_id.is_empty()).then_some((d.restore_id, d.restore_at_ms)),
            })
        })
        .collect()
}

/// Points the databases at the backup bucket of a state (a new client only when it changed).
fn apply_backup(
    databases: &Databases,
    backup: Option<opngw_proto::database::Backup>,
    current: &mut Option<(String, String, String, String)>,
) {
    let wanted = backup.as_ref().map(|b| {
        (
            b.endpoint.clone(),
            b.bucket.clone(),
            b.access_key_id.clone(),
            b.secret_access_key.clone(),
        )
    });
    if wanted == *current {
        return;
    }
    let store = if let Some(b) = backup {
        match opngw_database::s3::S3Store::new(opngw_database::s3::S3Config {
            endpoint: b.endpoint,
            bucket: b.bucket,
            region: b.region,
            access_key_id: b.access_key_id,
            secret_access_key: b.secret_access_key,
        }) {
            Ok(store) => {
                tracing::info!("shipping backups to the object storage");
                Some(Arc::new(store) as Arc<dyn opngw_database::backup::ObjectStore>)
            }
            Err(error) => {
                tracing::error!(error, "invalid backup bucket; no backups");
                None
            }
        }
    } else {
        tracing::warn!("no backup bucket configured; databases are not backed up");
        None
    };
    databases.set_backup(store);
    *current = wanted;
}

/// Keeps the Watch stream open and applies every received state.
async fn watch_state(channel: Channel, token: Arc<RwLock<String>>, databases: Arc<Databases>) {
    let mut backoff = Duration::from_secs(1);
    let mut known = 0;
    let mut backup = None;
    loop {
        let mut client = DatabaseClient::new(channel.clone());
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
                tracing::info!(known_version = known, "watching databases");
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                loop {
                    match stream.message().await {
                        Ok(Some(mut state)) => {
                            let version = state.version;
                            apply_backup(&databases, state.backup.take(), &mut backup);
                            match convert(state) {
                                Ok(specs) => {
                                    let count = specs.len();
                                    let failed = databases.sync(specs).await;
                                    known = version;
                                    tracing::info!(
                                        version,
                                        databases = count,
                                        failed = failed.len(),
                                        "new database state"
                                    );
                                }
                                Err(error) => tracing::error!(error, "database state rejected"),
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
    use opngw_proto::database::{DatabaseState, HostedDatabase};

    #[test]
    fn received_states_are_checked() {
        let database = HostedDatabase {
            id: Uuid::new_v4().to_string(),
            tenant: Uuid::new_v4().to_string(),
            max_bytes: 1 << 20,
            token_hashes: vec![vec![1; 32]],
            restore_id: String::new(),
            restore_at_ms: 0,
        };
        let specs = convert(DatabaseState {
            version: 1,
            databases: vec![database.clone()],
            backup: None,
        })
        .unwrap();
        assert_eq!(specs[0].token_hashes, [[1; 32]]);
        let short = HostedDatabase {
            token_hashes: vec![vec![1; 16]],
            ..database
        };
        assert!(
            convert(DatabaseState {
                version: 2,
                databases: vec![short],
                backup: None,
            })
            .is_err()
        );
    }
}
