//! `opngw-agent database`: the database node (M19, ADR-0065). Serves the query API of
//! `opngw-database` and receives the databases with the hashes of their tokens from the control
//! plane.
//!
//! Database files stay in the data directory across restarts; only a received state removes
//! databases. Until the first state arrives after a start, the node answers 404. With a backup
//! bucket in the state every commit is shipped there, and a missing database file is restored
//! from it (ADR-0067).
//!
//! A preview's branch of a database (opngw ADR-0120, `branch_of`) starts as a consistent copy of
//! its base: while the branch has no file and no backup of its own, SQLite's online backup of the
//! base (one step, read-only connection) is written next to it before the engine opens it.
//!
//! Read replicas (opngw ADR-0125): the node reports where other database nodes reach it
//! (`--advertise-url`), keeps the primaries it is given and serves their WAL frames, runs read
//! replicas of databases another node keeps (`primary_url`), and deletes the files of databases
//! listed as `elsewhere` without touching their backups.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use opngw_database::{DatabaseSpec, Databases, Limits, Role};
use tokio::sync::RwLock;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use uuid::Uuid;

use crate::run::{authorized, read_trimmed};

const MAX_BACKOFF: Duration = Duration::from_secs(30);
const WATCH: &str = "/opngw.database.v1.Database/Watch";

/// `opngw.database.v1.WatchRequest` with `replication_url` (opngw ADR-0125; the pinned
/// `opngw-proto` predates it).
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct WatchRequest {
    #[prost(uint64, tag = "1")]
    pub known_version: u64,
    #[prost(string, tag = "2")]
    pub software_version: String,
    #[prost(string, tag = "3")]
    pub replication_url: String,
}

/// `opngw.database.v1.DatabaseState` with the fields of opngw ADR-0120 and ADR-0125 (the pinned
/// `opngw-proto` predates `HostedDatabase.branch_of`).
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DatabaseState {
    #[prost(uint64, tag = "1")]
    pub version: u64,
    #[prost(message, repeated, tag = "2")]
    pub databases: Vec<HostedDatabase>,
    #[prost(message, optional, tag = "3")]
    pub backup: Option<opngw_proto::database::Backup>,
    /// Databases other nodes keep: their local files go, their backups stay.
    #[prost(string, repeated, tag = "4")]
    pub elsewhere: Vec<String>,
}

/// `opngw.database.v1.HostedDatabase`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct HostedDatabase {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(uint64, tag = "3")]
    pub max_bytes: u64,
    #[prost(bytes = "vec", repeated, tag = "4")]
    pub token_hashes: Vec<Vec<u8>>,
    #[prost(string, tag = "5")]
    pub restore_id: String,
    #[prost(uint64, tag = "6")]
    pub restore_at_ms: u64,
    /// The base of a preview's branch (opngw ADR-0120); "" for other databases.
    #[prost(string, tag = "7")]
    pub branch_of: String,
    /// A read replica: the primary's node; "" = this node keeps the database (ADR-0125).
    #[prost(string, tag = "8")]
    pub primary_url: String,
    /// The token a replica pulls with.
    #[prost(string, tag = "9")]
    pub replication_token: String,
    /// On the primary: SHA-256 of the token replicas pull with.
    #[prost(bytes = "vec", tag = "10")]
    pub replication_token_hash: Vec<u8>,
}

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
    /// Where other database nodes reach this node (read replicas, opngw ADR-0125).
    pub advertise_url: Option<String>,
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
    tokio::spawn(watch_state(
        channel,
        token,
        Arc::clone(&databases),
        options.data_dir.clone(),
        options.advertise_url.clone().unwrap_or_default(),
    ));
    axum::serve(listener, opngw_database::router(databases))
        .await
        .map_err(|e| e.to_string())
}

/// The engine's form of a received state.
fn convert(state: DatabaseState) -> Result<Vec<DatabaseSpec>, String> {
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
                role: if d.primary_url.is_empty() {
                    Role::Primary
                } else {
                    Role::Replica {
                        primary_url: d.primary_url,
                        token: d.replication_token,
                    }
                },
                replication_token_hash: (!d.replication_token_hash.is_empty())
                    .then(|| <[u8; 32]>::try_from(d.replication_token_hash.as_slice()))
                    .transpose()
                    .map_err(|_| format!("invalid replication token hash of {}", d.id))?,
            })
        })
        .collect()
}

/// The branches of a received state: database id → base id.
fn branches(state: &DatabaseState) -> Result<Vec<(Uuid, Uuid)>, String> {
    state
        .databases
        .iter()
        // A replica's copy comes from its primary (ADR-0125), never from a local base.
        .filter(|d| !d.branch_of.is_empty() && d.primary_url.is_empty())
        .map(|d| {
            let id = Uuid::parse_str(&d.id).map_err(|_| format!("invalid database id {}", d.id))?;
            let base = Uuid::parse_str(&d.branch_of)
                .map_err(|_| format!("invalid base {} of {}", d.branch_of, d.id))?;
            Ok((id, base))
        })
        .collect()
}

/// A database's file in the data directory (as `opngw-database` names it).
fn file(dir: &Path, id: Uuid) -> PathBuf {
    dir.join(format!("{}.db", id.simple()))
}

/// Makes the file of every branch that has none (and no backup of its own, which the engine
/// restores instead) as a consistent copy of its base (opngw ADR-0120). Returns the branches that
/// could not be made: they are left out of this state, so the engine does not create them empty.
async fn prepare_branches(
    dir: &Path,
    backup: Option<&Arc<dyn opngw_database::backup::ObjectStore>>,
    branches: &[(Uuid, Uuid)],
) -> Vec<Uuid> {
    let mut skipped = Vec::new();
    for &(id, base) in branches {
        let target = file(dir, id);
        if tokio::fs::try_exists(&target).await.unwrap_or(true) {
            continue;
        }
        if let Some(store) = backup {
            match opngw_database::backup::generations(store.as_ref(), id).await {
                Ok(generations) if !generations.is_empty() => continue,
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(database = %id, error, "cannot list the branch's backups");
                    skipped.push(id);
                    continue;
                }
            }
        }
        let source = file(dir, base);
        let staging = dir.join(format!("{}.branch", id.simple()));
        let copied = {
            let (source, staging) = (source.clone(), staging.clone());
            tokio::task::spawn_blocking(move || crate::objects_backup::snapshot(&source, &staging))
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r)
        };
        match copied {
            Ok(Some((_, bytes))) => match tokio::fs::rename(&staging, &target).await {
                Ok(()) => {
                    tracing::info!(database = %id, base = %base, bytes, "branch copied from its base");
                }
                Err(error) => {
                    tracing::error!(database = %id, error = %error, "cannot place the branch");
                    skipped.push(id);
                }
            },
            Ok(None) => {
                tracing::warn!(database = %id, base = %base, "the branch's base has no file here; not created yet");
                skipped.push(id);
            }
            Err(error) => {
                tracing::error!(database = %id, base = %base, error, "cannot copy the branch's base");
                skipped.push(id);
            }
        }
        let _ = tokio::fs::remove_file(&staging).await;
    }
    skipped
}

/// Points the databases at the backup bucket of a state (a new client only when it changed).
fn apply_backup(
    databases: &Databases,
    backup: Option<opngw_proto::database::Backup>,
    current: &mut Option<(String, String, String, String)>,
    store_out: &mut Option<Arc<dyn opngw_database::backup::ObjectStore>>,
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
    databases.set_backup(store.clone());
    *store_out = store;
    *current = wanted;
}

/// Opens the Watch stream, decoding the states with the fields of opngw ADR-0120.
async fn watch(
    channel: Channel,
    request: tonic::Request<WatchRequest>,
) -> Result<tonic::Response<tonic::Streaming<DatabaseState>>, tonic::Status> {
    let mut client = tonic::client::Grpc::new(channel);
    client
        .ready()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    client
        .server_streaming(
            request,
            PathAndQuery::from_static(WATCH),
            tonic_prost::ProstCodec::<WatchRequest, DatabaseState>::default(),
        )
        .await
}

/// Keeps the Watch stream open and applies every received state.
async fn watch_state(
    channel: Channel,
    token: Arc<RwLock<String>>,
    databases: Arc<Databases>,
    dir: PathBuf,
    advertise_url: String,
) {
    let mut backoff = Duration::from_secs(1);
    let mut known = 0;
    let mut backup = None;
    let mut store = None;
    loop {
        let request = WatchRequest {
            known_version: known,
            software_version: env!("CARGO_PKG_VERSION").to_owned(),
            replication_url: advertise_url.clone(),
        };
        let result = match authorized(request, &token.read().await) {
            Ok(request) => watch(channel.clone(), request).await,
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
                            apply_backup(&databases, state.backup.take(), &mut backup, &mut store);
                            let made = match branches(&state) {
                                Ok(branches) => {
                                    Ok(prepare_branches(&dir, store.as_ref(), &branches).await)
                                }
                                Err(error) => Err(error),
                            };
                            let elsewhere: Vec<Uuid> = state
                                .elsewhere
                                .iter()
                                .filter_map(|id| Uuid::parse_str(id).ok())
                                .collect();
                            match made.and_then(|skipped| {
                                convert(state).map(|mut specs| {
                                    specs.retain(|s| !skipped.contains(&s.id));
                                    specs
                                })
                            }) {
                                Ok(specs) => {
                                    let count = specs.len();
                                    let failed = databases.sync_hosted(specs, &elsewhere).await;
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

    #[test]
    fn received_states_are_checked() {
        let database = HostedDatabase {
            id: Uuid::new_v4().to_string(),
            tenant: Uuid::new_v4().to_string(),
            max_bytes: 1 << 20,
            token_hashes: vec![vec![1; 32]],
            restore_id: String::new(),
            restore_at_ms: 0,
            branch_of: String::new(),
            primary_url: String::new(),
            replication_token: String::new(),
            replication_token_hash: vec![2; 32],
        };
        let specs = convert(DatabaseState {
            version: 1,
            databases: vec![database.clone()],
            backup: None,
            elsewhere: Vec::new(),
        })
        .unwrap();
        assert_eq!(specs[0].token_hashes, [[1; 32]]);
        assert_eq!(specs[0].role, Role::Primary);
        assert_eq!(specs[0].replication_token_hash, Some([2; 32]));
        // A replica pulls from the primary's node with the token.
        let replica = HostedDatabase {
            primary_url: "http://db1:9100".into(),
            replication_token: "secret".into(),
            replication_token_hash: Vec::new(),
            ..database.clone()
        };
        let specs = convert(DatabaseState {
            version: 1,
            databases: vec![replica],
            backup: None,
            elsewhere: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            specs[0].role,
            Role::Replica {
                primary_url: "http://db1:9100".into(),
                token: "secret".into()
            }
        );
        assert_eq!(specs[0].replication_token_hash, None);
        let short = HostedDatabase {
            token_hashes: vec![vec![1; 16]],
            ..database
        };
        assert!(
            convert(DatabaseState {
                version: 2,
                databases: vec![short],
                backup: None,
                elsewhere: Vec::new(),
            })
            .is_err()
        );
    }
}

#[cfg(test)]
mod branch_tests {
    use super::*;
    use opngw_database::{Param, Statement};

    fn temp(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("opngw-agent-{name}-{}", Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn spec(id: Uuid) -> DatabaseSpec {
        DatabaseSpec {
            id,
            tenant: Uuid::nil(),
            token_hashes: vec![opngw_database::token_hash("t")],
            max_bytes: 16 << 20,
            restore: None,
            role: Role::default(),
            replication_token_hash: None,
        }
    }

    fn statement(sql: &str) -> Statement {
        Statement {
            sql: sql.into(),
            params: Vec::<Param>::new(),
        }
    }

    async fn rows(databases: &Databases, id: Uuid) -> Vec<Vec<serde_json::Value>> {
        databases
            .query(
                id,
                "t",
                vec![statement("SELECT name FROM items ORDER BY id")],
            )
            .await
            .unwrap()
            .remove(0)
            .rows
    }

    #[tokio::test]
    async fn branches_start_as_copies_of_their_open_base() {
        let dir = temp("branch");
        let databases = Databases::open(&dir, Limits::default()).await.unwrap();
        let (base, branch, orphan) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        databases.sync(vec![spec(base)]).await;
        databases
            .query(
                base,
                "t",
                vec![
                    statement("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"),
                    statement("INSERT INTO items (name) VALUES ('a'), ('b')"),
                ],
            )
            .await
            .unwrap();
        // The base is open (WAL): the copy is SQLite's online backup of it.
        let state = DatabaseState {
            version: 2,
            databases: [
                (base, ""),
                (branch, base.to_string().as_str()),
                (orphan, &Uuid::new_v4().to_string()),
            ]
            .iter()
            .map(|(id, of)| HostedDatabase {
                id: id.to_string(),
                tenant: Uuid::nil().to_string(),
                max_bytes: 16 << 20,
                token_hashes: vec![vec![1; 32]],
                restore_id: String::new(),
                restore_at_ms: 0,
                branch_of: (*of).to_owned(),
                primary_url: String::new(),
                replication_token: String::new(),
                replication_token_hash: Vec::new(),
            })
            .collect(),
            backup: None,
            elsewhere: Vec::new(),
        };
        let pairs = branches(&state).unwrap();
        assert_eq!(pairs.len(), 2);
        let skipped = prepare_branches(&dir, None, &pairs).await;
        // A base this node does not have: the branch is left out, never created empty.
        assert_eq!(skipped, [orphan]);
        assert!(file(&dir, branch).exists());
        assert!(!file(&dir, orphan).exists());
        assert!(!dir.join(format!("{}.branch", branch.simple())).exists());
        databases.sync(vec![spec(base), spec(branch)]).await;
        assert_eq!(rows(&databases, branch).await, rows(&databases, base).await);
        // The branch is its own database from now on, and is not copied again.
        databases
            .query(
                branch,
                "t",
                vec![statement("DELETE FROM items WHERE name = 'a'")],
            )
            .await
            .unwrap();
        assert_eq!(
            prepare_branches(&dir, None, &pairs[..1]).await,
            Vec::<Uuid>::new()
        );
        assert_eq!(rows(&databases, branch).await.len(), 1);
        assert_eq!(rows(&databases, base).await.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn states_with_branches_decode_and_old_ones_still_do() {
        use prost::Message as _;
        let old = opngw_proto::database::DatabaseState {
            version: 3,
            databases: vec![opngw_proto::database::HostedDatabase {
                id: Uuid::new_v4().to_string(),
                ..Default::default()
            }],
            backup: None,
            ..Default::default()
        };
        let decoded = DatabaseState::decode(old.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.version, 3);
        assert_eq!(decoded.databases[0].branch_of, "");
        let new = DatabaseState {
            version: 4,
            databases: vec![HostedDatabase {
                id: Uuid::new_v4().to_string(),
                branch_of: Uuid::new_v4().to_string(),
                primary_url: "http://db1:9100".into(),
                replication_token: "t".into(),
                ..Default::default()
            }],
            backup: None,
            elsewhere: vec![Uuid::new_v4().to_string()],
        };
        let back = DatabaseState::decode(new.encode_to_vec().as_slice()).unwrap();
        assert_eq!(back, new);
    }
}
