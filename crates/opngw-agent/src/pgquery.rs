//! Statements of the database editor for the PostgreSQL instances of this runner (opngw
//! ADR-0083): the runner keeps the `Queries` stream open, runs each statement in the instance's
//! container and answers with `QueryResult`.
//!
//! The whole exchange is sent at once through `nc 127.0.0.1 5432` in the container (the image
//! trusts only the container's own loopback): startup as the chosen role, the timeouts,
//! `BEGIN READ ONLY` (or `BEGIN`), the statement with the extended protocol and a row limit,
//! `ROLLBACK` (or `COMMIT`). The answer carries columns with type ids and rows as text.
//!
//! The messages are defined here until the opngw dependency is moved to a tag that has them in
//! `opngw.runner.v1`; the wire format is the same.

use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use opngw_core::workload::Assignment;
use tokio::sync::{RwLock, watch};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::docker::{Docker, REPLICA, WORKLOAD};
use crate::run::authorized;

/// `opngw.runner.v1.QueriesRequest`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueriesRequest {}

/// `opngw.runner.v1.Query`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct Query {
    #[prost(string, tag = "1")]
    pub id: String,
    /// The instance's workload.
    #[prost(string, tag = "2")]
    pub workload: String,
    #[prost(string, tag = "3")]
    pub user: String,
    #[prost(string, tag = "4")]
    pub database: String,
    #[prost(string, tag = "5")]
    pub sql: String,
    #[prost(bool, tag = "6")]
    pub write: bool,
    #[prost(uint32, tag = "7")]
    pub max_rows: u32,
    #[prost(uint32, tag = "8")]
    pub timeout_ms: u32,
}

/// `opngw.runner.v1.QueryColumn`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueryColumn {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(uint32, tag = "2")]
    pub type_oid: u32,
}

/// `opngw.runner.v1.QueryValue`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueryValue {
    #[prost(bool, tag = "1")]
    pub null: bool,
    #[prost(string, tag = "2")]
    pub text: String,
}

/// `opngw.runner.v1.QueryRow`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueryRow {
    #[prost(message, repeated, tag = "1")]
    pub values: Vec<QueryValue>,
}

/// `opngw.runner.v1.QueryAnswer`.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct QueryAnswer {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(message, repeated, tag = "2")]
    pub columns: Vec<QueryColumn>,
    #[prost(message, repeated, tag = "3")]
    pub rows: Vec<QueryRow>,
    /// More rows than `max_rows`.
    #[prost(bool, tag = "4")]
    pub truncated: bool,
    /// The command tag, e.g. `SELECT 3` or `UPDATE 2`.
    #[prost(string, tag = "5")]
    pub command: String,
    /// The runner could not run it (not its instance, not running, no answer).
    #[prost(string, tag = "6")]
    pub error: String,
    /// The statement failed: SQLSTATE, message and position (1-based, 0 when unknown).
    #[prost(string, tag = "7")]
    pub sqlstate: String,
    #[prost(string, tag = "8")]
    pub message: String,
    #[prost(uint32, tag = "9")]
    pub position: u32,
    #[prost(double, tag = "10")]
    pub duration_ms: f64,
}

/// `opngw.runner.v1.QueryAnswerResponse`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct QueryAnswerResponse {}

const QUERIES: &str = "/opngw.runner.v1.Runner/Queries";
const RESULT: &str = "/opngw.runner.v1.Runner/QueryResult";
const MAX_BACKOFF: Duration = Duration::from_mins(1);
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
/// The longest statement the control plane sends (64 KiB, as base64 in one argument).
const MAX_SQL: usize = 64 * 1024;

/// Takes statements and answers each; runs until the process ends.
pub async fn run(
    channel: Channel,
    token: Arc<RwLock<String>>,
    docker: Docker,
    assignment: watch::Receiver<Option<Arc<Assignment>>>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let Ok(request) = authorized(QueriesRequest {}, &token.read().await) else {
            return;
        };
        let mut client = tonic::client::Grpc::new(channel.clone());
        let opened = match client.ready().await {
            Ok(()) => {
                client
                    .server_streaming(
                        request,
                        PathAndQuery::from_static(QUERIES),
                        tonic_prost::ProstCodec::<QueriesRequest, Query>::default(),
                    )
                    .await
            }
            Err(error) => Err(tonic::Status::unavailable(error.to_string())),
        };
        match opened {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                while let Ok(Some(query)) = stream.message().await {
                    let current = assignment.borrow().clone();
                    let (channel, token, docker) =
                        (channel.clone(), Arc::clone(&token), docker.clone());
                    // Statements run side by side; each answers on its own.
                    tokio::spawn(async move {
                        let answer = one(&docker, current.as_deref(), query).await;
                        let Ok(request) = authorized(answer, &token.read().await) else {
                            return;
                        };
                        let mut client = tonic::client::Grpc::new(channel);
                        let sent =
                            match client.ready().await {
                                Ok(()) => {
                                    client
                                        .unary(
                                            request,
                                            PathAndQuery::from_static(RESULT),
                                            tonic_prost::ProstCodec::<
                                                QueryAnswer,
                                                QueryAnswerResponse,
                                            >::default(
                                            ),
                                        )
                                        .await
                                        .map(|_| ())
                                }
                                Err(error) => Err(tonic::Status::unavailable(error.to_string())),
                            };
                        if let Err(status) = sent {
                            tracing::warn!(error = status.message(), "cannot answer a query");
                        }
                    });
                }
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane sends no queries");
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take queries"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn one(docker: &Docker, assignment: Option<&Assignment>, query: Query) -> QueryAnswer {
    let id = query.id.clone();
    let started = Instant::now();
    let result = async {
        let own = assignment.is_some_and(|a| {
            a.workloads
                .iter()
                .any(|w| w.id == query.workload && w.postgres_backup)
        });
        if !own {
            return Err("the workload is not a PostgreSQL instance of this runner".to_owned());
        }
        if query.sql.len() > MAX_SQL || query.sql.contains('\0') {
            return Err("the statement is too long".to_owned());
        }
        let containers = docker.containers().await?;
        let container = containers
            .iter()
            .find(|c| {
                c.state == "running"
                    && c.labels.get(WORKLOAD) == Some(&query.workload)
                    && c.labels.get(REPLICA).map(String::as_str) == Some("0")
            })
            .ok_or("the instance is not running")?;
        let exchange = base64::engine::general_purpose::STANDARD.encode(exchange(&query));
        let limit =
            Duration::from_millis(u64::from(query.timeout_ms.max(1000))) + Duration::from_secs(5);
        let output = tokio::time::timeout(
            limit,
            docker.exec_output(
                &container.id,
                "postgres",
                &[
                    "sh",
                    "-c",
                    "echo \"$1\" | base64 -d | nc 127.0.0.1 5432",
                    "sh",
                    &exchange,
                ],
            ),
        )
        .await
        .map_err(|_| "the database did not answer in time".to_owned())??;
        parse(&output, query.max_rows)
    }
    .await;
    let mut answer = result.unwrap_or_else(|error| QueryAnswer {
        error,
        ..QueryAnswer::default()
    });
    answer.id = id;
    answer.duration_ms = started.elapsed().as_secs_f64() * 1000.0;
    answer
}

fn message(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(tag);
    out.extend_from_slice(
        &u32::try_from(body.len() + 4)
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    out.extend_from_slice(body);
    out
}

fn cstring(text: &str) -> Vec<u8> {
    let mut out = text.as_bytes().to_vec();
    out.push(0);
    out
}

/// Every message of the exchange, in order, ending with `Terminate`.
fn exchange(query: &Query) -> Vec<u8> {
    let mut startup = 196_608u32.to_be_bytes().to_vec();
    for (key, value) in [
        ("user", query.user.as_str()),
        ("database", query.database.as_str()),
        ("application_name", "opngw-editor"),
        ("client_encoding", "UTF8"),
    ] {
        startup.extend(cstring(key));
        startup.extend(cstring(value));
    }
    startup.push(0);
    let mut out = u32::try_from(startup.len() + 4)
        .unwrap_or(u32::MAX)
        .to_be_bytes()
        .to_vec();
    out.extend(startup);
    out.extend(message(
        b'Q',
        &cstring(&format!(
            "SET statement_timeout = {}; SET lock_timeout = 3000",
            query.timeout_ms.max(1000)
        )),
    ));
    out.extend(message(
        b'Q',
        &cstring(if query.write {
            "BEGIN"
        } else {
            "BEGIN READ ONLY"
        }),
    ));
    // Parse (unnamed, no parameter types), Bind (text results), Describe the portal, Execute
    // with one row more than wanted, Sync.
    let mut parse = cstring("");
    parse.extend(cstring(&query.sql));
    parse.extend_from_slice(&0u16.to_be_bytes());
    out.extend(message(b'P', &parse));
    let mut bind = cstring("");
    bind.extend(cstring(""));
    bind.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
    out.extend(message(b'B', &bind));
    out.extend(message(b'D', b"P\0"));
    let mut execute = cstring("");
    execute.extend_from_slice(&(query.max_rows.saturating_add(1)).to_be_bytes());
    out.extend(message(b'E', &execute));
    out.extend(message(b'S', b""));
    out.extend(message(
        b'Q',
        &cstring(if query.write { "COMMIT" } else { "ROLLBACK" }),
    ));
    out.extend(message(b'X', b""));
    out
}

/// `C`, `M` and `P` of an `ErrorResponse`.
fn error_fields(body: &[u8]) -> (String, String, u32) {
    let (mut code, mut text, mut position) = (String::new(), String::new(), 0);
    for field in body.split(|b| *b == 0) {
        match field.split_first() {
            Some((b'C', v)) => code = String::from_utf8_lossy(v).into_owned(),
            Some((b'M', v)) => text = String::from_utf8_lossy(v).into_owned(),
            Some((b'P', v)) => position = String::from_utf8_lossy(v).parse().unwrap_or(0),
            _ => {}
        }
    }
    (code, text, position)
}

/// Reads the server's side of the exchange. The statement's messages come between the third
/// and the fourth `ReadyForQuery` (after the start, the timeouts and `BEGIN`); an error before
/// them fails the request.
fn parse(output: &[u8], max_rows: u32) -> Result<QueryAnswer, String> {
    let mut answer = QueryAnswer::default();
    let mut ready = 0;
    let mut at = 0;
    while at + 5 <= output.len() {
        let tag = output[at];
        let length = u32::from_be_bytes([
            output[at + 1],
            output[at + 2],
            output[at + 3],
            output[at + 4],
        ]) as usize;
        if length < 4 || at + 1 + length > output.len() {
            break;
        }
        let body = &output[at + 5..at + 1 + length];
        at += 1 + length;
        match (tag, ready) {
            (b'Z', _) => ready += 1,
            (b'E', 0..=2) => {
                let (code, text, _) = error_fields(body);
                return Err(format!("{text} ({code})"));
            }
            (b'R', _) if body.get(..4) != Some(&[0, 0, 0, 0]) => {
                return Err("the instance asks the editor for a password".into());
            }
            (b'T', 3) => answer.columns = row_description(body),
            (b'D', 3) => {
                if answer.rows.len() < max_rows as usize {
                    answer.rows.push(data_row(body));
                } else {
                    answer.truncated = true;
                }
            }
            (b's', 3) => answer.truncated = true,
            (b'C', 3) => {
                answer.command =
                    String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(body)).into_owned();
            }
            (b'E', 3) => {
                let (code, text, position) = error_fields(body);
                answer.sqlstate = code;
                answer.message = text;
                answer.position = position;
            }
            _ => {}
        }
    }
    if ready < 4 {
        return Err("the instance closed the connection early".into());
    }
    Ok(answer)
}

fn row_description(body: &[u8]) -> Vec<QueryColumn> {
    let count = body
        .get(..2)
        .map_or(0, |c| u16::from_be_bytes([c[0], c[1]]));
    let mut columns = Vec::new();
    let mut at = 2;
    for _ in 0..count {
        let Some(end) = body[at..].iter().position(|b| *b == 0) else {
            break;
        };
        let name = String::from_utf8_lossy(&body[at..at + end]).into_owned();
        at += end + 1;
        // table oid (4), attribute number (2), type oid (4), size (2), modifier (4), format (2)
        let Some(fields) = body.get(at..at + 18) else {
            break;
        };
        let type_oid = u32::from_be_bytes([fields[6], fields[7], fields[8], fields[9]]);
        at += 18;
        columns.push(QueryColumn { name, type_oid });
    }
    columns
}

fn data_row(body: &[u8]) -> QueryRow {
    let count = body
        .get(..2)
        .map_or(0, |c| u16::from_be_bytes([c[0], c[1]]));
    let mut values = Vec::new();
    let mut at = 2;
    for _ in 0..count {
        let Some(length) = body.get(at..at + 4) else {
            break;
        };
        let length = i32::from_be_bytes([length[0], length[1], length[2], length[3]]);
        at += 4;
        if length < 0 {
            values.push(QueryValue {
                null: true,
                text: String::new(),
            });
            continue;
        }
        let length = usize::try_from(length).unwrap_or(0);
        let text = body
            .get(at..at + length)
            .map_or_else(String::new, |v| String::from_utf8_lossy(v).into_owned());
        at += length;
        values.push(QueryValue { null: false, text });
    }
    QueryRow { values }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(messages: &[(u8, Vec<u8>)]) -> Vec<u8> {
        messages
            .iter()
            .flat_map(|(tag, body)| message(*tag, body))
            .collect()
    }

    fn description(columns: &[(&str, u32)]) -> Vec<u8> {
        let mut out = u16::try_from(columns.len())
            .unwrap_or(0)
            .to_be_bytes()
            .to_vec();
        for (name, oid) in columns {
            out.extend(cstring(name));
            out.extend_from_slice(&[0; 6]);
            out.extend_from_slice(&oid.to_be_bytes());
            out.extend_from_slice(&[0; 8]);
        }
        out
    }

    fn row(values: &[Option<&str>]) -> Vec<u8> {
        let mut out = u16::try_from(values.len())
            .unwrap_or(0)
            .to_be_bytes()
            .to_vec();
        for value in values {
            match value {
                Some(v) => {
                    out.extend_from_slice(&u32::try_from(v.len()).unwrap_or(0).to_be_bytes());
                    out.extend_from_slice(v.as_bytes());
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out
    }

    #[test]
    fn the_exchange_is_one_transaction() {
        let query = Query {
            user: "shop_app".into(),
            database: "shop".into(),
            sql: "SELECT 1".into(),
            max_rows: 1000,
            timeout_ms: 10_000,
            ..Query::default()
        };
        let bytes = exchange(&query);
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("BEGIN READ ONLY"));
        assert!(text.contains("ROLLBACK"));
        assert!(text.contains("statement_timeout = 10000"));
        assert!(bytes.ends_with(&[b'X', 0, 0, 0, 4]));
        let write = exchange(&Query {
            write: true,
            ..query
        });
        let text = String::from_utf8_lossy(&write);
        assert!(text.contains("BEGIN\0") && text.contains("COMMIT"));
    }

    #[test]
    fn answers_are_read() {
        let output = server(&[
            (b'R', vec![0, 0, 0, 0]),
            (
                b'S',
                cstring("server_version")
                    .into_iter()
                    .chain(cstring("18.1"))
                    .collect(),
            ),
            (b'Z', b"I".to_vec()),
            (b'C', cstring("SET")),
            (b'C', cstring("SET")),
            (b'Z', b"I".to_vec()),
            (b'C', cstring("BEGIN")),
            (b'Z', b"T".to_vec()),
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'T', description(&[("id", 23), ("name", 25)])),
            (b'D', row(&[Some("1"), Some("a")])),
            (b'D', row(&[Some("2"), None])),
            (b'D', row(&[Some("3"), Some("c")])),
            (b's', Vec::new()),
            (b'Z', b"T".to_vec()),
            (b'C', cstring("ROLLBACK")),
            (b'Z', b"I".to_vec()),
        ]);
        let answer = parse(&output, 2).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            answer.columns[1],
            QueryColumn {
                name: "name".into(),
                type_oid: 25
            }
        );
        assert_eq!(answer.rows.len(), 2);
        assert!(answer.rows[1].values[1].null);
        assert!(answer.truncated);
        let failed = server(&[
            (b'R', vec![0, 0, 0, 0]),
            (b'Z', b"I".to_vec()),
            (b'Z', b"I".to_vec()),
            (b'Z', b"T".to_vec()),
            (
                b'E',
                b"SERROR\0C42P01\0Mrelation \"x\" does not exist\0P15\0\0".to_vec(),
            ),
            (b'Z', b"E".to_vec()),
            (b'Z', b"I".to_vec()),
        ]);
        let answer = parse(&failed, 10).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(answer.sqlstate, "42P01");
        assert_eq!(answer.position, 15);
        let refused = server(&[(b'E', b"SFATAL\0C28000\0Mno role\0\0".to_vec())]);
        assert!(parse(&refused, 10).unwrap_err().contains("28000"));
        assert!(parse(&[], 10).is_err());
    }

    /// A hardened instance (as the runner creates it) answers the editor's statements. Runs only
    /// with `OPNGW_TEST_DOCKER_SOCKET` (e.g. a socket forwarded from a test host); remove the
    /// volume `opngw-pgedit-test-data` afterwards.
    #[tokio::test]
    #[allow(clippy::too_many_lines)] // one scenario
    async fn statements_run_in_a_hardened_instance() {
        let Ok(socket) = std::env::var("OPNGW_TEST_DOCKER_SOCKET") else {
            return;
        };
        let docker = Docker::new(std::path::Path::new(&socket));
        let image = "postgres:18-alpine";
        docker
            .pull(image, None)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let archive = "/var/lib/postgresql/archive";
        let script = format!(
            "set -e\ncat > /docker-entrypoint-initdb.d/10-opngw.sh <<'INIT'\n\
             psql -v ON_ERROR_STOP=1 --username \"$POSTGRES_USER\" --dbname \"$POSTGRES_DB\" \\\n\
               --set owner_password=\"$PG_OWNER_PASSWORD\" --set app_password=\"$PG_APP_PASSWORD\" <<'SQL'\n\
             CREATE ROLE shop_owner LOGIN PASSWORD :'owner_password';\n\
             CREATE ROLE shop_app LOGIN NOBYPASSRLS PASSWORD :'app_password';\n\
             ALTER DATABASE shop OWNER TO shop_owner;\n\
             ALTER SCHEMA public OWNER TO shop_owner;\n\
             GRANT USAGE ON SCHEMA public TO shop_app;\n\
             ALTER DEFAULT PRIVILEGES FOR ROLE shop_owner IN SCHEMA public \
             GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO shop_app;\n\
             SQL\nINIT\nmkdir -p {archive}\nchown postgres:postgres {archive}\n\
             exec docker-entrypoint.sh postgres -c wal_level=replica -c archive_mode=on \
             -c archive_timeout=300 -c 'archive_command=test ! -f {archive}/%f && \
             cp %p {archive}/%f.tmp && mv {archive}/%f.tmp {archive}/%f'\n"
        );
        let workload = opngw_core::workload::Workload {
            id: "pgedit-test".into(),
            tenant: "t".into(),
            application: "a".into(),
            environment: "production".into(),
            component: "db".into(),
            image: image.into(),
            command: vec!["sh".into(), "-c".into(), script],
            env: [
                ("POSTGRES_DB", "shop"),
                ("POSTGRES_USER", "postgres"),
                ("PGDATA", "/var/lib/postgresql/pgdata"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
            secrets: [
                ("POSTGRES_PASSWORD", "db-superuser-password"),
                ("PG_OWNER_PASSWORD", "db-owner-password"),
                ("PG_APP_PASSWORD", "db-password"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
            replicas: 1,
            memory_bytes: Some(256 << 20),
            volumes: vec![opngw_core::workload::Mount {
                name: "pgedit-test-data".into(),
                path: "/var/lib/postgresql".into(),
            }],
            network: "unused".into(),
            postgres_backup: true,
            ..opngw_core::workload::Workload::default()
        };
        let secrets: std::collections::HashMap<String, String> = [
            ("POSTGRES_PASSWORD", "super"),
            ("PG_OWNER_PASSWORD", "owner"),
            ("PG_APP_PASSWORD", "app"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        let mut config = crate::reconcile::container_config(&workload, 0, "127.0.0.1", &secrets);
        // No environment network on the test host.
        config["HostConfig"]["NetworkMode"] = serde_json::json!("bridge");
        config.as_object_mut().map(|c| c.remove("NetworkingConfig"));
        assert_eq!(config["HostConfig"]["ReadonlyRootfs"], true);
        for old in docker.containers().await.unwrap_or_default() {
            if old.labels.get(WORKLOAD).map(String::as_str) == Some("pgedit-test") {
                let _ = docker.remove(&old.id).await;
            }
        }
        docker
            .ensure_volume("opngw-pgedit-test-data")
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let id = docker
            .create("opngw-pgedit-test", &config)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        docker.start(&id).await.unwrap_or_else(|e| panic!("{e}"));
        let assignment = Assignment {
            version: 1,
            workloads: vec![workload],
        };
        let query = |user: &str, sql: &str, write: bool| Query {
            workload: "pgedit-test".into(),
            user: user.into(),
            database: "shop".into(),
            sql: sql.into(),
            write,
            max_rows: 5,
            timeout_ms: 5000,
            ..Query::default()
        };
        let inner = {
            let (docker, id) = (docker.clone(), id.clone());
            tokio::spawn(async move {
                // Ready once the init script ran and the server listens on TCP.
                let deadline = Instant::now() + Duration::from_secs(120);
                loop {
                    let answer = one(
                        &docker,
                        Some(&assignment),
                        query("shop_app", "SELECT 1", false),
                    )
                    .await;
                    if answer.error.is_empty() && answer.sqlstate.is_empty() {
                        break;
                    }
                    assert!(Instant::now() < deadline, "not ready: {answer:?}");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                // The image is read-only; the data volume is not.
                assert!(
                    docker
                        .exec_output(&id, "root", &["touch", "/etc/opngw-test"])
                        .await
                        .is_err()
                );
                assert!(
                    docker
                        .exec_output(
                            &id,
                            "postgres",
                            &["touch", "/var/lib/postgresql/opngw-test"]
                        )
                        .await
                        .is_ok()
                );
                let created = one(
                    &docker,
                    Some(&assignment),
                    query(
                        "shop_owner",
                        "CREATE TABLE items (id int PRIMARY KEY, n text)",
                        true,
                    ),
                )
                .await;
                assert_eq!(created.command, "CREATE TABLE", "{created:?}");
                let inserted = one(
                    &docker,
                    Some(&assignment),
                    query(
                        "shop_app",
                        "INSERT INTO items SELECT g, 'n' || g FROM generate_series(1, 7) g",
                        true,
                    ),
                )
                .await;
                assert_eq!(inserted.command, "INSERT 0 7", "{inserted:?}");
                // Read-only unless write: the transaction refuses it.
                let refused = one(
                    &docker,
                    Some(&assignment),
                    query("shop_app", "DELETE FROM items", false),
                )
                .await;
                assert_eq!(refused.sqlstate, "25006", "{refused:?}");
                let read = one(
                    &docker,
                    Some(&assignment),
                    query(
                        "shop_app",
                        "SELECT current_user, id, n FROM items ORDER BY id",
                        false,
                    ),
                )
                .await;
                assert_eq!(read.columns[0].type_oid, 19, "{read:?}");
                assert_eq!(read.columns[1].type_oid, 23);
                assert_eq!(read.rows.len(), 5);
                assert!(read.truncated);
                assert_eq!(read.rows[0].values[0].text, "shop_app");
                let syntax = one(
                    &docker,
                    Some(&assignment),
                    query("shop_app", "SELEC 1", false),
                )
                .await;
                assert_eq!(syntax.sqlstate, "42601", "{syntax:?}");
                assert_eq!(syntax.position, 1);
                let several = one(
                    &docker,
                    Some(&assignment),
                    query("shop_app", "SELECT 1; SELECT 2", false),
                )
                .await;
                assert_eq!(several.sqlstate, "42601", "{several:?}");
                let stranger = one(&docker, None, query("shop_app", "SELECT 1", false)).await;
                assert!(stranger.error.contains("not a PostgreSQL instance"));
            })
        };
        let outcome = inner.await;
        let _ = docker.remove(&id).await;
        if let Err(error) = outcome {
            std::panic::resume_unwind(error.into_panic());
        }
    }
}
