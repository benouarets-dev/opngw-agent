//! Statements of the database editor for the PostgreSQL instances of this runner (opngw
//! ADR-0083): the runner keeps the `Queries` stream open, runs each statement in the instance's
//! container and answers with `QueryResult`.
//!
//! The whole exchange is sent at once through `nc 127.0.0.1 5432` in the container (the image
//! trusts only the container's own loopback): startup as the chosen role, the timeouts,
//! `BEGIN READ ONLY` (or `BEGIN`), the statement with the extended protocol and a row limit,
//! `ROLLBACK` (or `COMMIT`). The answer carries columns with type ids and rows as text.
//!
//! A query may carry steps (opngw ADR-0170 §2, for the realtime checks): after `sql`, each step
//! runs in the same transaction with `SET LOCAL ROLE`, its claims as `request.jwt.claims` and
//! its own statement with parameters; claims and parameters are always bound, never written
//! into the statement text. Runners report this with the capability [`QUERY_CLAIMS`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use opngw_core::workload::Assignment;
use tokio::sync::{RwLock, watch};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::docker::{REPLICA, WORKLOAD};
use crate::engine::Engine;
use crate::run::authorized;

pub use opngw_proto::runner::{
    QueriesRequest, Query, QueryAnswer, QueryAnswerResponse, QueryColumn, QueryRow,
    QueryStepAnswer, QueryValue,
};

/// The capability of runners that run `Query.steps` (opngw ADR-0170 §6).
pub const QUERY_CLAIMS: &str = "query-claims";

const QUERIES: &str = "/opngw.runner.v1.Runner/Queries";
const RESULT: &str = "/opngw.runner.v1.Runner/QueryResult";
const MAX_BACKOFF: Duration = Duration::from_mins(1);
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
/// The longest statement the control plane sends (64 KiB, as base64 in one argument).
const MAX_SQL: usize = 64 * 1024;
/// The longest exchange with the steps' statements, claims and parameters: as base64 it stays
/// below Linux's 128 KiB for one argument.
const MAX_EXCHANGE: usize = 80 * 1024;
/// Sets a step's claims for the rest of the transaction, the claims bound as `$1`.
const SET_CLAIMS: &str = "SELECT set_config('request.jwt.claims', $1, true)";
/// Between steps: neither the role nor the claims of a step reach the next one.
const RESET_STEP: &str = "RESET ROLE; SELECT set_config('request.jwt.claims', '', true)";

/// Takes statements and answers each; runs until the process ends.
pub async fn run(
    channel: Channel,
    token: Arc<RwLock<String>>,
    docker: Engine,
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

async fn one(docker: &Engine, assignment: Option<&Assignment>, query: Query) -> QueryAnswer {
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
        check(&query)?;
        let (bytes, parts) = exchange(&query);
        if bytes.len() > MAX_EXCHANGE {
            return Err("the query is too long".to_owned());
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
        let exchange = base64::engine::general_purpose::STANDARD.encode(bytes);
        // statement_timeout holds for each statement: the statement and every step's.
        let statements = u32::try_from(query.steps.len().saturating_add(1)).unwrap_or(u32::MAX);
        let limit = Duration::from_millis(u64::from(query.timeout_ms.max(1000)))
            .saturating_mul(statements)
            + Duration::from_secs(5);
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
        parse(&output, &parts, query.max_rows)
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

/// Refuses what cannot go into the exchange: a string with NUL (strings end there in the
/// protocol) and an overlong statement.
fn check(query: &Query) -> Result<(), String> {
    if query.sql.len() > MAX_SQL || query.sql.contains('\0') {
        return Err("the statement is too long".to_owned());
    }
    for step in &query.steps {
        if step.role.contains('\0') {
            return Err("a step's role contains NUL".to_owned());
        }
        if step.sql.contains('\0')
            || step.claims.contains('\0')
            || step.params.iter().any(|p| p.text.contains('\0'))
        {
            return Err("a step contains NUL".to_owned());
        }
    }
    Ok(())
}

/// What the server answers up to one `ReadyForQuery`: one per part of the exchange.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    /// The startup, the timeouts and `BEGIN`: an error fails the request.
    Setup,
    /// The query's `sql`.
    Sql,
    /// The reset before step i, its role or its claims: only an error counts (as the step's).
    Prepare(usize),
    /// The statement of step i.
    Step(usize),
    /// `ROLLBACK` or `COMMIT`.
    End,
}

/// `role` as a quoted identifier.
fn identifier(role: &str) -> String {
    format!("\"{}\"", role.replace('"', "\"\""))
}

/// Parse (unnamed, no parameter types), Bind (parameters and results as text, a null value as
/// NULL), Describe the portal, Execute with at most `rows` rows (0: all), Sync.
fn extended(sql: &str, params: &[QueryValue], rows: u32) -> Vec<u8> {
    let mut parse = cstring("");
    parse.extend(cstring(sql));
    parse.extend_from_slice(&0u16.to_be_bytes());
    let mut out = message(b'P', &parse);
    let mut bind = cstring("");
    bind.extend(cstring(""));
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(
        &u16::try_from(params.len())
            .unwrap_or(u16::MAX)
            .to_be_bytes(),
    );
    for value in params {
        if value.null {
            bind.extend_from_slice(&(-1i32).to_be_bytes());
        } else {
            bind.extend_from_slice(
                &i32::try_from(value.text.len())
                    .unwrap_or(i32::MAX)
                    .to_be_bytes(),
            );
            bind.extend_from_slice(value.text.as_bytes());
        }
    }
    bind.extend_from_slice(&0u16.to_be_bytes());
    out.extend(message(b'B', &bind));
    out.extend(message(b'D', b"P\0"));
    let mut execute = cstring("");
    execute.extend_from_slice(&rows.to_be_bytes());
    out.extend(message(b'E', &execute));
    out.extend(message(b'S', b""));
    out
}

/// Every message of the exchange, in order, ending with `Terminate`, and the part each
/// `ReadyForQuery` of the server ends.
fn exchange(query: &Query) -> (Vec<u8>, Vec<Part>) {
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
    let mut parts = vec![Part::Setup; 3];
    // One row more than wanted tells that there are more. Without steps the statement runs
    // even when empty, as before steps.
    let rows = query.max_rows.saturating_add(1);
    if query.steps.is_empty() || !query.sql.is_empty() {
        out.extend(extended(&query.sql, &[], rows));
        parts.push(Part::Sql);
    }
    for (i, step) in query.steps.iter().enumerate() {
        if i > 0 {
            out.extend(message(b'Q', &cstring(RESET_STEP)));
            parts.push(Part::Prepare(i));
        }
        if !step.role.is_empty() {
            let set = format!("SET LOCAL ROLE {}", identifier(&step.role));
            out.extend(message(b'Q', &cstring(&set)));
            parts.push(Part::Prepare(i));
        }
        if !step.claims.is_empty() {
            let claims = QueryValue {
                null: false,
                text: step.claims.clone(),
            };
            out.extend(extended(SET_CLAIMS, &[claims], 0));
            parts.push(Part::Prepare(i));
        }
        out.extend(extended(&step.sql, &step.params, rows));
        parts.push(Part::Step(i));
    }
    out.extend(message(
        b'Q',
        &cstring(if query.write { "COMMIT" } else { "ROLLBACK" }),
    ));
    parts.push(Part::End);
    out.extend(message(b'X', b""));
    (out, parts)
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

/// Reads the server's side of the exchange: the messages up to the n-th `ReadyForQuery` belong
/// to `parts[n]`. An error in the setup fails the request; an error in `sql` or a step ends the
/// answer there (the aborted transaction refuses everything after it, unrecorded).
fn parse(output: &[u8], parts: &[Part], max_rows: u32) -> Result<QueryAnswer, String> {
    let mut answer = QueryAnswer::default();
    let mut sql = QueryStepAnswer::default();
    let mut ready = 0;
    let mut failed = false;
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
        if tag == b'R' && body.get(..4) != Some(&[0, 0, 0, 0]) {
            return Err("the instance asks the editor for a password".into());
        }
        if tag == b'Z' {
            ready += 1;
            continue;
        }
        let part = parts.get(ready).copied().unwrap_or(Part::End);
        match part {
            Part::Setup => {
                if tag == b'E' {
                    let (code, text, _) = error_fields(body);
                    return Err(format!("{text} ({code})"));
                }
            }
            Part::End => {}
            _ if failed => {}
            Part::Sql => {
                if tag == b'E' {
                    answer.position = error_fields(body).2;
                }
                failed = statement(&mut sql, tag, body, max_rows);
            }
            Part::Prepare(i) | Part::Step(i) => {
                if answer.steps.len() <= i {
                    answer.steps.resize_with(i + 1, QueryStepAnswer::default);
                }
                if tag == b'E' || matches!(part, Part::Step(_)) {
                    failed = statement(&mut answer.steps[i], tag, body, max_rows);
                }
            }
        }
    }
    let needed = parts
        .iter()
        .rposition(|p| !matches!(p, Part::Setup | Part::End))
        .map_or(0, |i| i + 1);
    if ready < needed {
        return Err("the instance closed the connection early".into());
    }
    answer.columns = sql.columns;
    answer.rows = sql.rows;
    answer.truncated = sql.truncated;
    answer.command = sql.command;
    answer.sqlstate = sql.sqlstate;
    answer.message = sql.message;
    Ok(answer)
}

/// One message of a statement's part into `answer`; whether it is the statement's error.
fn statement(answer: &mut QueryStepAnswer, tag: u8, body: &[u8], max_rows: u32) -> bool {
    match tag {
        b'T' => answer.columns = row_description(body),
        b'D' => {
            if answer.rows.len() < max_rows as usize {
                answer.rows.push(data_row(body));
            } else {
                answer.truncated = true;
            }
        }
        b's' => answer.truncated = true,
        b'C' => {
            answer.command =
                String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(body)).into_owned();
        }
        b'E' => {
            let (code, text, _) = error_fields(body);
            answer.sqlstate = code;
            answer.message = text;
            return true;
        }
        _ => {}
    }
    false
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
    use opngw_proto::runner::QueryStep;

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

    /// The parts of a query without steps.
    fn plain() -> Vec<Part> {
        vec![Part::Setup, Part::Setup, Part::Setup, Part::Sql, Part::End]
    }

    /// The client's messages after the startup message.
    fn client(bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let startup = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
        let mut out = Vec::new();
        let mut at = startup;
        while at + 5 <= bytes.len() {
            let length =
                u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]])
                    as usize;
            out.push((bytes[at], bytes[at + 5..at + 1 + length].to_vec()));
            at += 1 + length;
        }
        out
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    fn text(value: &str) -> QueryValue {
        QueryValue {
            null: false,
            text: value.into(),
        }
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
        let (bytes, parts) = exchange(&query);
        assert_eq!(parts, plain());
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("BEGIN READ ONLY"));
        assert!(text.contains("ROLLBACK"));
        assert!(text.contains("statement_timeout = 10000"));
        assert!(bytes.ends_with(&[b'X', 0, 0, 0, 4]));
        let (write, _) = exchange(&Query {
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
        let answer = parse(&output, &plain(), 2).unwrap_or_else(|e| panic!("{e}"));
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
        let answer = parse(&failed, &plain(), 10).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(answer.sqlstate, "42P01");
        assert_eq!(answer.position, 15);
        let refused = server(&[(b'E', b"SFATAL\0C28000\0Mno role\0\0".to_vec())]);
        assert!(parse(&refused, &plain(), 10).unwrap_err().contains("28000"));
        assert!(parse(&[], &plain(), 10).is_err());
    }

    #[test]
    fn steps_bind_claims_and_parameters() {
        let claims = r#"{"sub":"alice'); DROP TABLE t; --"}"#;
        let query = Query {
            user: "shop_app".into(),
            database: "shop".into(),
            max_rows: 10,
            timeout_ms: 1000,
            steps: vec![
                QueryStep {
                    role: "we\"ird".into(),
                    claims: claims.into(),
                    sql: "SELECT id FROM t WHERE id IN ($1, $2)".into(),
                    params: vec![
                        text("1"),
                        QueryValue {
                            null: true,
                            text: String::new(),
                        },
                    ],
                },
                QueryStep {
                    sql: "SELECT 2".into(),
                    ..QueryStep::default()
                },
            ],
            ..Query::default()
        };
        let (bytes, parts) = exchange(&query);
        // No statement for the empty `sql`; the role, the claims and the reset before step 1
        // are parts of their own.
        assert_eq!(
            parts,
            [
                Part::Setup,
                Part::Setup,
                Part::Setup,
                Part::Prepare(0),
                Part::Prepare(0),
                Part::Step(0),
                Part::Prepare(1),
                Part::Step(1),
                Part::End,
            ]
        );
        let messages = client(&bytes);
        let tags: String = messages.iter().map(|(tag, _)| char::from(*tag)).collect();
        assert_eq!(tags, "QQQPBDESPBDESQPBDESQX");
        assert_eq!(messages[2].1, cstring("SET LOCAL ROLE \"we\"\"ird\""));
        // The claims only as the bound value of set_config's $1, never in statement text.
        assert_eq!(
            messages[3].1,
            [cstring(""), cstring(SET_CLAIMS), vec![0, 0]].concat()
        );
        let mut bind = [cstring(""), cstring(""), vec![0, 0, 0, 1]].concat();
        bind.extend_from_slice(&u32::try_from(claims.len()).unwrap_or(0).to_be_bytes());
        bind.extend_from_slice(claims.as_bytes());
        bind.extend_from_slice(&[0, 0]);
        assert_eq!(messages[4].1, bind);
        for (tag, body) in &messages {
            if matches!(tag, b'Q' | b'P') {
                assert!(!contains(body, b"alice"), "claims in a statement");
            }
        }
        // The parameters as text, the null one as length -1.
        let bind = [
            cstring(""),
            cstring(""),
            vec![0, 0, 0, 2, 0, 0, 0, 1, b'1', 0xff, 0xff, 0xff, 0xff, 0, 0],
        ]
        .concat();
        assert_eq!(messages[9].1, bind);
        assert_eq!(
            messages[11].1,
            [cstring(""), 11u32.to_be_bytes().to_vec()].concat()
        );
        // Between the steps the role and the claims are reset.
        assert_eq!(messages[13], (b'Q', cstring(RESET_STEP)));
        assert_eq!(
            messages[14].1,
            [cstring(""), cstring("SELECT 2"), vec![0, 0]].concat()
        );
        // A `sql` before the steps still runs first.
        let (_, parts) = exchange(&Query {
            sql: "SELECT 0".into(),
            ..query.clone()
        });
        assert_eq!(parts[3], Part::Sql);
        assert!(check(&query).is_ok());
        let mut nul = query;
        nul.steps[0].role = "a\0b".into();
        assert!(check(&nul).unwrap_err().contains("role"));
        nul.steps[0].role.clear();
        nul.steps[1].params = vec![text("x\0")];
        assert!(check(&nul).is_err());
    }

    #[test]
    fn step_answers_end_at_the_failing_step() {
        let step = |role: &str, claims: &str, sql: &str| QueryStep {
            role: role.into(),
            claims: claims.into(),
            sql: sql.into(),
            params: Vec::new(),
        };
        let query = Query {
            max_rows: 10,
            steps: vec![
                step(
                    "authenticated",
                    r#"{"sub":"alice"}"#,
                    "SELECT id FROM notes",
                ),
                step("anon", "", "SELECT id FROM notes"),
                step("", "", "SELECT 1"),
            ],
            ..Query::default()
        };
        let (_, parts) = exchange(&query);
        let ok = |tag: &str| vec![(b'C', cstring(tag)), (b'Z', b"T".to_vec())];
        let aborted = || {
            vec![
                (
                    b'E',
                    b"SERROR\0C25P02\0Mcurrent transaction is aborted\0\0".to_vec(),
                ),
                (b'Z', b"E".to_vec()),
            ]
        };
        let mut messages = vec![
            (b'R', vec![0, 0, 0, 0]),
            (b'Z', b"I".to_vec()),
            (b'C', cstring("SET")),
            (b'C', cstring("SET")),
            (b'Z', b"I".to_vec()),
        ];
        messages.extend(ok("BEGIN"));
        // Step 0: role, claims (set_config answers a row, not recorded), the statement.
        messages.extend(ok("SET"));
        messages.extend([
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'T', description(&[("set_config", 25)])),
            (b'D', row(&[Some("{\"sub\":\"alice\"}")])),
        ]);
        messages.extend(ok("SELECT 1"));
        messages.extend([
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'T', description(&[("id", 23)])),
            (b'D', row(&[Some("1")])),
        ]);
        messages.extend(ok("SELECT 1"));
        // Step 1: the reset, the role, then the statement fails.
        messages.extend(ok("SELECT 1"));
        messages.extend(ok("SET"));
        messages.extend([
            (
                b'E',
                b"SERROR\0C42501\0Mpermission denied for table notes\0\0".to_vec(),
            ),
            (b'Z', b"E".to_vec()),
        ]);
        // Step 2 is refused by the aborted transaction.
        messages.extend(aborted());
        messages.extend(aborted());
        messages.extend([(b'C', cstring("ROLLBACK")), (b'Z', b"I".to_vec())]);
        let answer = parse(&server(&messages), &parts, 10).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(answer.steps.len(), 2, "{answer:?}");
        assert_eq!(answer.steps[0].columns[0].name, "id");
        assert_eq!(answer.steps[0].rows.len(), 1);
        assert_eq!(answer.steps[0].rows[0].values[0].text, "1");
        assert_eq!(answer.steps[0].command, "SELECT 1");
        assert_eq!(answer.steps[0].sqlstate, "");
        assert_eq!(answer.steps[1].sqlstate, "42501");
        assert_eq!(answer.steps[1].message, "permission denied for table notes");
        assert_eq!(answer.steps[1].rows, []);
        // No `sql`: the top-level answer stays empty.
        assert!(answer.command.is_empty() && answer.sqlstate.is_empty());
        // Cut before the last step's ReadyForQuery: the instance closed early.
        let cut = server(&messages[..messages.len() - 4]);
        assert!(parse(&cut, &parts, 10).is_err());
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
        let docker = crate::engine::docker(std::path::Path::new(&socket));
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
             CREATE ROLE anon NOLOGIN;\n\
             CREATE ROLE authenticated NOLOGIN;\n\
             GRANT anon, authenticated TO shop_app;\n\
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
            .create_config("opngw-pgedit-test", &config)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        docker.start(&id).await.unwrap_or_else(|e| panic!("{e}"));
        let assignment = Assignment {
            version: 1,
            workloads: vec![workload],
            ..Default::default()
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
                // Steps (opngw ADR-0170 §2): a table whose rows only their owner's claims see.
                let step = |role: &str, claims: &str, sql: &str, params: &[&str]| QueryStep {
                    role: role.into(),
                    claims: claims.into(),
                    sql: sql.into(),
                    params: params.iter().map(|p| text(p)).collect(),
                };
                let mut setup = query("shop_owner", "", true);
                setup.steps = [
                    "CREATE TABLE notes (id int PRIMARY KEY, owner text NOT NULL)",
                    "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
                    "CREATE POLICY own ON notes FOR SELECT USING (owner = \
                     nullif(current_setting('request.jwt.claims', true), '')::json->>'sub')",
                    "GRANT SELECT ON notes TO authenticated",
                ]
                .into_iter()
                .map(|sql| step("", "", sql, &[]))
                .chain([step(
                    "",
                    "",
                    "INSERT INTO notes VALUES ($1, $2), ($3, $4)",
                    &["1", "alice", "2", "bob"],
                )])
                .collect();
                let set_up = one(&docker, Some(&assignment), setup).await;
                assert_eq!(set_up.steps.len(), 5, "{set_up:?}");
                assert!(
                    set_up.steps.iter().all(|s| s.sqlstate.is_empty()),
                    "{set_up:?}"
                );
                assert_eq!(set_up.steps[4].command, "INSERT 0 2");
                let notes = "SELECT id, owner FROM notes WHERE id IN ($1, $2) ORDER BY id";
                let mut checks = query("shop_app", "", false);
                checks.steps = vec![
                    step("authenticated", r#"{"sub":"alice"}"#, notes, &["1", "2"]),
                    step("authenticated", r#"{"sub":"bob"}"#, notes, &["1", "2"]),
                    step(
                        "",
                        "",
                        "SELECT current_user, current_setting('request.jwt.claims', true), \
                         $1::text IS NULL",
                        &[],
                    ),
                ];
                checks.steps[2].params = vec![QueryValue {
                    null: true,
                    text: String::new(),
                }];
                let checked = one(&docker, Some(&assignment), checks).await;
                assert_eq!(checked.steps.len(), 3, "{checked:?}");
                let owners = |i: usize| -> Vec<String> {
                    checked.steps[i]
                        .rows
                        .iter()
                        .map(|r| r.values[1].text.clone())
                        .collect()
                };
                assert_eq!(owners(0), ["alice"], "{checked:?}");
                assert_eq!(owners(1), ["bob"], "{checked:?}");
                // Neither the role nor the claims of step 1 reach step 2.
                let last = &checked.steps[2].rows[0].values;
                assert_eq!(last[0].text, "shop_app", "{checked:?}");
                assert!(last[1].text.is_empty(), "{checked:?}");
                assert_eq!(last[2].text, "t");
                // A role without rights fails its step; the later ones do not run.
                let mut denied = query("shop_app", "", false);
                denied.steps = vec![
                    step("authenticated", r#"{"sub":"alice"}"#, notes, &["1", "2"]),
                    step("anon", "", notes, &["1", "2"]),
                    step("", "", "SELECT 1", &[]),
                ];
                let denied = one(&docker, Some(&assignment), denied).await;
                assert_eq!(denied.steps.len(), 2, "{denied:?}");
                assert_eq!(denied.steps[0].rows.len(), 1);
                assert_eq!(denied.steps[1].sqlstate, "42501", "{denied:?}");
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
