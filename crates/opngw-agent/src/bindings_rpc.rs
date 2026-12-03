//! The SDK endpoint of the bindings proxy, `http://opngw-bindings` (opngw ADR-0083, bindings RPC
//! version 1). This part serves `GET /v1/bindings` and the PostgreSQL accessor; the SQLite and
//! bucket calls answer `501 not_implemented` until they are built.

use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::bindings::Binding;

/// Answers one request (the connection is closed afterwards).
///
/// # Errors
///
/// The answer cannot be written.
pub async fn serve(
    mut stream: TcpStream,
    head: Vec<u8>,
    bindings: &[Binding],
    environment: &str,
) -> Result<(), String> {
    let line = head
        .split(|b| *b == b'\r')
        .next()
        .map_or_else(String::new, |l| String::from_utf8_lossy(l).into_owned());
    let mut parts = line.split(' ');
    let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let (status, body) = answer(method, path, query, bindings);
    tracing::debug!(environment, method, path, status, "bindings RPC");
    let body = body.to_string();
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        _ => "Not Implemented",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(response.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    let _ = stream.shutdown().await;
    Ok(())
}

fn error(status: u16, code: &str, message: &str) -> (u16, Value) {
    (
        status,
        json!({ "error": { "code": code, "message": message } }),
    )
}

fn answer(method: &str, path: &str, query: &str, bindings: &[Binding]) -> (u16, Value) {
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match segments.as_slice() {
        ["v1", "bindings"] if method == "GET" => {
            let map: serde_json::Map<String, Value> = bindings
                .iter()
                .map(|b| (b.name.clone(), json!({ "kind": b.kind })))
                .collect();
            (200, json!({ "version": 1, "bindings": map }))
        }
        ["v1", kind @ ("postgres" | "sqlite" | "buckets"), name, ..] => {
            let Some(binding) = bindings.iter().find(|b| b.name == *name) else {
                return error(404, "not_found", "no such binding");
            };
            let wanted = match *kind {
                "postgres" => "postgres",
                "sqlite" => "sqlite",
                _ => "bucket",
            };
            if binding.kind != wanted {
                return error(
                    409,
                    "wrong_kind",
                    &format!("{name} is a {} binding", binding.kind),
                );
            }
            if wanted != "postgres" {
                return error(501, "not_implemented", "this call is not available yet");
            }
            if method != "GET" || segments.len() != 3 {
                return error(405, "invalid", "GET /v1/postgres/{name}");
            }
            let owner = query.split('&').any(|p| p == "role=owner");
            let (user, password) = if owner {
                (&binding.owner_user, &binding.owner_password)
            } else {
                (&binding.user, &binding.password)
            };
            (
                200,
                json!({
                    "connection_string": format!(
                        "postgres://{user}:{password}@{}:5432/{}?sslmode=disable",
                        binding.name, binding.database
                    ),
                    "host": binding.name,
                    "port": 5432,
                    "database": binding.database,
                    "user": user,
                    "password": password,
                }),
            )
        }
        _ => error(404, "not_found", "unknown call"),
    }
}
