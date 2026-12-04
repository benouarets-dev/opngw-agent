//! Queues (opngw ADR-0090, like Cloudflare Queues): `…/queue/{name}/messages` (send),
//! `…/pull` and `…/ack` (pull consumers), as statements on the environment's queue database.
//! The control plane delivers to push consumers and moves dead messages; the proxy only sends,
//! leases and settles.

use base64::Engine as _;
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde_json::{Value, json};

use super::{Body, Caller, Failure, json_response};
use crate::bindings::Binding;

/// Statements that create the queue database's tables (version 1).
pub(crate) const SCHEMA: [&str; 6] = [
    "CREATE TABLE IF NOT EXISTS opngw_meta (name TEXT PRIMARY KEY, value TEXT NOT NULL)",
    "INSERT OR IGNORE INTO opngw_meta (name, value) VALUES ('schema', 'queues/1')",
    "CREATE TABLE IF NOT EXISTS queues (name TEXT PRIMARY KEY, retries INTEGER NOT NULL DEFAULT 3, retry_delay_ms INTEGER NOT NULL DEFAULT 0, delivery_delay_ms INTEGER NOT NULL DEFAULT 0, retention_ms INTEGER NOT NULL DEFAULT 345600000, dead_letter TEXT)",
    "CREATE TABLE IF NOT EXISTS messages (seq INTEGER PRIMARY KEY, queue TEXT NOT NULL, id TEXT NOT NULL UNIQUE, body BLOB NOT NULL, content_type TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, enqueued_at INTEGER NOT NULL, visible_at INTEGER NOT NULL, lease TEXT, lease_until INTEGER, dead INTEGER NOT NULL DEFAULT 0)",
    "CREATE INDEX IF NOT EXISTS messages_queue ON messages (queue, dead, visible_at)",
    "CREATE INDEX IF NOT EXISTS messages_lease ON messages (lease) WHERE lease IS NOT NULL",
];

/// Largest message (Cloudflare's limit).
const MAX_MESSAGE: usize = 128 << 10;
/// Largest batch of a send, and most messages in it.
const MAX_BATCH_BYTES: usize = 256 << 10;
const MAX_BATCH: usize = 100;
/// Longest delay of a message.
const MAX_DELAY_SECONDS: u64 = 12 * 3600;
/// Largest request (a batch of bytes in base64 with its JSON).
const MAX_REQUEST: usize = 1 << 20;
/// Default and longest visibility timeout of a pull.
const VISIBILITY_MS: u64 = 30_000;
const MAX_VISIBILITY_MS: u64 = 12 * 3600 * 1000;

/// Stores the messages of `json_each(?3)` (`{"id", "body": <hex>, "content_type", "delay_ms"}`)
/// in queue ?1 at ?2; the queue's delivery delay applies to those without their own.
pub(crate) const SEND: &str = "INSERT INTO messages (queue, id, body, content_type, enqueued_at, visible_at) SELECT ?1, value ->> '$.id', unhex(value ->> '$.body'), value ->> '$.content_type', ?2, ?2 + coalesce(value ->> '$.delay_ms', (SELECT delivery_delay_ms FROM queues WHERE name = ?1), 0) FROM json_each(?3)";
/// Marks the messages of queue ?1 dead whose lease ran out at ?2 after their last attempt.
pub(crate) const EXPIRE: &str = "UPDATE messages SET dead = 1, lease = NULL, lease_until = NULL WHERE queue = ?1 AND dead = 0 AND lease_until IS NOT NULL AND lease_until <= ?2 AND attempts > coalesce((SELECT retries FROM queues WHERE name = ?1), 3)";
/// Leases up to ?5 visible messages of queue ?1 at ?2 as ?3 until ?4, in the order they were sent.
pub(crate) const LEASE: &str = "UPDATE messages SET lease = ?3, lease_until = ?4, attempts = attempts + 1 WHERE seq IN (SELECT seq FROM messages WHERE queue = ?1 AND dead = 0 AND visible_at <= ?2 AND (lease_until IS NULL OR lease_until <= ?2) ORDER BY seq LIMIT ?5)";
/// The messages of lease ?1.
pub(crate) const LEASED: &str = "SELECT id, body, content_type, attempts, enqueued_at FROM messages WHERE lease = ?1 ORDER BY seq";
/// Deletes the messages `json_each(?2)` (`{"id", "lease"}`) of queue ?1 that still hold their lease.
pub(crate) const ACK: &str = "DELETE FROM messages WHERE queue = ?1 AND seq IN (SELECT m.seq FROM messages AS m JOIN json_each(?2) AS j ON m.id = j.value ->> '$.id' AND m.lease = j.value ->> '$.lease')";
/// Makes the messages `json_each(?3)` (`{"id", "lease", "delay_ms"}`) of queue ?1 visible again
/// at ?2 plus their delay (else the queue's retry delay); dead after their last attempt.
pub(crate) const RETRY: &str = "UPDATE messages SET lease = NULL, lease_until = NULL, visible_at = ?2 + coalesce(j.value ->> '$.delay_ms', (SELECT retry_delay_ms FROM queues WHERE name = ?1), 0), dead = (messages.attempts > coalesce((SELECT retries FROM queues WHERE name = ?1), 3)) FROM json_each(?3) AS j WHERE messages.queue = ?1 AND messages.id = j.value ->> '$.id' AND messages.lease = j.value ->> '$.lease'";

/// `…/queue/{name}/{rest}`.
pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    if !matches!(rest, "messages" | "pull" | "ack") {
        return Err(super::unknown());
    }
    if request.method() != Method::POST {
        return Err(super::method_not_allowed("POST"));
    }
    let body = super::read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            super::Read::TooLarge => Failure::new(413, "too_large", "the request is too large"),
            super::Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let input: Value = serde_json::from_slice(&body)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| Failure::invalid("the body is a JSON object"))?;
    match rest {
        "messages" => send(caller, binding, &input).await,
        "pull" => pull(caller, binding, &input).await,
        _ => ack(caller, binding, &input).await,
    }
}

/// A message's stored bytes from its JSON form.
pub(crate) fn encode(body: &Value, content_type: &str) -> Result<Vec<u8>, Failure> {
    match content_type {
        "json" => Ok(body.to_string().into_bytes()),
        "text" => body
            .as_str()
            .map(|t| t.as_bytes().to_vec())
            .ok_or_else(|| Failure::invalid("a text message's body is a string")),
        "bytes" => body
            .as_str()
            .and_then(|t| base64::engine::general_purpose::STANDARD.decode(t).ok())
            .ok_or_else(|| Failure::invalid("a bytes message's body is base64")),
        _ => Err(Failure::invalid(
            "content_type is json, text or bytes (v8 exists only inside V8)",
        )),
    }
}

/// A message's JSON form from its stored bytes.
pub(crate) fn decode(bytes: &[u8], content_type: &str) -> Value {
    match content_type {
        "json" => serde_json::from_slice(bytes).unwrap_or(Value::Null),
        "text" => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        _ => Value::String(base64::engine::general_purpose::STANDARD.encode(bytes)),
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// `POST …/messages` with `{"messages": [{"body", "content_type", "delay_seconds"}]}`.
async fn send(
    caller: &Caller,
    binding: &Binding,
    input: &Value,
) -> Result<Response<Body>, Failure> {
    let messages = input["messages"]
        .as_array()
        .filter(|m| !m.is_empty())
        .ok_or_else(|| Failure::invalid("messages is a list of 1 to 100 messages"))?;
    if messages.len() > MAX_BATCH {
        return Err(Failure::new(
            413,
            "too_large",
            "a batch has at most 100 messages",
        ));
    }
    let mut rows = Vec::with_capacity(messages.len());
    let mut ids = Vec::with_capacity(messages.len());
    let mut total = 0;
    for message in messages {
        let content_type = message["content_type"].as_str().unwrap_or("json");
        let bytes = encode(&message["body"], content_type)?;
        if bytes.len() > MAX_MESSAGE {
            return Err(Failure::new(
                413,
                "too_large",
                "a message has at most 128 KiB",
            ));
        }
        total += bytes.len();
        let delay = match &message["delay_seconds"] {
            Value::Null => None,
            value => Some(
                value
                    .as_u64()
                    .filter(|d| *d <= MAX_DELAY_SECONDS)
                    .ok_or_else(|| Failure::invalid("delay_seconds is 0 to 43200"))?,
            ),
        };
        let id = uuid::Uuid::new_v4().simple().to_string();
        rows.push(json!({
            "id": id,
            "body": hex(&bytes),
            "content_type": content_type,
            "delay_ms": delay.map(|d| d * 1000),
        }));
        ids.push(id);
    }
    if total > MAX_BATCH_BYTES {
        return Err(Failure::new(
            413,
            "too_large",
            "a batch has at most 256 KiB",
        ));
    }
    super::transaction(
        caller,
        binding,
        &SCHEMA,
        vec![json!({
            "sql": SEND,
            "params": [binding.name, super::now_ms(), Value::Array(rows).to_string()],
        })],
    )
    .await?;
    crate::queue_signal::sent(&caller.env.id, &binding.name);
    Ok(json_response(200, &json!({ "ids": ids })))
}

/// `POST …/pull` with `{"batch_size", "visibility_timeout_ms"}`.
async fn pull(
    caller: &Caller,
    binding: &Binding,
    input: &Value,
) -> Result<Response<Body>, Failure> {
    let size = match &input["batch_size"] {
        Value::Null => 10,
        v => v
            .as_u64()
            .filter(|n| (1..=100).contains(n))
            .ok_or_else(|| Failure::invalid("batch_size is 1 to 100"))?,
    };
    let visibility = match &input["visibility_timeout_ms"] {
        Value::Null => VISIBILITY_MS,
        v => v
            .as_u64()
            .filter(|n| (1..=MAX_VISIBILITY_MS).contains(n))
            .ok_or_else(|| Failure::invalid("visibility_timeout_ms is 1 to 43200000"))?,
    };
    let now = super::now_ms();
    let lease = uuid::Uuid::new_v4().simple().to_string();
    let until = now.saturating_add(i64::try_from(visibility).unwrap_or(i64::MAX));
    let results = super::transaction(
        caller,
        binding,
        &SCHEMA,
        vec![
            json!({ "sql": EXPIRE, "params": [binding.name, now] }),
            json!({ "sql": LEASE, "params": [binding.name, now, lease, until, size] }),
            json!({ "sql": LEASED, "params": [lease] }),
        ],
    )
    .await?;
    let messages: Vec<Value> = results
        .get(2)
        .and_then(|r| r["rows"].as_array())
        .into_iter()
        .flatten()
        .filter_map(Value::as_array)
        .map(|row| {
            let id = row.first().and_then(Value::as_str).unwrap_or_default();
            let content_type = row.get(2).and_then(Value::as_str).unwrap_or("json");
            let bytes = row.get(1).and_then(super::blob).unwrap_or_default();
            json!({
                "id": id,
                "lease_id": format!("{lease}.{id}"),
                "timestamp": row.get(4).cloned().unwrap_or(Value::Null),
                "attempts": row.get(3).cloned().unwrap_or(Value::Null),
                "content_type": content_type,
                "body": decode(&bytes, content_type),
            })
        })
        .collect();
    Ok(json_response(200, &json!({ "messages": messages })))
}

/// `{"id", "lease"}` of a `lease_id`.
fn lease_of(lease_id: &Value) -> Result<(String, String), Failure> {
    lease_id
        .as_str()
        .and_then(|l| l.split_once('.'))
        .map(|(lease, id)| (id.to_owned(), lease.to_owned()))
        .ok_or_else(|| Failure::invalid("not a lease_id of a pull"))
}

/// `POST …/ack` with `{"acks": [lease_id], "retries": [{"lease_id", "delay_seconds"}]}`.
async fn ack(caller: &Caller, binding: &Binding, input: &Value) -> Result<Response<Body>, Failure> {
    let empty = Vec::new();
    let acks = input["acks"].as_array().unwrap_or(&empty);
    let retries = input["retries"].as_array().unwrap_or(&empty);
    if acks.len() + retries.len() > 1000 {
        return Err(Failure::invalid("at most 1000 acks and retries at once"));
    }
    let deletions: Vec<Value> = acks
        .iter()
        .map(|a| lease_of(a).map(|(id, lease)| json!({ "id": id, "lease": lease })))
        .collect::<Result<_, _>>()?;
    let returns: Vec<Value> = retries
        .iter()
        .map(|r| {
            let (id, lease) = lease_of(&r["lease_id"])?;
            let delay = match &r["delay_seconds"] {
                Value::Null => None,
                v => Some(
                    v.as_u64()
                        .filter(|d| *d <= MAX_DELAY_SECONDS)
                        .ok_or_else(|| Failure::invalid("delay_seconds is 0 to 43200"))?
                        * 1000,
                ),
            };
            Ok(json!({ "id": id, "lease": lease, "delay_ms": delay }))
        })
        .collect::<Result<_, Failure>>()?;
    let results = super::transaction(
        caller,
        binding,
        &SCHEMA,
        vec![
            json!({ "sql": ACK, "params": [binding.name, Value::Array(deletions).to_string()] }),
            json!({ "sql": RETRY, "params": [binding.name, super::now_ms(), Value::Array(returns).to_string()] }),
        ],
    )
    .await?;
    let changes = |i: usize| {
        results
            .get(i)
            .and_then(|r| r["meta"]["changes"].as_u64())
            .unwrap_or(0)
    };
    Ok(json_response(
        200,
        &json!({ "acked": changes(0), "retried": changes(1) }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_keep_their_content_type() {
        let json_body = json!({ "a": [1, "x"] });
        let bytes = encode(&json_body, "json").unwrap_or_default();
        assert_eq!(decode(&bytes, "json"), json_body);
        let text = encode(&json!("hällo"), "text").unwrap_or_default();
        assert_eq!(decode(&text, "text"), json!("hällo"));
        let raw = encode(&json!("AAEC"), "bytes").unwrap_or_default();
        assert_eq!(raw, [0, 1, 2]);
        assert_eq!(decode(&raw, "bytes"), json!("AAEC"));
        assert!(encode(&json!(1), "text").is_err());
        assert!(encode(&json!("x"), "v8").is_err());
        assert_eq!(hex(&[0, 255, 16]), "00ff10");
    }
}
