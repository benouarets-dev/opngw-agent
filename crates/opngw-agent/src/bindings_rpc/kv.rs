//! KV namespaces (opngw ADR-0090, like Workers KV): `…/kv/{name}/values/{key}` and
//! `…/kv/{name}/keys`, translated into statements on the namespace's SQLite database.
//!
//! Reads go to the database, so they see every write before them; `cache_ttl` lets this proxy
//! keep a value (or its absence) for that long, as Workers' `cacheTtl` does.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use hyper::body::Incoming;
use hyper::header::CONTENT_TYPE;
use hyper::{Method, Request, Response};
use opngw_storage::sigv4;
use serde_json::{Value, json};

use super::{Body, Caller, Failure, full, json_response};
use crate::bindings::Binding;

/// Statements that create the namespace's tables (version 1).
pub(crate) const SCHEMA: [&str; 4] = [
    "CREATE TABLE IF NOT EXISTS opngw_meta (name TEXT PRIMARY KEY, value TEXT NOT NULL)",
    "INSERT OR IGNORE INTO opngw_meta (name, value) VALUES ('schema', 'kv/1')",
    "CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value BLOB NOT NULL, metadata TEXT, expiration INTEGER, updated_at INTEGER NOT NULL)",
    "CREATE INDEX IF NOT EXISTS kv_expiration ON kv (expiration) WHERE expiration IS NOT NULL",
];

/// Longest key in bytes (Workers KV's limit).
const MAX_KEY: usize = 512;
/// Largest value (the database node takes 4 MiB per request, values travel in base64).
const MAX_VALUE: usize = 2 << 20;
/// Largest metadata, serialized.
const MAX_METADATA: usize = 1024;
/// An expiration lies at least this far ahead.
const MIN_TTL: i64 = 60;
/// Shortest `cache_ttl` (Workers KV's minimum).
const MIN_CACHE_TTL: u64 = 30;
/// Most bytes of values this proxy caches, and the largest value it caches.
const CACHE_BYTES: usize = 64 << 20;
const CACHE_VALUE: usize = 1 << 20;
/// Expired keys a write deletes.
const SWEEP: &str = "DELETE FROM kv WHERE rowid IN (SELECT rowid FROM kv WHERE expiration IS NOT NULL AND expiration <= ?1 LIMIT 100)";
/// Header of the metadata's JSON, percent-encoded.
const METADATA_HEADER: &str = "x-opngw-kv-metadata";
/// Header of the expiration, seconds since the epoch.
const EXPIRATION_HEADER: &str = "x-opngw-kv-expiration";

/// `…/kv/{name}/{rest}`.
pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let query = request.uri().query().unwrap_or("").to_owned();
    if rest == "keys" {
        if request.method() != Method::GET {
            return Err(super::method_not_allowed("GET"));
        }
        return list(caller, binding, &query).await;
    }
    let Some(raw) = rest.strip_prefix("values/") else {
        return Err(super::unknown());
    };
    let key = String::from_utf8(sigv4::percent_decode(raw))
        .map_err(|_| Failure::invalid("the key is not UTF-8"))?;
    if key.is_empty() || key.len() > MAX_KEY {
        return Err(Failure::new(413, "too_large", "a key has 1 to 512 bytes"));
    }
    if key.contains('\0') {
        return Err(Failure::invalid("a key holds no NUL character"));
    }
    match *request.method() {
        Method::GET => get(caller, binding, &key, &query).await,
        Method::PUT => put(request, caller, binding, &key, &query).await,
        Method::DELETE => delete(caller, binding, &key).await,
        _ => Err(super::method_not_allowed("GET, PUT, DELETE")),
    }
}

fn parameters(query: &str) -> HashMap<String, String> {
    url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect()
}

fn number<T: std::str::FromStr>(
    parameters: &HashMap<String, String>,
    name: &str,
) -> Result<Option<T>, Failure> {
    parameters
        .get(name)
        .map(|v| {
            v.parse::<T>()
                .map_err(|_| Failure::invalid(format!("{name} is a whole number")))
        })
        .transpose()
}

fn now_seconds() -> i64 {
    super::now_ms() / 1000
}

/// A value as the cache and the answer hold it.
#[derive(Debug, Clone)]
struct Entry {
    value: Bytes,
    metadata: Option<String>,
    expiration: Option<i64>,
}

#[derive(Default)]
struct Cache {
    entries: HashMap<(String, String), (Instant, Option<Entry>)>,
    bytes: usize,
}

/// A cache hit: the value, or `None` when the key had none.
struct Hit(Option<Entry>);

static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Default::default);

impl Cache {
    /// The cached answer: a value or that there is none.
    fn get(&mut self, at: &(String, String)) -> Option<Hit> {
        let (until, entry) = self.entries.get(at)?;
        if *until <= Instant::now() {
            self.remove(at);
            return None;
        }
        Some(Hit(entry.clone()))
    }

    fn remove(&mut self, at: &(String, String)) {
        if let Some((_, Some(entry))) = self.entries.remove(at) {
            self.bytes -= entry.value.len();
        }
    }

    fn put(&mut self, at: (String, String), ttl: Duration, entry: Option<Entry>) {
        let size = entry.as_ref().map_or(0, |e| e.value.len());
        if size > CACHE_VALUE {
            return;
        }
        self.remove(&at);
        if self.bytes + size > CACHE_BYTES {
            let now = Instant::now();
            let expired: Vec<_> = self
                .entries
                .iter()
                .filter(|(_, (until, _))| *until <= now)
                .map(|(k, _)| k.clone())
                .collect();
            for k in expired {
                self.remove(&k);
            }
            if self.bytes + size > CACHE_BYTES {
                return;
            }
        }
        self.bytes += size;
        self.entries.insert(at, (Instant::now() + ttl, entry));
    }
}

fn cache() -> std::sync::MutexGuard<'static, Cache> {
    CACHE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `GET …/values/{key}?cache_ttl=`.
async fn get(
    caller: &Caller,
    binding: &Binding,
    key: &str,
    query: &str,
) -> Result<Response<Body>, Failure> {
    let parameters = parameters(query);
    let ttl = number::<u64>(&parameters, "cache_ttl")?;
    if ttl.is_some_and(|t| t < MIN_CACHE_TTL) {
        return Err(Failure::invalid("cache_ttl is at least 30 seconds"));
    }
    let at = (binding.database_id.clone(), key.to_owned());
    let now = now_seconds();
    let cached = ttl.and_then(|_| cache().get(&at));
    let entry = if let Some(Hit(entry)) = cached {
        entry.filter(|e| e.expiration.is_none_or(|x| x > now))
    } else {
        let results = super::transaction(
            caller,
            binding,
            &SCHEMA,
            vec![json!({
                "sql": "SELECT value, metadata, expiration FROM kv WHERE key = ?1 AND (expiration IS NULL OR expiration > ?2)",
                "params": [key, now],
            })],
        )
        .await?;
        let entry = results
            .first()
            .and_then(|r| r["rows"].as_array())
            .and_then(|rows| rows.first())
            .and_then(Value::as_array)
            .map(|row| Entry {
                value: Bytes::from(row.first().and_then(super::blob).unwrap_or_default()),
                metadata: row.get(1).and_then(Value::as_str).map(str::to_owned),
                expiration: row.get(2).and_then(Value::as_i64),
            });
        if let Some(ttl) = ttl {
            cache().put(at, Duration::from_secs(ttl), entry.clone());
        }
        entry
    };
    let Some(entry) = entry else {
        return Err(Failure::new(404, "key_not_found", "no such key"));
    };
    let mut builder = Response::builder()
        .status(200)
        .header(CONTENT_TYPE, "application/octet-stream");
    if let Some(metadata) = &entry.metadata {
        builder = builder.header(
            METADATA_HEADER,
            sigv4::uri_encode(metadata.as_bytes(), true),
        );
    }
    if let Some(expiration) = entry.expiration {
        builder = builder.header(EXPIRATION_HEADER, expiration.to_string());
    }
    builder
        .body(full(entry.value))
        .map_err(|e| Failure::unavailable(e.to_string()))
}

/// `PUT …/values/{key}?expiration=&expiration_ttl=` with the value as the body and the metadata
/// in [`METADATA_HEADER`].
async fn put(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    key: &str,
    query: &str,
) -> Result<Response<Body>, Failure> {
    let parameters = parameters(query);
    let now = now_seconds();
    let expiration = match (
        number::<i64>(&parameters, "expiration")?,
        number::<i64>(&parameters, "expiration_ttl")?,
    ) {
        (Some(_), Some(_)) => {
            return Err(Failure::invalid(
                "give expiration or expiration_ttl, not both",
            ));
        }
        (Some(at), None) => Some(at),
        (None, Some(ttl)) => Some(now.saturating_add(ttl)),
        (None, None) => None,
    };
    if expiration.is_some_and(|at| at < now + MIN_TTL) {
        return Err(Failure::invalid(
            "an expiration lies at least 60 seconds ahead",
        ));
    }
    let metadata = match request.headers().get(METADATA_HEADER) {
        None => None,
        Some(header) => {
            let text = header
                .to_str()
                .ok()
                .and_then(|h| String::from_utf8(sigv4::percent_decode(h)).ok())
                .ok_or_else(|| Failure::invalid("the metadata is not UTF-8"))?;
            let value: Value = serde_json::from_str(&text)
                .map_err(|_| Failure::invalid("the metadata is not JSON"))?;
            let text = value.to_string();
            if text.len() > MAX_METADATA {
                return Err(Failure::new(
                    413,
                    "too_large",
                    "metadata has at most 1024 bytes",
                ));
            }
            Some(text)
        }
    };
    let value = super::read_limited(request.into_body(), MAX_VALUE)
        .await
        .map_err(|e| match e {
            super::Read::TooLarge => Failure::new(413, "too_large", "a value has at most 2 MiB"),
            super::Read::Failed(e) => Failure::invalid(format!("cannot read the value: {e}")),
        })?;
    let encoded = base64::engine::general_purpose::STANDARD.encode(&value);
    cache().remove(&(binding.database_id.clone(), key.to_owned()));
    super::transaction(
        caller,
        binding,
        &SCHEMA,
        vec![
            json!({
                "sql": "INSERT INTO kv (key, value, metadata, expiration, updated_at) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (key) DO UPDATE SET value = excluded.value, metadata = excluded.metadata, expiration = excluded.expiration, updated_at = excluded.updated_at",
                "params": [key, { "blob": encoded }, metadata, expiration, super::now_ms()],
            }),
            json!({ "sql": SWEEP, "params": [now] }),
        ],
    )
    .await?;
    Ok(no_content())
}

/// `DELETE …/values/{key}`.
async fn delete(caller: &Caller, binding: &Binding, key: &str) -> Result<Response<Body>, Failure> {
    cache().remove(&(binding.database_id.clone(), key.to_owned()));
    super::transaction(
        caller,
        binding,
        &SCHEMA,
        vec![
            json!({ "sql": "DELETE FROM kv WHERE key = ?1", "params": [key] }),
            json!({ "sql": SWEEP, "params": [now_seconds()] }),
        ],
    )
    .await?;
    Ok(no_content())
}

fn no_content() -> Response<Body> {
    Response::builder()
        .status(204)
        .body(super::empty())
        .unwrap_or_else(|_| Response::new(super::empty()))
}

/// `GET …/keys?prefix=&cursor=&limit=`: keys in the order of their bytes.
async fn list(caller: &Caller, binding: &Binding, query: &str) -> Result<Response<Body>, Failure> {
    let parameters = parameters(query);
    let limit = number::<u32>(&parameters, "limit")?.unwrap_or(1000);
    if !(1..=1000).contains(&limit) {
        return Err(Failure::invalid("limit is 1 to 1000"));
    }
    let prefix = parameters.get("prefix").cloned().unwrap_or_default();
    let after = match parameters.get("cursor").filter(|c| !c.is_empty()) {
        None => String::new(),
        Some(cursor) => base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(cursor)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or_else(|| Failure::invalid("not a cursor of this list"))?,
    };
    let results = super::transaction(
        caller,
        binding,
        &SCHEMA,
        vec![json!({
            "sql": "SELECT key, metadata, expiration FROM kv WHERE key >= ?1 AND key > ?2 AND substr(CAST(key AS BLOB), 1, ?3) = CAST(?1 AS BLOB) AND (expiration IS NULL OR expiration > ?4) ORDER BY key LIMIT ?5",
            "params": [prefix, after, prefix.len(), now_seconds(), limit + 1],
        })],
    )
    .await?;
    let rows = results
        .first()
        .and_then(|r| r["rows"].as_array())
        .cloned()
        .unwrap_or_default();
    let complete = rows.len() <= limit as usize;
    let keys: Vec<Value> = rows
        .iter()
        .take(limit as usize)
        .filter_map(Value::as_array)
        .map(|row| {
            let mut key = json!({ "name": row.first().cloned().unwrap_or(Value::Null) });
            if let Some(expiration) = row.get(2).and_then(Value::as_i64) {
                key["expiration"] = json!(expiration);
            }
            if let Some(metadata) = row
                .get(1)
                .and_then(Value::as_str)
                .and_then(|m| serde_json::from_str::<Value>(m).ok())
            {
                key["metadata"] = metadata;
            }
            key
        })
        .collect();
    let cursor = if complete {
        Value::Null
    } else {
        keys.last()
            .and_then(|k| k["name"].as_str())
            .map_or(Value::Null, |last| {
                Value::String(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(last))
            })
    };
    Ok(json_response(
        200,
        &json!({ "keys": keys, "list_complete": complete, "cursor": cursor }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cache_keeps_entries_for_their_time_and_within_its_size() {
        let mut cache = Cache::default();
        let at = ("db".to_owned(), "k".to_owned());
        let entry = Entry {
            value: Bytes::from_static(b"v"),
            metadata: None,
            expiration: None,
        };
        cache.put(at.clone(), Duration::from_secs(60), Some(entry));
        assert!(cache.get(&at).is_some_and(|hit| hit.0.is_some()));
        assert_eq!(cache.bytes, 1);
        cache.put(at.clone(), Duration::ZERO, None);
        assert!(cache.get(&at).is_none());
        assert_eq!(cache.bytes, 0);
        let big = Entry {
            value: Bytes::from(vec![0; CACHE_VALUE + 1]),
            metadata: None,
            expiration: None,
        };
        cache.put(at.clone(), Duration::from_secs(60), Some(big));
        assert!(cache.get(&at).is_none());
    }
}
