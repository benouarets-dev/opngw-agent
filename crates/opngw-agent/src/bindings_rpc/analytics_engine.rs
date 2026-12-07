//! Analytics Engine (opngw ADR-0140, like Workers Analytics Engine):
//! `POST …/analytics_engine/{name}/write` with `{"data_points": [{"blobs", "doubles",
//! "indexes"}]}` → `204`. Every point is checked with Cloudflare's limits and written, in one
//! transaction, into the `data_points` table of the tenant's analytics database under the
//! binding's dataset.

use base64::Engine as _;
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde_json::{Value, json};

use super::{Body, Caller, Failure, Read, empty, read_limited};
use crate::bindings::Binding;

/// The table of every analytics database (the control plane creates the same).
pub(crate) const SCHEMA: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS data_points (dataset TEXT NOT NULL, timestamp INTEGER NOT NULL, \
     index1 TEXT NOT NULL DEFAULT '', \
     blob1 TEXT NOT NULL DEFAULT '', blob2 TEXT NOT NULL DEFAULT '', blob3 TEXT NOT NULL DEFAULT '', \
     blob4 TEXT NOT NULL DEFAULT '', blob5 TEXT NOT NULL DEFAULT '', blob6 TEXT NOT NULL DEFAULT '', \
     blob7 TEXT NOT NULL DEFAULT '', blob8 TEXT NOT NULL DEFAULT '', blob9 TEXT NOT NULL DEFAULT '', \
     blob10 TEXT NOT NULL DEFAULT '', blob11 TEXT NOT NULL DEFAULT '', blob12 TEXT NOT NULL DEFAULT '', \
     blob13 TEXT NOT NULL DEFAULT '', blob14 TEXT NOT NULL DEFAULT '', blob15 TEXT NOT NULL DEFAULT '', \
     blob16 TEXT NOT NULL DEFAULT '', blob17 TEXT NOT NULL DEFAULT '', blob18 TEXT NOT NULL DEFAULT '', \
     blob19 TEXT NOT NULL DEFAULT '', blob20 TEXT NOT NULL DEFAULT '', \
     double1 REAL NOT NULL DEFAULT 0, double2 REAL NOT NULL DEFAULT 0, double3 REAL NOT NULL DEFAULT 0, \
     double4 REAL NOT NULL DEFAULT 0, double5 REAL NOT NULL DEFAULT 0, double6 REAL NOT NULL DEFAULT 0, \
     double7 REAL NOT NULL DEFAULT 0, double8 REAL NOT NULL DEFAULT 0, double9 REAL NOT NULL DEFAULT 0, \
     double10 REAL NOT NULL DEFAULT 0, double11 REAL NOT NULL DEFAULT 0, double12 REAL NOT NULL DEFAULT 0, \
     double13 REAL NOT NULL DEFAULT 0, double14 REAL NOT NULL DEFAULT 0, double15 REAL NOT NULL DEFAULT 0, \
     double16 REAL NOT NULL DEFAULT 0, double17 REAL NOT NULL DEFAULT 0, double18 REAL NOT NULL DEFAULT 0, \
     double19 REAL NOT NULL DEFAULT 0, double20 REAL NOT NULL DEFAULT 0)",
    "CREATE INDEX IF NOT EXISTS data_points_time ON data_points (dataset, timestamp)",
    "CREATE INDEX IF NOT EXISTS data_points_index ON data_points (dataset, index1, timestamp)",
];

/// Cloudflare's limits.
const MAX_BLOBS: usize = 20;
const MAX_DOUBLES: usize = 20;
const MAX_INDEXES: usize = 1;
const MAX_INDEX_BYTES: usize = 96;
const MAX_BLOB_BYTES: usize = 16_000;
/// Data points of one request (Cloudflare's limit per Worker invocation).
const MAX_POINTS: usize = 250;
/// Largest request.
const MAX_REQUEST: usize = 8 << 20;

/// `…/analytics_engine/{name}/{rest}`.
pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    if rest != "write" {
        return Err(super::unknown());
    }
    if request.method() != Method::POST {
        return Err(super::method_not_allowed("POST"));
    }
    let dataset = serde_json::from_str::<Value>(&binding.settings)
        .ok()
        .and_then(|s| s["dataset"].as_str().map(str::to_owned))
        .filter(|d| !d.is_empty())
        .ok_or_else(|| {
            Failure::unavailable("the binding names no dataset; redeploy the environment")
        })?;
    if binding.database_id.is_empty() {
        return Err(Failure::unavailable(
            "the tenant has no analytics database; redeploy the environment",
        ));
    }
    let body = read_limited(request.into_body(), MAX_REQUEST)
        .await
        .map_err(|e| match e {
            Read::TooLarge => Failure::new(413, "too_large", "the request is larger than 8 MiB"),
            Read::Failed(e) => Failure::invalid(format!("cannot read the request: {e}")),
        })?;
    let body: Value = serde_json::from_slice(&body)
        .map_err(|_| Failure::invalid("the body is {\"data_points\": [...]}"))?;
    let points = body["data_points"]
        .as_array()
        .ok_or_else(|| Failure::invalid("the body is {\"data_points\": [...]}"))?;
    if points.is_empty() || points.len() > MAX_POINTS {
        return Err(Failure::invalid(format!(
            "1 to {MAX_POINTS} data points per request"
        )));
    }
    let now = super::now_ms();
    let mut statements = Vec::with_capacity(points.len());
    for point in points {
        statements.push(insert(&dataset, now, &check(point)?));
    }
    super::transaction(caller, binding, &SCHEMA, statements).await?;
    Response::builder()
        .status(204)
        .body(empty())
        .map_err(|e| Failure::invalid(e.to_string()))
}

/// A checked data point: index, blobs and doubles as stored.
#[derive(Debug, PartialEq)]
pub(crate) struct Point {
    index: String,
    blobs: Vec<String>,
    doubles: Vec<f64>,
}

/// The text of a blob or index: a string, `{"base64": …}` (bytes, stored as UTF-8 with
/// replacement characters) or `null` (empty); also its size in bytes as written.
fn text(value: &Value, what: &str) -> Result<(String, usize), Failure> {
    match value {
        Value::Null => Ok((String::new(), 0)),
        Value::String(s) => Ok((s.clone(), s.len())),
        Value::Object(map) => {
            let bytes = map
                .get("base64")
                .and_then(Value::as_str)
                .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b).ok())
                .ok_or_else(|| {
                    Failure::invalid(format!(
                        "writeDataPoint(): {what} is a string, {{\"base64\": …}} or null"
                    ))
                })?;
            let size = bytes.len();
            Ok((String::from_utf8_lossy(&bytes).into_owned(), size))
        }
        _ => Err(Failure::invalid(format!(
            "writeDataPoint(): {what} is a string, {{\"base64\": …}} or null"
        ))),
    }
}

/// Checks a data point with Cloudflare's limits and messages.
pub(crate) fn check(point: &Value) -> Result<Point, Failure> {
    if !point.is_object() {
        return Err(Failure::invalid(
            "writeDataPoint(): a data point is an object",
        ));
    }
    let list = |key: &str| -> Result<Vec<Value>, Failure> {
        match &point[key] {
            Value::Null => Ok(Vec::new()),
            Value::Array(a) => Ok(a.clone()),
            _ => Err(Failure::invalid(format!(
                "writeDataPoint(): {key} is an array"
            ))),
        }
    };
    let (blobs, doubles, indexes) = (list("blobs")?, list("doubles")?, list("indexes")?);
    if doubles.len() > MAX_DOUBLES {
        return Err(Failure::invalid(format!(
            "writeDataPoint(): Maximum of {MAX_DOUBLES} doubles supported."
        )));
    }
    if blobs.len() > MAX_BLOBS {
        return Err(Failure::invalid(format!(
            "writeDataPoint(): Maximum of {MAX_BLOBS} blobs supported."
        )));
    }
    if indexes.len() > MAX_INDEXES {
        return Err(Failure::invalid(format!(
            "writeDataPoint(): Maximum of {MAX_INDEXES} indexes supported."
        )));
    }
    let mut size = 0;
    let mut texts = Vec::with_capacity(blobs.len());
    for blob in &blobs {
        let (t, n) = text(blob, "a blob")?;
        size += n;
        texts.push(t);
    }
    if size > MAX_BLOB_BYTES {
        return Err(Failure::invalid(format!(
            "writeDataPoint(): Cumulative size of blobs exceeds {MAX_BLOB_BYTES} bytes)."
        )));
    }
    let index = match indexes.first() {
        Some(v) => {
            let (t, n) = text(v, "an index")?;
            if n > MAX_INDEX_BYTES {
                return Err(Failure::invalid(format!(
                    "writeDataPoint(): Size of indexes[0] exceeds {MAX_INDEX_BYTES} bytes)."
                )));
            }
            t
        }
        None => String::new(),
    };
    let doubles = doubles
        .iter()
        .map(|d| {
            d.as_f64()
                .filter(|f| f.is_finite())
                .ok_or_else(|| Failure::invalid("writeDataPoint(): doubles are finite numbers"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Point {
        index,
        blobs: texts,
        doubles,
    })
}

/// The statement that stores a point; every value is bound.
fn insert(dataset: &str, now: i64, point: &Point) -> Value {
    let mut columns = vec!["dataset", "timestamp", "index1"];
    let mut params = vec![json!(dataset), json!(now), json!(point.index)];
    let blob_names: Vec<String> = (1..=point.blobs.len())
        .map(|i| format!("blob{i}"))
        .collect();
    let double_names: Vec<String> = (1..=point.doubles.len())
        .map(|i| format!("double{i}"))
        .collect();
    columns.extend(blob_names.iter().map(String::as_str));
    columns.extend(double_names.iter().map(String::as_str));
    params.extend(point.blobs.iter().map(|b| json!(b)));
    params.extend(point.doubles.iter().map(|d| json!(d)));
    let marks = vec!["?"; columns.len()].join(", ");
    json!({
        "sql": format!("INSERT INTO data_points ({}) VALUES ({marks})", columns.join(", ")),
        "params": params,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(point: &Value) -> String {
        check(point).unwrap_err().message().to_owned()
    }

    #[test]
    fn cloudflare_limits_and_messages() {
        let ok = check(&json!({"blobs": ["a", null, {"base64": "aGk="}], "doubles": [1, 2.5], "indexes": ["k"]})).unwrap();
        assert_eq!(ok.blobs, vec!["a", "", "hi"]);
        assert_eq!(ok.doubles, vec![1.0, 2.5]);
        assert_eq!(ok.index, "k");
        assert_eq!(check(&json!({})).unwrap().index, "");
        assert_eq!(
            message(&json!({"blobs": vec!["x"; 21]})),
            "writeDataPoint(): Maximum of 20 blobs supported."
        );
        assert_eq!(
            message(&json!({"doubles": vec![1; 21]})),
            "writeDataPoint(): Maximum of 20 doubles supported."
        );
        assert_eq!(
            message(&json!({"indexes": ["a", "b"]})),
            "writeDataPoint(): Maximum of 1 indexes supported."
        );
        assert_eq!(
            message(&json!({"indexes": ["x".repeat(97)]})),
            "writeDataPoint(): Size of indexes[0] exceeds 96 bytes)."
        );
        assert_eq!(
            message(&json!({"blobs": ["x".repeat(8000), "y".repeat(8001)]})),
            "writeDataPoint(): Cumulative size of blobs exceeds 16000 bytes)."
        );
        assert!(message(&json!({"doubles": ["1"]})).contains("numbers"));
    }

    #[test]
    fn inserts_bind_every_value() {
        let point =
            check(&json!({"blobs": ["'); DROP TABLE data_points; --"], "doubles": [3]})).unwrap();
        let statement = insert("events", 7, &point);
        assert_eq!(
            statement["sql"],
            "INSERT INTO data_points (dataset, timestamp, index1, blob1, double1) VALUES (?, ?, ?, ?, ?)"
        );
        assert_eq!(statement["params"][3], "'); DROP TABLE data_points; --");
    }
}
