//! Vector indexes like Cloudflare Vectorize (opngw ADR-0126 §4–§7), on pgvector in the
//! environment's own PostgreSQL instance that the binding names as its store. The proxy runs the
//! SQL itself, as the store's owner role, at the instance's address in the environment's network
//! (the runner finds it, as for isolates' PostgreSQL connections, opngw ADR-0121 §11).
//!
//! - `POST /v1/vectorize/{name}/insert` and `…/upsert` with `{"vectors": [{"id", "values",
//!   "namespace"?, "metadata"?}]}` → `{"mutationId", "count", "ids"}`
//! - `POST /v1/vectorize/{name}/query` with `{"vector" | "id", "topK"?, "namespace"?,
//!   "returnValues"?, "returnMetadata"?, "filter"?}` → `{"count", "matches"}`
//! - `POST /v1/vectorize/{name}/get_by_ids` with `{"ids"}` → `{"vectors"}`
//! - `POST /v1/vectorize/{name}/delete_by_ids` with `{"ids"}` → a mutation
//! - `GET /v1/vectorize/{name}` → `{"dimensions", "metric", "vectorCount",
//!   "processedUpToDatetime", "processedUpToMutation"}`
//!
//! Layout in the store: schema `opngw_vectorize`, the catalog `opngw_vectorize.indexes` and a table
//! per index, `opngw_vectorize."<name>"` (`id`, `namespace`, `vector`, `metadata`), with an HNSW
//! index for the metric and a B-tree expression index per metadata index.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde_json::{Map, Value, json};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Postgres, Row, Transaction};

use super::{Body, Caller, Failure, Read, json_response, read_limited};
use crate::bindings::Binding;

/// SQL built from quoted identifiers ([`quote_ident`]), path literals ([`path_literal`]) and
/// constants of this module; every value is a bound parameter.
macro_rules! audited {
    ($($t:tt)*) => {
        sqlx::AssertSqlSafe(format!($($t)*))
    };
}

/// The schema of the indexes in their store.
const SCHEMA: &str = "opngw_vectorize";
/// Most dimensions (Cloudflare's limit).
pub(crate) const MAX_DIMENSIONS: usize = 1536;
/// Most vectors per insert or upsert (Cloudflare's Workers limit).
pub(crate) const MAX_BATCH: usize = 1000;
/// Most ids per `getByIds` / `deleteByIds`.
pub(crate) const MAX_IDS: usize = 1000;
/// Longest id and namespace, in bytes.
const MAX_ID: usize = 64;
/// Largest metadata of one vector (compact JSON).
const MAX_METADATA: usize = 10 << 10;
/// `topK` without and with values or all metadata.
const MAX_TOP_K: u64 = 100;
const MAX_TOP_K_WITH_DATA: u64 = 50;
const DEFAULT_TOP_K: u64 = 5;
/// The compact filter must be shorter.
const MAX_FILTER: usize = 2048;
/// Longest metadata key.
const MAX_KEY: usize = 512;
/// Strings of indexed metadata are returned cut to this many bytes (as Vectorize does).
const INDEXED_STRING: usize = 64;
/// Largest request: a full batch of the largest vectors with metadata.
const MAX_REQUEST: usize = 24 << 20;
/// Statements stop after this (`statement_timeout`).
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);
/// Server connections per binding.
const POOL_SIZE: u32 = 4;
/// Idle server connections close after this.
const IDLE: Duration = Duration::from_mins(5);
/// Time to get a connection.
const ACQUIRE: Duration = Duration::from_secs(10);

/// The index's settings from the binding set (`Binding.settings`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, serde::Deserialize)]
pub(crate) struct Settings {
    #[serde(default)]
    pub dimensions: Option<usize>,
    #[serde(default)]
    pub metric: Option<String>,
    #[serde(default)]
    pub metadata_indexes: BTreeMap<String, String>,
}

/// A distance metric with Vectorize's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Metric {
    Cosine,
    Euclidean,
    DotProduct,
}

impl Metric {
    pub(crate) fn parse(text: Option<&str>) -> Result<Self, Failure> {
        match text.unwrap_or("cosine") {
            "cosine" => Ok(Self::Cosine),
            "euclidean" => Ok(Self::Euclidean),
            "dot-product" => Ok(Self::DotProduct),
            other => Err(Failure::unavailable(format!("unknown metric {other}"))),
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::Euclidean => "euclidean",
            Self::DotProduct => "dot-product",
        }
    }

    const fn operator(self) -> &'static str {
        match self {
            Self::Cosine => "<=>",
            Self::Euclidean => "<->",
            Self::DotProduct => "<#>",
        }
    }

    const fn opclass(self) -> &'static str {
        match self {
            Self::Cosine => "vector_cosine_ops",
            Self::Euclidean => "vector_l2_ops",
            Self::DotProduct => "vector_ip_ops",
        }
    }

    /// Vectorize's score for the operator's value: cosine similarity, L2 distance, negative dot
    /// product.
    fn score(self, distance: &str) -> String {
        match self {
            Self::Cosine => format!("1 - ({distance})"),
            Self::Euclidean | Self::DotProduct => distance.to_owned(),
        }
    }
}

fn unknown() -> Failure {
    Failure::new(404, "unknown_call", "no such call in bindings RPC v1")
}

fn method_not_allowed(allowed: &'static str) -> Failure {
    Failure::new(405, "method_not_allowed", format!("use {allowed}"))
        .with_header("allow", allowed.to_owned())
}

pub(super) async fn serve(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    rest: &str,
) -> Result<Response<Body>, Failure> {
    let call = match rest {
        "" => {
            if request.method() != Method::GET {
                return Err(method_not_allowed("GET"));
            }
            None
        }
        "insert" | "upsert" | "query" | "get_by_ids" | "delete_by_ids" => {
            if request.method() != Method::POST {
                return Err(method_not_allowed("POST"));
            }
            Some(rest)
        }
        _ => return Err(unknown()),
    };
    let input = match call {
        Some(_) => {
            let bytes = read_limited(request.into_body(), MAX_REQUEST)
                .await
                .map_err(|e| match e {
                    Read::TooLarge => Failure::new(413, "too_large", "the request is too large"),
                    Read::Failed(e) => Failure::invalid(e),
                })?;
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|e| Failure::invalid(format!("the body is no JSON: {e}")))?
        }
        None => Value::Null,
    };
    let index = Index::of(caller, binding)?;
    let answer = match call {
        None => index.describe().await?,
        Some("insert") => index.write(&input, false).await?,
        Some("upsert") => index.write(&input, true).await?,
        Some("query") => index.query(&input).await?,
        Some("get_by_ids") => index.get(&input).await?,
        Some(_) => index.delete(&input).await?,
    };
    Ok(json_response(200, &answer))
}

/// One index with the pool of its store.
struct Index {
    pool: PgPool,
    /// `opngw_vectorize` (quoted); tests use a schema of their own.
    schema: String,
    /// Key of the pool (and of the layout known to be in place).
    key: String,
    name: String,
    table: String,
    settings: Settings,
    metric: Metric,
}

/// Pools by store and credential.
static POOLS: LazyLock<Mutex<HashMap<String, PgPool>>> = LazyLock::new(Mutex::default);
/// Indexes whose layout is in place: (pool key, table) → (settings, dimensions).
type Ready = HashMap<(String, String), (Settings, usize)>;
/// Indexes whose layout is in place for their settings.
static READY: LazyLock<Mutex<Ready>> = LazyLock::new(Mutex::default);

impl Index {
    fn of(caller: &Caller, binding: &Binding) -> Result<Self, Failure> {
        let settings: Settings = if binding.settings.is_empty() {
            Settings::default()
        } else {
            serde_json::from_str(&binding.settings)
                .map_err(|e| Failure::unavailable(format!("the binding's settings: {e}")))?
        };
        let metric = Metric::parse(settings.metric.as_deref())?;
        if binding.owner_password.is_empty() || binding.database.is_empty() {
            return Err(Failure::unavailable(
                "the vector index has no credential for its store; redeploy the environment",
            ));
        }
        let instance = caller
            .env
            .postgres_instances
            .iter()
            .find(|i| i.resource == binding.component)
            .or_else(|| {
                caller
                    .env
                    .postgres_instances
                    .iter()
                    .find(|i| i.resource.is_empty() && i.database == binding.database)
            })
            .ok_or_else(|| {
                Failure::unavailable(format!(
                    "the store {} of the vector index does not run",
                    binding.component
                ))
            })?;
        let key = pool_key(&instance.address, binding);
        let pool = {
            let mut pools = POOLS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(pool) = pools.get(&key) {
                pool.clone()
            } else {
                let (host, port) = instance
                    .address
                    .rsplit_once(':')
                    .and_then(|(h, p)| Some((h.to_owned(), p.parse::<u16>().ok()?)))
                    .ok_or_else(|| Failure::unavailable("the store's address is not host:port"))?;
                let options = PgConnectOptions::new()
                    .host(&host)
                    .port(port)
                    .username(&binding.owner_user)
                    .password(&binding.owner_password)
                    .database(&binding.database)
                    .application_name("opngw-vectorize")
                    .options([(
                        "statement_timeout",
                        format!("{}", STATEMENT_TIMEOUT.as_millis()),
                    )]);
                let pool = PgPoolOptions::new()
                    .max_connections(POOL_SIZE)
                    .min_connections(0)
                    .idle_timeout(IDLE)
                    .acquire_timeout(ACQUIRE)
                    .connect_lazy_with(options);
                pools.insert(key.clone(), pool.clone());
                pool
            }
        };
        Ok(Self::new(
            pool,
            key,
            SCHEMA,
            &binding.name,
            settings,
            metric,
        ))
    }

    fn new(
        pool: PgPool,
        key: String,
        schema: &str,
        name: &str,
        settings: Settings,
        metric: Metric,
    ) -> Self {
        let schema = quote_ident(schema);
        Self {
            pool,
            key,
            table: format!("{schema}.{}", quote_ident(name)),
            schema,
            name: name.to_owned(),
            settings,
            metric,
        }
    }

    /// The index's dimensions once its layout is in place; none while no vector fixed them.
    /// Creates the schema, the catalog row, the table and its indexes as needed, rebuilds the
    /// HNSW index after a metric change and refuses changed dimensions (ADR-0126 §4).
    async fn ensure(&self, first: Option<usize>) -> Result<Option<usize>, Failure> {
        let ready_key = (self.key.clone(), self.table.clone());
        if let Some((settings, dimensions)) = READY
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&ready_key)
            && *settings == self.settings
        {
            return Ok(Some(*dimensions));
        }
        let mut tx = self.begin().await?;
        exec(
            &mut tx,
            &format!("CREATE SCHEMA IF NOT EXISTS {}", self.schema),
        )
        .await?;
        exec(
            &mut tx,
            &format!(
                "CREATE TABLE IF NOT EXISTS {}.indexes (name text PRIMARY KEY, \
                 dimensions integer, metric text NOT NULL, mutation bigint NOT NULL DEFAULT 0, \
                 processed_at timestamptz)",
                self.schema
            ),
        )
        .await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(&self.table)
            .execute(&mut *tx)
            .await
            .map_err(store_error)?;
        let row = sqlx::query(audited!(
            "SELECT dimensions, metric FROM {}.indexes WHERE name = $1",
            self.schema
        ))
        .bind(&self.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(store_error)?;
        let (mut stored, stored_metric) = match row {
            Some(row) => (
                row.try_get::<Option<i32>, _>(0)
                    .map_err(store_error)?
                    .and_then(|d| usize::try_from(d).ok()),
                Some(row.try_get::<String, _>(1).map_err(store_error)?),
            ),
            None => (None, None),
        };
        if stored.is_none() {
            // A branch (ADR-0120) copies the table without the catalog's rows.
            stored = self.table_dimensions(&mut tx).await?;
        }
        let dimensions = match (stored, self.settings.dimensions) {
            (Some(stored), Some(wanted)) if stored != wanted => {
                return Err(Failure::invalid(format!(
                    "the index {} stores {stored} dimensions, its manifest asks for {wanted}; \
                     an index's dimensions do not change (drop {} to start over)",
                    self.name, self.table
                )));
            }
            (Some(d), _) | (None, Some(d)) => Some(d),
            (None, None) => first,
        };
        let metric = self.metric.name();
        sqlx::query(audited!(
            "INSERT INTO {}.indexes (name, dimensions, metric) VALUES ($1, $2, $3) \
             ON CONFLICT (name) DO UPDATE SET dimensions = coalesce(indexes.dimensions, \
             EXCLUDED.dimensions)",
            self.schema
        ))
        .bind(&self.name)
        .bind(dimensions.and_then(|d| i32::try_from(d).ok()))
        .bind(metric)
        .execute(&mut *tx)
        .await
        .map_err(store_error)?;
        let Some(dimensions) = dimensions else {
            tx.commit().await.map_err(store_error)?;
            return Ok(None);
        };
        self.layout(&mut tx, dimensions, stored_metric.as_deref())
            .await?;
        tx.commit().await.map_err(store_error)?;
        READY
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(ready_key, (self.settings.clone(), dimensions));
        Ok(Some(dimensions))
    }

    /// The index's table, its HNSW index for the metric (rebuilt when `stored_metric` differs), the
    /// namespace index and the metadata indexes.
    async fn layout(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        dimensions: usize,
        stored_metric: Option<&str>,
    ) -> Result<(), Failure> {
        let metric = self.metric.name();
        let base = &self.name;
        exec(
            tx,
            &format!(
                "CREATE TABLE IF NOT EXISTS {} (id text PRIMARY KEY, namespace text, \
                 vector vector({dimensions}) NOT NULL, metadata jsonb)",
                self.table
            ),
        )
        .await?;
        let hnsw = quote_ident(&format!("{base}_hnsw"));
        if stored_metric.is_some_and(|m| m != metric) {
            exec(tx, &format!("DROP INDEX IF EXISTS {}.{hnsw}", self.schema)).await?;
            sqlx::query(audited!(
                "UPDATE {}.indexes SET metric = $2 WHERE name = $1",
                self.schema
            ))
            .bind(&self.name)
            .bind(metric)
            .execute(&mut **tx)
            .await
            .map_err(store_error)?;
        }
        exec(
            tx,
            &format!(
                "CREATE INDEX IF NOT EXISTS {hnsw} ON {} USING hnsw (vector {}) \
                 WITH (m = 16, ef_construction = 64)",
                self.table,
                self.metric.opclass()
            ),
        )
        .await?;
        exec(
            tx,
            &format!(
                "CREATE INDEX IF NOT EXISTS {} ON {} (namespace)",
                quote_ident(&format!("{base}_namespace")),
                self.table
            ),
        )
        .await?;
        for (property, kind) in &self.settings.metadata_indexes {
            let path = path_literal(&split_key(property));
            let expression = if kind == "string" {
                format!("((metadata #>> {path}) COLLATE \"C\")")
            } else {
                format!("(metadata #> {path})")
            };
            let name = quote_ident(&format!("{base}_m_{}", short_hash(property)));
            exec(
                tx,
                &format!(
                    "CREATE INDEX IF NOT EXISTS {name} ON {} ({expression})",
                    self.table
                ),
            )
            .await?;
        }
        Ok(())
    }

    /// The dimensions of an existing table's `vector` column.
    async fn table_dimensions(
        &self,
        tx: &mut Transaction<'static, Postgres>,
    ) -> Result<Option<usize>, Failure> {
        let typed: Option<String> = sqlx::query_scalar(
            "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
             WHERE a.attrelid = to_regclass($1) AND a.attname = 'vector' AND NOT a.attisdropped",
        )
        .bind(&self.table)
        .fetch_optional(&mut **tx)
        .await
        .map_err(store_error)?;
        Ok(typed
            .as_deref()
            .and_then(|t| t.strip_prefix("vector("))
            .and_then(|t| t.strip_suffix(')'))
            .and_then(|t| t.parse().ok()))
    }

    async fn begin(&self) -> Result<Transaction<'static, Postgres>, Failure> {
        self.pool.begin().await.map_err(store_error)
    }

    /// `insert` (existing ids stay) or `upsert` (replaced in full).
    async fn write(&self, input: &Value, upsert: bool) -> Result<Value, Failure> {
        let vectors = input
            .get("vectors")
            .and_then(Value::as_array)
            .ok_or_else(|| Failure::invalid("vectors is a list of vectors"))?;
        if vectors.len() > MAX_BATCH {
            return Err(Failure::new(
                413,
                "too_large",
                format!("at most {MAX_BATCH} vectors per call"),
            ));
        }
        let mut parsed: Vec<Vector> = Vec::with_capacity(vectors.len());
        for (i, v) in vectors.iter().enumerate() {
            parsed.push(
                Vector::parse(v).map_err(|e| Failure::invalid(format!("vectors[{i}]: {e}")))?,
            );
        }
        // One row per id: an insert keeps the first, an upsert the last.
        let mut seen = HashSet::new();
        if upsert {
            parsed.reverse();
        }
        parsed.retain(|v| seen.insert(v.id.clone()));
        if upsert {
            parsed.reverse();
        }
        let first = parsed.first().map(|v| v.values.len());
        if let Some(first) = first
            && let Some(other) = parsed.iter().find(|v| v.values.len() != first)
        {
            return Err(Failure::invalid(format!(
                "vector {} has {} dimensions, the others {first}",
                other.id,
                other.values.len()
            )));
        }
        let dimensions = self.ensure(first).await?;
        if let (Some(dimensions), Some(first)) = (dimensions, first)
            && dimensions != first
        {
            return Err(Failure::invalid(format!(
                "the index has {dimensions} dimensions, the vectors {first}"
            )));
        }
        let mut tx = self.begin().await?;
        let ids: Vec<String> = if parsed.is_empty() {
            Vec::new()
        } else {
            let conflict = if upsert {
                "ON CONFLICT (id) DO UPDATE SET namespace = EXCLUDED.namespace, \
                 vector = EXCLUDED.vector, metadata = EXCLUDED.metadata"
            } else {
                "ON CONFLICT (id) DO NOTHING"
            };
            sqlx::query_scalar(audited!(
                "INSERT INTO {} (id, namespace, vector, metadata) \
                 SELECT i, n, v::vector, m::jsonb FROM unnest($1::text[], $2::text[], \
                 $3::text[], $4::text[]) AS u(i, n, v, m) {conflict} RETURNING id",
                self.table
            ))
            .bind(parsed.iter().map(|v| v.id.clone()).collect::<Vec<_>>())
            .bind(
                parsed
                    .iter()
                    .map(|v| v.namespace.clone())
                    .collect::<Vec<_>>(),
            )
            .bind(
                parsed
                    .iter()
                    .map(|v| vector_text(&v.values))
                    .collect::<Vec<_>>(),
            )
            .bind(
                parsed
                    .iter()
                    .map(|v| v.metadata.as_ref().map(Value::to_string))
                    .collect::<Vec<_>>(),
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(store_error)?
        };
        let mutation = self.mutation(&mut tx).await?;
        tx.commit().await.map_err(store_error)?;
        let order: HashMap<&str, usize> = parsed
            .iter()
            .enumerate()
            .map(|(i, v)| (v.id.as_str(), i))
            .collect();
        let mut ids = ids;
        ids.sort_by_key(|id| order.get(id.as_str()).copied().unwrap_or(usize::MAX));
        Ok(json!({ "mutationId": mutation.to_string(), "count": ids.len(), "ids": ids }))
    }

    /// Counts a mutation (in the caller's transaction): the new counter.
    async fn mutation(&self, tx: &mut Transaction<'static, Postgres>) -> Result<i64, Failure> {
        sqlx::query_scalar(audited!(
            "UPDATE {}.indexes SET mutation = mutation + 1, processed_at = now() \
             WHERE name = $1 RETURNING mutation",
            self.schema
        ))
        .bind(&self.name)
        .fetch_one(&mut **tx)
        .await
        .map_err(store_error)
    }

    async fn query(&self, input: &Value) -> Result<Value, Failure> {
        let options = QueryOptions::parse(input)?;
        let by_id = input.get("id");
        let vector = match (input.get("vector"), by_id) {
            (Some(v), None) => {
                Some(values(v).map_err(|e| Failure::invalid(format!("vector: {e}")))?)
            }
            (None, Some(id)) => {
                id.as_str()
                    .filter(|id| valid_id(id))
                    .ok_or_else(|| Failure::invalid("id is 1–64 bytes of text"))?;
                None
            }
            _ => return Err(Failure::invalid("give vector or id")),
        };
        let Some(dimensions) = self.ensure(None).await? else {
            return Ok(json!({ "count": 0, "matches": [] }));
        };
        let mut tx = self.begin().await?;
        let vector = match (vector, by_id.and_then(Value::as_str)) {
            (Some(v), _) => {
                if v.len() != dimensions {
                    return Err(Failure::invalid(format!(
                        "the index has {dimensions} dimensions, the query vector {}",
                        v.len()
                    )));
                }
                vector_text(&v)
            }
            (None, Some(id)) => {
                let found: Option<String> = sqlx::query_scalar(audited!(
                    "SELECT vector::text FROM {} WHERE id = $1",
                    self.table
                ))
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(store_error)?;
                let Some(found) = found else {
                    return Ok(json!({ "count": 0, "matches": [] }));
                };
                found
            }
            (None, None) => return Err(Failure::invalid("give vector or id")),
        };
        let mut sql = String::new();
        let distance = format!("vector {} $1::vector", self.metric.operator());
        let _ = write!(
            sql,
            "SELECT id, namespace, {} AS score{}{} FROM {}",
            self.metric.score(&distance),
            if options.values { ", vector::text" } else { "" },
            if options.metadata == Metadata::None {
                ""
            } else {
                ", metadata"
            },
            self.table
        );
        let mut params: Vec<Param> = vec![Param::Text(vector)];
        let mut conditions = Vec::new();
        if let Some(namespace) = &options.namespace {
            params.push(Param::Text(namespace.clone()));
            conditions.push(format!("namespace = ${}", params.len()));
        }
        if let Some(filter) = &options.filter {
            conditions.extend(filter_sql(filter, &mut params)?);
        }
        if !conditions.is_empty() {
            let _ = write!(sql, " WHERE {}", conditions.join(" AND "));
        }
        let _ = write!(sql, " ORDER BY {distance} LIMIT {}", options.top_k);
        // Enough candidates for topK; filtered queries go on searching until they have them
        // (pgvector ≥ 0.8).
        let ef_search = (options.top_k * 2).clamp(40, 1000);
        exec(&mut tx, &format!("SET LOCAL hnsw.ef_search = {ef_search}")).await?;
        if !conditions.is_empty() {
            exec(&mut tx, "SET LOCAL hnsw.iterative_scan = strict_order").await?;
        }
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for p in params {
            query = match p {
                Param::Text(t) => query.bind(t),
                Param::Json(j) => query.bind(sqlx::types::Json(j)),
                Param::JsonList(l) => {
                    query.bind(l.into_iter().map(sqlx::types::Json).collect::<Vec<_>>())
                }
            };
        }
        let rows = query.fetch_all(&mut *tx).await.map_err(store_error)?;
        tx.commit().await.map_err(store_error)?;
        let mut matches = Vec::with_capacity(rows.len());
        for row in rows {
            matches.push(self.view(&row, &options)?);
        }
        Ok(json!({ "count": matches.len(), "matches": matches }))
    }

    /// One match of a query's rows: id, score and what the query asked for.
    fn view(&self, row: &sqlx::postgres::PgRow, options: &QueryOptions) -> Result<Value, Failure> {
        let mut m = Map::new();
        m.insert(
            "id".into(),
            Value::from(row.try_get::<String, _>("id").map_err(store_error)?),
        );
        m.insert(
            "score".into(),
            Value::from(row.try_get::<f64, _>("score").map_err(store_error)?),
        );
        if options.values {
            let text: String = row.try_get("vector").map_err(store_error)?;
            m.insert("values".into(), Value::from(parse_vector(&text)));
        }
        if let Some(namespace) = row
            .try_get::<Option<String>, _>("namespace")
            .map_err(store_error)?
        {
            m.insert("namespace".into(), Value::from(namespace));
        }
        if options.metadata != Metadata::None {
            let metadata = row
                .try_get::<Option<sqlx::types::Json<Value>>, _>("metadata")
                .map_err(store_error)?
                .map(|j| j.0);
            let metadata = match options.metadata {
                Metadata::Indexed => metadata.map(|m| indexed(&m, &self.settings.metadata_indexes)),
                _ => metadata,
            };
            if let Some(metadata) = metadata {
                m.insert("metadata".into(), metadata);
            }
        }
        Ok(Value::Object(m))
    }

    async fn get(&self, input: &Value) -> Result<Value, Failure> {
        let ids = ids(input)?;
        if self.ensure(None).await?.is_none() || ids.is_empty() {
            return Ok(json!({ "vectors": [] }));
        }
        let rows = sqlx::query(audited!(
            "SELECT id, namespace, vector::text AS vector, metadata FROM {} WHERE id = ANY($1)",
            self.table
        ))
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(store_error)?;
        let mut found: HashMap<String, Value> = HashMap::new();
        for row in rows {
            let id: String = row.try_get("id").map_err(store_error)?;
            let mut v = Map::new();
            v.insert("id".into(), Value::from(id.clone()));
            let text: String = row.try_get("vector").map_err(store_error)?;
            v.insert("values".into(), Value::from(parse_vector(&text)));
            if let Some(namespace) = row
                .try_get::<Option<String>, _>("namespace")
                .map_err(store_error)?
            {
                v.insert("namespace".into(), Value::from(namespace));
            }
            if let Some(metadata) = row
                .try_get::<Option<sqlx::types::Json<Value>>, _>("metadata")
                .map_err(store_error)?
            {
                v.insert("metadata".into(), metadata.0);
            }
            found.insert(id, Value::Object(v));
        }
        // In the order asked for, once each.
        let mut seen = HashSet::new();
        let vectors: Vec<Value> = ids
            .iter()
            .filter(|id| seen.insert(id.as_str()))
            .filter_map(|id| found.remove(id))
            .collect();
        Ok(json!({ "vectors": vectors }))
    }

    async fn delete(&self, input: &Value) -> Result<Value, Failure> {
        let ids = ids(input)?;
        self.ensure(None).await?;
        let mut tx = self.begin().await?;
        let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
            .bind(&self.table)
            .fetch_one(&mut *tx)
            .await
            .map_err(store_error)?;
        let deleted: Vec<String> = if exists.is_some() && !ids.is_empty() {
            sqlx::query_scalar(audited!(
                "DELETE FROM {} WHERE id = ANY($1) RETURNING id",
                self.table
            ))
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await
            .map_err(store_error)?
        } else {
            Vec::new()
        };
        let mutation = self.mutation(&mut tx).await?;
        tx.commit().await.map_err(store_error)?;
        Ok(json!({ "mutationId": mutation.to_string(), "count": deleted.len(), "ids": deleted }))
    }

    async fn describe(&self) -> Result<Value, Failure> {
        let dimensions = self.ensure(None).await?;
        let row = sqlx::query(audited!(
            "SELECT mutation, (extract(epoch FROM processed_at) * 1000)::bigint AS at \
             FROM {}.indexes WHERE name = $1",
            self.schema
        ))
        .bind(&self.name)
        .fetch_optional(&self.pool)
        .await
        .map_err(store_error)?;
        let (mutation, at) = match row {
            Some(row) => (
                row.try_get::<i64, _>("mutation").map_err(store_error)?,
                row.try_get::<Option<i64>, _>("at").map_err(store_error)?,
            ),
            None => (0, None),
        };
        let count: i64 = if dimensions.is_some() {
            sqlx::query_scalar(audited!("SELECT count(*) FROM {}", self.table))
                .fetch_one(&self.pool)
                .await
                .map_err(store_error)?
        } else {
            0
        };
        Ok(json!({
            "dimensions": dimensions.or(self.settings.dimensions).unwrap_or(0),
            "metric": self.metric.name(),
            "vectorCount": count,
            "processedUpToDatetime": at.unwrap_or(0),
            "processedUpToMutation": mutation,
        }))
    }
}

/// A bound parameter of a query.
enum Param {
    Text(String),
    Json(Value),
    JsonList(Vec<Value>),
}

/// A vector to write.
struct Vector {
    id: String,
    namespace: Option<String>,
    values: Vec<f32>,
    metadata: Option<Value>,
}

impl Vector {
    fn parse(value: &Value) -> Result<Self, String> {
        let object = value.as_object().ok_or("a vector is an object")?;
        for key in object.keys() {
            if !matches!(key.as_str(), "id" | "values" | "namespace" | "metadata") {
                return Err(format!("unknown field {key}"));
            }
        }
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| valid_id(id))
            .ok_or("id is 1–64 bytes of text")?
            .to_owned();
        let values = values(object.get("values").ok_or("values are missing")?)?;
        let namespace = match object.get("namespace") {
            None | Some(Value::Null) => None,
            Some(Value::String(n)) if n.len() <= MAX_ID => Some(n.clone()),
            Some(_) => return Err("namespace is text of at most 64 bytes".into()),
        };
        let metadata = match object.get("metadata") {
            None | Some(Value::Null) => None,
            Some(m @ Value::Object(_)) => {
                if m.to_string().len() > MAX_METADATA {
                    return Err("metadata is at most 10 KiB".into());
                }
                Some(m.clone())
            }
            Some(_) => return Err("metadata is an object".into()),
        };
        Ok(Self {
            id,
            namespace,
            values,
            metadata,
        })
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_ID
}

/// A vector's values: 1–1536 finite numbers.
fn values(value: &Value) -> Result<Vec<f32>, String> {
    let list = value.as_array().ok_or("values are a list of numbers")?;
    if list.is_empty() || list.len() > MAX_DIMENSIONS {
        return Err(format!("1–{MAX_DIMENSIONS} values"));
    }
    list.iter()
        .map(|v| {
            #[allow(clippy::cast_possible_truncation)] // pgvector stores 32-bit floats
            v.as_f64()
                .map(|f| f as f32)
                .filter(|f| f.is_finite())
                .ok_or_else(|| "values are finite numbers".to_owned())
        })
        .collect()
}

/// pgvector's text form, `[1,2.5,3]`.
fn vector_text(values: &[f32]) -> String {
    let mut out = String::with_capacity(values.len() * 8 + 2);
    out.push('[');
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{v}");
    }
    out.push(']');
    out
}

fn parse_vector(text: &str) -> Vec<f64> {
    text.trim_matches(['[', ']'])
        .split(',')
        .filter_map(|v| v.trim().parse::<f32>().ok().map(f64::from))
        .collect()
}

fn ids(input: &Value) -> Result<Vec<String>, Failure> {
    let list = input
        .get("ids")
        .and_then(Value::as_array)
        .ok_or_else(|| Failure::invalid("ids is a list of ids"))?;
    if list.len() > MAX_IDS {
        return Err(Failure::new(
            413,
            "too_large",
            format!("at most {MAX_IDS} ids per call"),
        ));
    }
    list.iter()
        .map(|id| {
            id.as_str()
                .filter(|id| valid_id(id))
                .map(str::to_owned)
                .ok_or_else(|| Failure::invalid("an id is 1–64 bytes of text"))
        })
        .collect()
}

/// What a query returns of the metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Metadata {
    None,
    Indexed,
    All,
}

#[derive(Debug)]
struct QueryOptions {
    top_k: u64,
    namespace: Option<String>,
    values: bool,
    metadata: Metadata,
    filter: Option<Map<String, Value>>,
}

impl QueryOptions {
    fn parse(input: &Value) -> Result<Self, Failure> {
        let object = input
            .as_object()
            .ok_or_else(|| Failure::invalid("the query is an object"))?;
        for key in object.keys() {
            if !matches!(
                key.as_str(),
                "vector"
                    | "id"
                    | "topK"
                    | "namespace"
                    | "returnValues"
                    | "returnMetadata"
                    | "filter"
            ) {
                return Err(Failure::invalid(format!("unknown field {key}")));
            }
        }
        let values = match object.get("returnValues") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return Err(Failure::invalid("returnValues is true or false")),
        };
        let metadata = match object.get("returnMetadata") {
            None | Some(Value::Null | Value::Bool(false)) => Metadata::None,
            Some(Value::Bool(true)) => Metadata::All,
            Some(Value::String(s)) => match s.as_str() {
                "none" => Metadata::None,
                "indexed" => Metadata::Indexed,
                "all" => Metadata::All,
                _ => return Err(Failure::invalid("returnMetadata is none, indexed or all")),
            },
            Some(_) => return Err(Failure::invalid("returnMetadata is none, indexed or all")),
        };
        let max = if values || metadata == Metadata::All {
            MAX_TOP_K_WITH_DATA
        } else {
            MAX_TOP_K
        };
        let top_k = match object.get("topK") {
            None | Some(Value::Null) => DEFAULT_TOP_K,
            Some(v) => v
                .as_u64()
                .filter(|k| (1..=max).contains(k))
                .ok_or_else(|| {
                    Failure::invalid(format!(
                        "topK is 1–{max}{}",
                        if max == MAX_TOP_K_WITH_DATA {
                            " with returnValues or returnMetadata: all"
                        } else {
                            ""
                        }
                    ))
                })?,
        };
        let namespace = match object.get("namespace") {
            None | Some(Value::Null) => None,
            Some(Value::String(n)) if n.len() <= MAX_ID => Some(n.clone()),
            Some(_) => return Err(Failure::invalid("namespace is text of at most 64 bytes")),
        };
        let filter = match object.get("filter") {
            None | Some(Value::Null) => None,
            Some(Value::Object(f)) => {
                let compact = Value::Object(f.clone()).to_string();
                if f.is_empty() || compact.len() >= MAX_FILTER {
                    return Err(Failure::invalid(
                        "a filter is non-empty and under 2048 bytes",
                    ));
                }
                Some(f.clone())
            }
            Some(_) => return Err(Failure::invalid("filter is an object")),
        };
        Ok(Self {
            top_k,
            namespace,
            values,
            metadata,
            filter,
        })
    }
}

/// A filter key's path: the dot separates nesting.
fn split_key(key: &str) -> Vec<&str> {
    key.split('.').collect()
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_KEY
        && !key.starts_with('$')
        && !key.contains(['"', '|'])
        && key.split('.').all(|part| !part.is_empty())
}

/// A path as a `text[]` literal, `'{"a","b"}'::text[]`: each element double-quoted with `\` and
/// `"` escaped, the whole a standard string with `'` doubled. Index expressions and filters use
/// the same text, so filters on indexed properties use the indexes.
fn path_literal(path: &[&str]) -> String {
    let elements: Vec<String> = path
        .iter()
        .map(|p| format!("\"{}\"", p.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    format!("'{{{}}}'::text[]", elements.join(",").replace('\'', "''"))
}

/// The SQL conditions of a Vectorize filter (ADR-0126 §6), values bound as parameters.
#[allow(clippy::too_many_lines)] // one arm per operator
fn filter_sql(
    filter: &Map<String, Value>,
    params: &mut Vec<Param>,
) -> Result<Vec<String>, Failure> {
    let mut out = Vec::new();
    for (key, condition) in filter {
        if !valid_key(key) {
            return Err(Failure::invalid(format!(
                "filter key {key:?}: 1–512 characters, without \" or |, not starting with $"
            )));
        }
        let path = path_literal(&split_key(key));
        let v = format!("(metadata #> {path})");
        let ops: Vec<(&str, &Value)> = match condition {
            Value::Object(ops) => ops.iter().map(|(k, v)| (k.as_str(), v)).collect(),
            other => vec![("$eq", other)],
        };
        if ops.is_empty() {
            return Err(Failure::invalid(format!("filter key {key}: no operator")));
        }
        let names: Vec<&str> = ops.iter().map(|(k, _)| *k).collect();
        let equality = names
            .iter()
            .filter(|n| matches!(**n, "$eq" | "$ne" | "$in" | "$nin"))
            .count();
        let lower = names
            .iter()
            .filter(|n| matches!(**n, "$gt" | "$gte"))
            .count();
        let upper = names
            .iter()
            .filter(|n| matches!(**n, "$lt" | "$lte"))
            .count();
        if equality + lower + upper != names.len() {
            return Err(Failure::invalid(format!(
                "filter key {key}: operators are $eq, $ne, $in, $nin, $lt, $lte, $gt and $gte"
            )));
        }
        if (equality > 0 && names.len() > 1) || lower > 1 || upper > 1 {
            return Err(Failure::invalid(format!(
                "filter key {key}: one of $eq, $ne, $in, $nin, or a lower and/or an upper bound"
            )));
        }
        for (op, value) in ops {
            match op {
                "$eq" | "$ne" => {
                    let scalar = matches!(
                        value,
                        Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null
                    );
                    if !scalar {
                        return Err(Failure::invalid(format!(
                            "filter key {key}: {op} takes a string, number, boolean or null"
                        )));
                    }
                    let condition = if value.is_null() {
                        format!("({v} IS NULL OR {v} = 'null'::jsonb)")
                    } else {
                        params.push(Param::Json(value.clone()));
                        format!("{v} = ${}", params.len())
                    };
                    out.push(if op == "$ne" {
                        format!("NOT coalesce({condition}, false)")
                    } else {
                        condition
                    });
                }
                "$in" | "$nin" => {
                    let list = value
                        .as_array()
                        .filter(|l| {
                            l.iter().all(|x| {
                                matches!(
                                    x,
                                    Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null
                                )
                            })
                        })
                        .ok_or_else(|| {
                            Failure::invalid(format!(
                                "filter key {key}: {op} takes a list of strings, numbers, booleans or null"
                            ))
                        })?;
                    let nulls = list.iter().any(Value::is_null);
                    params.push(Param::JsonList(
                        list.iter().filter(|x| !x.is_null()).cloned().collect(),
                    ));
                    let mut condition =
                        format!("coalesce({v} = ANY(${}::jsonb[]), false)", params.len());
                    if nulls {
                        condition = format!("({condition} OR {v} IS NULL OR {v} = 'null'::jsonb)");
                    }
                    out.push(if op == "$nin" {
                        format!("NOT {condition}")
                    } else {
                        condition
                    });
                }
                _ => {
                    let sql_op = match op {
                        "$lt" => "<",
                        "$lte" => "<=",
                        "$gt" => ">",
                        _ => ">=",
                    };
                    match value {
                        Value::Number(_) => {
                            params.push(Param::Json(value.clone()));
                            out.push(format!(
                                "(jsonb_typeof({v}) = 'number' AND {v} {sql_op} ${})",
                                params.len()
                            ));
                        }
                        Value::String(s) => {
                            params.push(Param::Text(s.clone()));
                            out.push(format!(
                                "(jsonb_typeof({v}) = 'string' AND (metadata #>> {path}) COLLATE \"C\" {sql_op} ${})",
                                params.len()
                            ));
                        }
                        _ => {
                            return Err(Failure::invalid(format!(
                                "filter key {key}: {op} takes a string or a number"
                            )));
                        }
                    }
                }
            }
        }
    }
    Ok(out)
}

/// The indexed properties of `metadata`, strings cut to their first 64 bytes on a character
/// boundary.
fn indexed(metadata: &Value, indexes: &BTreeMap<String, String>) -> Value {
    let mut out = Value::Object(Map::new());
    for property in indexes.keys() {
        let path = split_key(property);
        let mut found = Some(metadata);
        for part in &path {
            found = found.and_then(|v| v.get(part));
        }
        let Some(value) = found else { continue };
        let value = match value {
            Value::String(s) if s.len() > INDEXED_STRING => {
                let mut end = INDEXED_STRING;
                while !s.is_char_boundary(end) {
                    end -= 1;
                }
                Value::from(&s[..end])
            }
            other => other.clone(),
        };
        let mut target = &mut out;
        for (i, part) in path.iter().enumerate() {
            let Some(object) = target.as_object_mut() else {
                break;
            };
            if i + 1 == path.len() {
                object.insert((*part).to_owned(), value.clone());
                break;
            }
            target = object
                .entry((*part).to_owned())
                .or_insert_with(|| Value::Object(Map::new()));
        }
    }
    out
}

/// A double-quoted identifier.
fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Eight hex digits of a property's SHA-256 (metadata index names stay short and unique).
fn short_hash(text: &str) -> String {
    ring::digest::digest(&ring::digest::SHA256, text.as_bytes())
        .as_ref()
        .iter()
        .take(4)
        .fold(String::new(), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

fn pool_key(address: &str, binding: &Binding) -> String {
    format!(
        "{address}/{}/{}/{}",
        binding.database,
        binding.owner_user,
        short_hash(&binding.owner_password)
    )
}

async fn exec(tx: &mut Transaction<'static, Postgres>, sql: &str) -> Result<(), Failure> {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map(|_| ())
        .map_err(store_error)
}

/// The store's errors: `504 timeout` for a cancelled statement, `502 unavailable` otherwise.
#[allow(clippy::needless_pass_by_value)] // the shape `map_err` takes
fn store_error(error: sqlx::Error) -> Failure {
    if let sqlx::Error::Database(e) = &error
        && e.code().as_deref() == Some("57014")
    {
        return Failure::new(504, "timeout", "the statement took longer than 30 s");
    }
    Failure::unavailable(format!("the vector index's store: {error}"))
}

#[cfg(test)]
mod tests;
