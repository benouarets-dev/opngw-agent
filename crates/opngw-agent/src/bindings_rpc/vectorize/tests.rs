use serde_json::{Value, json};

use super::*;

fn filter(value: Value) -> Result<(Vec<String>, usize), Failure> {
    let mut params = Vec::new();
    let Value::Object(map) = value else {
        crate::testing::fail("not an object")
    };
    filter_sql(&map, &mut params).map(|sql| (sql, params.len()))
}

#[test]
fn paths_are_quoted_literals() {
    assert_eq!(path_literal(&["genre"]), r#"'{"genre"}'::text[]"#);
    assert_eq!(path_literal(&["a", "b"]), r#"'{"a","b"}'::text[]"#);
    assert_eq!(path_literal(&["it's"]), r#"'{"it''s"}'::text[]"#);
    assert_eq!(
        path_literal(&[r"back\slash"]),
        r#"'{"back\\slash"}'::text[]"#
    );
}

#[test]
fn filters_become_sql() {
    let (sql, n) = filter(json!({ "genre": "drama" }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert_eq!(sql, [r#"(metadata #> '{"genre"}'::text[]) = $1"#]);
    assert_eq!(n, 1);
    let (sql, _) = filter(json!({ "pandas.nice": { "$ne": 42 } }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert_eq!(
        sql,
        [r#"NOT coalesce((metadata #> '{"pandas","nice"}'::text[]) = $1, false)"#]
    );
    let (sql, n) = filter(json!({ "year": { "$gte": 2000, "$lt": 2010 } }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert_eq!(n, 2);
    assert!(sql.iter().all(|s| s.contains("jsonb_typeof")), "{sql:?}");
    let (sql, _) = filter(json!({ "name": { "$gte": "net", "$lt": "neu" } }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert!(sql[0].contains(r#"COLLATE "C" >="#), "{sql:?}");
    let (sql, _) = filter(json!({ "tag": { "$in": ["a", null] } }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert!(
        sql[0].contains("= ANY($1::jsonb[])") && sql[0].contains("IS NULL"),
        "{sql:?}"
    );
    let (sql, _) = filter(json!({ "tag": { "$nin": ["a"] } }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert!(sql[0].starts_with("NOT coalesce("), "{sql:?}");
    let (sql, n) = filter(json!({ "gone": null }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert_eq!(n, 0);
    assert!(sql[0].contains("IS NULL OR"), "{sql:?}");

    for (bad, expected) in [
        (json!({ "": 1 }), "1–512 characters"),
        (json!({ "$and": 1 }), "not starting with $"),
        (json!({ "a\"b": 1 }), "without"),
        (json!({ "a|b": 1 }), "without"),
        (json!({ "a..b": 1 }), "1–512 characters"),
        (
            json!({ "a": { "$eq": [1] } }),
            "takes a string, number, boolean or null",
        ),
        (json!({ "a": { "$in": "x" } }), "takes a list"),
        (
            json!({ "a": { "$lt": true } }),
            "takes a string or a number",
        ),
        (json!({ "a": { "$eq": 1, "$ne": 2 } }), "one of $eq"),
        (json!({ "a": { "$gt": 1, "$gte": 2 } }), "one of $eq"),
        (json!({ "a": { "$like": 1 } }), "operators are"),
        (json!({ "a": {} }), "no operator"),
    ] {
        let found = filter(bad.clone()).map(|_| ()).err();
        let message = found.map_or_default(|f| f.message().to_owned());
        assert!(message.contains(expected), "{bad}: {message}");
    }
}

#[test]
fn query_options_follow_vectorize() {
    let parse = |v: Value| QueryOptions::parse(&v);
    let o = parse(json!({ "vector": [1] }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert_eq!((o.top_k, o.values, o.metadata), (5, false, Metadata::None));
    let o = parse(json!({ "vector": [1], "topK": 100, "returnMetadata": "indexed" }))
        .unwrap_or_else(|e| crate::testing::fail(e.message().to_owned()));
    assert_eq!((o.top_k, o.metadata), (100, Metadata::Indexed));
    assert_eq!(
        parse(json!({ "vector": [1], "returnMetadata": true }))
            .map(|o| o.metadata)
            .ok(),
        Some(Metadata::All)
    );
    for bad in [
        json!({ "vector": [1], "topK": 0 }),
        json!({ "vector": [1], "topK": 101 }),
        json!({ "vector": [1], "topK": 51, "returnValues": true }),
        json!({ "vector": [1], "topK": 51, "returnMetadata": "all" }),
        json!({ "vector": [1], "returnMetadata": "some" }),
        json!({ "vector": [1], "namespace": "x".repeat(65) }),
        json!({ "vector": [1], "filter": {} }),
        json!({ "vector": [1], "filter": { "k": "x".repeat(2048) } }),
        json!({ "vector": [1], "other": 1 }),
    ] {
        assert!(parse(bad.clone()).is_err(), "{bad}");
    }
}

#[test]
fn vectors_are_checked() {
    let ok = Vector::parse(
        &json!({ "id": "a", "values": [1, 2.5], "namespace": "n", "metadata": { "k": "v" } }),
    );
    assert!(ok.is_ok());
    for bad in [
        json!({ "values": [1] }),
        json!({ "id": "", "values": [1] }),
        json!({ "id": "x".repeat(65), "values": [1] }),
        json!({ "id": "a", "values": [] }),
        json!({ "id": "a", "values": vec![0.0; 1537] }),
        json!({ "id": "a", "values": ["1"] }),
        json!({ "id": "a", "values": [1], "metadata": [1] }),
        json!({ "id": "a", "values": [1], "metadata": { "k": "x".repeat(10 << 10) } }),
        json!({ "id": "a", "values": [1], "namespace": 1 }),
        json!({ "id": "a", "values": [1], "extra": 1 }),
    ] {
        assert!(Vector::parse(&bad).is_err(), "{bad}");
    }
    assert_eq!(vector_text(&[1.0, 2.5, -3.0]), "[1,2.5,-3]");
    assert_eq!(parse_vector("[1,2.5,-3]"), vec![1.0, 2.5, -3.0]);
}

#[test]
fn indexed_metadata_is_cut_like_vectorize() {
    let indexes: BTreeMap<String, String> = [
        ("genre".to_owned(), "string".to_owned()),
        ("a.b".to_owned(), "number".to_owned()),
        ("missing".to_owned(), "boolean".to_owned()),
    ]
    .into();
    let long = format!("{}é", "x".repeat(63));
    let metadata = json!({ "genre": long, "a": { "b": 3, "c": 4 }, "other": true });
    assert_eq!(
        indexed(&metadata, &indexes),
        json!({ "genre": "x".repeat(63), "a": { "b": 3 } })
    );
}

/// The whole binding against PostgreSQL with pgvector: `OPNGW_TEST_PGVECTOR_URL` (a database
/// whose role may create schemas; the test uses a schema of its own and drops it).
#[tokio::test]
async fn vector_index_on_pgvector() {
    let Ok(url) = std::env::var("OPNGW_TEST_PGVECTOR_URL") else {
        eprintln!("OPNGW_TEST_PGVECTOR_URL not set: skipped");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .unwrap_or_else(|e| crate::testing::fail(e));
    let schema = format!(
        "m31_vec_{}_{}",
        std::process::id(),
        time::OffsetDateTime::now_utc().unix_timestamp_nanos() % 1_000_000
    );
    let result = run(&pool, &schema).await;
    let _ = sqlx::query(audited!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&pool)
        .await;
    if let Err(message) = result {
        crate::testing::fail(message);
    }
}

#[allow(clippy::too_many_lines)] // one scenario against the database
async fn run(pool: &PgPool, schema: &str) -> Result<(), String> {
    let e = |f: Failure| f.message().to_owned();
    sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(pool)
        .await
        .map_err(|e| e.to_string())?;
    let settings = Settings {
        dimensions: None,
        metric: Some("cosine".into()),
        metadata_indexes: [
            ("genre".to_owned(), "string".to_owned()),
            ("year".to_owned(), "number".to_owned()),
        ]
        .into(),
    };
    let index = Index::new(
        pool.clone(),
        format!("test/{schema}"),
        schema,
        "movies",
        settings.clone(),
        Metric::Cosine,
    );

    // Before the first write: no dimensions, nothing found.
    let info = index.describe().await.map_err(e)?;
    assert_eq!(info["vectorCount"], 0);
    let found = index
        .query(&json!({ "vector": [1, 0, 0] }))
        .await
        .map_err(e)?;
    assert_eq!(found, json!({ "count": 0, "matches": [] }));

    let written = index
        .write(
            &json!({ "vectors": [
                { "id": "a", "values": [1, 0, 0], "metadata": { "genre": "drama", "year": 1999 } },
                { "id": "b", "values": [0.9, 0.1, 0], "namespace": "x", "metadata": { "genre": "comedy", "year": 2005, "nested": { "k": 1 } } },
                { "id": "c", "values": [0, 1, 0], "metadata": { "genre": "drama", "year": 2010 } },
                { "id": "d", "values": [0, 0, 1] },
            ] }),
            false,
        )
        .await
        .map_err(e)?;
    assert_eq!(written["count"], 4);
    assert_eq!(written["mutationId"], "1");
    // insert keeps an existing id; upsert replaces it.
    let again = index
        .write(
            &json!({ "vectors": [{ "id": "a", "values": [0, 0, 1] }] }),
            false,
        )
        .await
        .map_err(e)?;
    assert_eq!(
        (again["count"].clone(), again["mutationId"].clone()),
        (json!(0), json!("2"))
    );
    let wrong = index
        .write(
            &json!({ "vectors": [{ "id": "z", "values": [1, 2] }] }),
            false,
        )
        .await;
    assert!(
        wrong
            .err()
            .map_or_default(|f| f.message().to_owned())
            .contains("3 dimensions")
    );

    let found = index
        .query(&json!({ "vector": [1, 0, 0], "topK": 2, "returnValues": true, "returnMetadata": "all" }))
        .await
        .map_err(e)?;
    assert_eq!(found["count"], 2);
    assert_eq!(found["matches"][0]["id"], "a");
    assert!((found["matches"][0]["score"].as_f64().unwrap_or_default() - 1.0).abs() < 1e-6);
    assert_eq!(found["matches"][0]["values"], json!([1.0, 0.0, 0.0]));
    assert_eq!(found["matches"][1]["id"], "b");
    assert_eq!(found["matches"][1]["namespace"], "x");
    assert_eq!(found["matches"][1]["metadata"]["nested"]["k"], 1);

    // Filters apply before topK.
    let found = index
        .query(&json!({ "vector": [1, 0, 0], "topK": 1, "filter": { "genre": "drama", "year": { "$gt": 2000 } }, "returnMetadata": "indexed" }))
        .await
        .map_err(e)?;
    assert_eq!(found["matches"].as_array().map(Vec::len), Some(1));
    assert_eq!(found["matches"][0]["id"], "c");
    assert_eq!(
        found["matches"][0]["metadata"],
        json!({ "genre": "drama", "year": 2010 })
    );
    let found = index
        .query(&json!({ "vector": [1, 0, 0], "namespace": "x" }))
        .await
        .map_err(e)?;
    assert_eq!(found["count"], 1);
    let found = index
        .query(&json!({ "vector": [1, 0, 0], "filter": { "genre": { "$nin": ["drama"] } } }))
        .await
        .map_err(e)?;
    let ids: Vec<&str> = found["matches"]
        .as_array()
        .map_or_default(|m| m.iter().filter_map(|x| x["id"].as_str()).collect());
    assert_eq!(ids, ["b", "d"], "a missing key matches $nin");
    let found = index
        .query(&json!({ "vector": [1, 0, 0], "filter": { "nested.k": 1 } }))
        .await
        .map_err(e)?;
    assert_eq!(found["matches"][0]["id"], "b");
    let found = index
        .query(&json!({ "id": "c", "topK": 1 }))
        .await
        .map_err(e)?;
    assert_eq!(found["matches"][0]["id"], "c");
    let found = index.query(&json!({ "id": "nope" })).await.map_err(e)?;
    assert_eq!(found["count"], 0);

    let upserted = index
        .write(
            &json!({ "vectors": [{ "id": "a", "values": [0, 0, 1], "namespace": "y" }] }),
            true,
        )
        .await
        .map_err(e)?;
    assert_eq!(upserted["ids"], json!(["a"]));
    let got = index
        .get(&json!({ "ids": ["a", "nope", "c", "a"] }))
        .await
        .map_err(e)?;
    assert_eq!(got["vectors"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        got["vectors"][0],
        json!({ "id": "a", "values": [0.0, 0.0, 1.0], "namespace": "y" })
    );
    assert_eq!(got["vectors"][1]["metadata"]["year"], 2010);

    let deleted = index
        .delete(&json!({ "ids": ["a", "nope"] }))
        .await
        .map_err(e)?;
    assert_eq!(
        (deleted["count"].clone(), deleted["mutationId"].clone()),
        (json!(1), json!("4"))
    );
    let info = index.describe().await.map_err(e)?;
    assert_eq!(info["vectorCount"], 3);
    assert_eq!(info["dimensions"], 3);
    assert_eq!(info["metric"], "cosine");
    assert_eq!(info["processedUpToMutation"], 4);
    assert!(info["processedUpToDatetime"].as_i64().unwrap_or_default() > 1_700_000_000_000);

    // The metric's change rebuilds the HNSW index with its operator class.
    let opclass = |pool: PgPool, schema: String| async move {
        sqlx::query_scalar::<_, String>(
            "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = 'movies_hnsw'",
        )
        .bind(schema)
        .fetch_one(&pool)
        .await
        .map_err(|e| e.to_string())
    };
    assert!(
        opclass(pool.clone(), schema.to_owned())
            .await?
            .contains("vector_cosine_ops")
    );
    let l2 = Index::new(
        pool.clone(),
        format!("test/{schema}/l2"),
        schema,
        "movies",
        Settings {
            metric: Some("euclidean".into()),
            ..settings.clone()
        },
        Metric::Euclidean,
    );
    let found = l2
        .query(&json!({ "vector": [0, 1, 0], "topK": 1 }))
        .await
        .map_err(e)?;
    assert_eq!(found["matches"][0]["id"], "c");
    assert!(found["matches"][0]["score"].as_f64().unwrap_or(1.0).abs() < 1e-6);
    assert!(
        opclass(pool.clone(), schema.to_owned())
            .await?
            .contains("vector_l2_ops")
    );
    let dot = Index::new(
        pool.clone(),
        format!("test/{schema}/dot"),
        schema,
        "movies",
        Settings {
            metric: Some("dot-product".into()),
            ..settings.clone()
        },
        Metric::DotProduct,
    );
    let found = dot
        .query(&json!({ "vector": [0, 2, 0], "topK": 1 }))
        .await
        .map_err(e)?;
    assert!(
        (found["matches"][0]["score"].as_f64().unwrap_or_default() + 2.0).abs() < 1e-6,
        "{found}"
    );

    // Changed dimensions are refused.
    let wider = Index::new(
        pool.clone(),
        format!("test/{schema}/wide"),
        schema,
        "movies",
        Settings {
            dimensions: Some(4),
            ..settings
        },
        Metric::Cosine,
    );
    let refused = wider
        .describe()
        .await
        .err()
        .map_or_default(|f| f.message().to_owned());
    assert!(refused.contains("stores 3 dimensions"), "{refused}");
    Ok(())
}
