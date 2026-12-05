//! The query API against real SQLite files: results, batches, limits and refusals.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use http_body_util::BodyExt as _;
use opngw_database::{DatabaseSpec, Databases, Limits, Role, router, token_hash};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

const TOKEN: &str = "test-token";

struct Node {
    databases: Arc<Databases>,
    dir: std::path::PathBuf,
    id: Uuid,
}

async fn node(limits: Limits, max_bytes: u64) -> Node {
    let dir = std::env::temp_dir().join(format!("opngw-db-{}", Uuid::new_v4().simple()));
    let databases = Databases::open(&dir, limits)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let id = Uuid::new_v4();
    let failed = databases
        .sync(vec![DatabaseSpec {
            id,
            tenant: Uuid::nil(),
            token_hashes: vec![token_hash(TOKEN)],
            max_bytes,
            restore: None,
            role: Role::default(),
            replication_token_hash: None,
        }])
        .await;
    assert_eq!(failed, Vec::<Uuid>::new());
    Node { databases, dir, id }
}

impl Node {
    async fn query_as(&self, token: Option<&str>, id: Uuid, body: &Value) -> (u16, Value) {
        let mut request = axum::http::Request::post(format!("/v1/databases/{id}/query"))
            .header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let request = request
            .body(Body::from(body.to_string()))
            .unwrap_or_else(|e| panic!("{e}"));
        let response = router(Arc::clone(&self.databases))
            .oneshot(request)
            .await
            .unwrap_or_else(|e| match e {});
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.map_or_else(
            |_| axum::body::Bytes::new(),
            http_body_util::Collected::to_bytes,
        );
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn query(&self, body: Value) -> (u16, Value) {
        self.query_as(Some(TOKEN), self.id, &body).await
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn statements_return_rows_and_counters() {
    let db = node(Limits::default(), 1 << 30).await;
    let (status, body) = db
        .query(json!({ "batch": [
            { "sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT NOT NULL, done INTEGER, data BLOB, score REAL)" },
            { "sql": "INSERT INTO notes (title, done, data, score) VALUES (?1, ?2, ?3, ?4)",
              "params": ["first", true, { "blob": "AAEC" }, 1.5] },
            { "sql": "INSERT INTO notes (title, done) VALUES (?, ?)", "params": ["second", false] }
        ] }))
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["results"][1]["meta"]["changes"], 1);
    assert_eq!(body["results"][2]["meta"]["last_row_id"], 2);

    let (status, body) = db
        .query(json!({ "sql": "SELECT id, title, done, data, score FROM notes WHERE id >= ? ORDER BY id", "params": [1] }))
        .await;
    assert_eq!(status, 200, "{body}");
    let result = &body["results"][0];
    assert_eq!(
        result["columns"],
        json!(["id", "title", "done", "data", "score"])
    );
    assert_eq!(
        result["rows"],
        json!([[1, "first", 1, { "blob": "AAEC" }, 1.5], [2, "second", 0, null, null]])
    );
    assert_eq!(result["meta"]["changes"], 0);
}

#[tokio::test]
async fn a_batch_is_all_or_nothing() {
    let db = node(Limits::default(), 1 << 30).await;
    db.query(json!({ "sql": "CREATE TABLE t (v TEXT UNIQUE)" }))
        .await;
    let (status, body) = db
        .query(json!({ "batch": [
            { "sql": "INSERT INTO t VALUES ('a')" },
            { "sql": "INSERT INTO t VALUES ('a')" }
        ] }))
        .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error"]["code"], "sql");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .starts_with("statement 1:")
    );
    let (_, body) = db.query(json!({ "sql": "SELECT count(*) FROM t" })).await;
    assert_eq!(body["results"][0]["rows"], json!([[0]]));
}

#[tokio::test]
async fn dangerous_statements_are_refused() {
    let db = node(Limits::default(), 1 << 30).await;
    let copy = db.dir.join("copy.db");
    let other = db.dir.join("other.db");
    for sql in [
        format!("ATTACH DATABASE '{}' AS other", other.display()),
        "PRAGMA journal_mode = DELETE".to_owned(),
        "PRAGMA max_page_count = 1000000000".to_owned(),
        "BEGIN".to_owned(),
        "SAVEPOINT s".to_owned(),
        "SELECT load_extension('evil')".to_owned(),
        format!("VACUUM INTO '{}'", copy.display()),
        "CREATE TEMP TABLE scratch (b BLOB)".to_owned(),
        "CREATE TEMPORARY VIEW v AS SELECT 1".to_owned(),
    ] {
        let (status, body) = db.query(json!({ "sql": sql })).await;
        assert!(status == 403 || status == 400, "{sql}: {status} {body}");
        assert_ne!(body["error"]["code"], Value::Null, "{sql}: {body}");
    }
    assert!(!copy.exists() && !other.exists());
    let (_, body) = db.query(json!({ "sql": "PRAGMA journal_mode" })).await;
    assert_eq!(body["error"]["code"], "denied", "{body}");
    let (status, body) = db.query(json!({ "sql": "SELECT 1; SELECT 2" })).await;
    assert_eq!(status, 400, "{body}");
    // Introspection stays possible.
    db.query(json!({ "sql": "CREATE TABLE t (a INTEGER)" }))
        .await;
    let (status, body) = db.query(json!({ "sql": "PRAGMA table_info(t)" })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["results"][0]["rows"][0][1], "a");
    // Parameters must match.
    let (status, _) = db.query(json!({ "sql": "SELECT ?1", "params": [] })).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn limits_apply() {
    let limits = Limits {
        max_duration: Duration::from_millis(200),
        max_rows: 50,
        ..Limits::default()
    };
    let db = node(limits, 256 * 1024).await;
    let (status, body) = db
        .query(json!({ "sql": "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c" }))
        .await;
    assert_eq!(status, 408, "{body}");
    let (status, body) = db
        .query(json!({ "sql": "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 51) SELECT x FROM c" }))
        .await;
    assert_eq!(status, 413, "{body}");
    db.query(json!({ "sql": "CREATE TABLE big (b BLOB)" }))
        .await;
    let (status, body) = db
        .query(json!({ "sql": "INSERT INTO big SELECT randomblob(100000) FROM (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3)" }))
        .await;
    assert_eq!(status, 507, "{body}");
    // The node keeps working after each refusal.
    let (status, _) = db.query(json!({ "sql": "SELECT 1" })).await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn tokens_and_removal() {
    let db = node(Limits::default(), 1 << 30).await;
    let select = json!({ "sql": "SELECT 1" });
    assert_eq!(db.query_as(None, db.id, &select).await.0, 401);
    assert_eq!(db.query_as(Some("wrong"), db.id, &select).await.0, 403);
    assert_eq!(
        db.query_as(Some(TOKEN), Uuid::new_v4(), &select).await.0,
        404
    );
    db.query(json!({ "sql": "CREATE TABLE t (a INTEGER)" }))
        .await;
    let file = db.dir.join(format!("{}.db", db.id.simple()));
    assert!(file.exists());
    db.databases.sync(Vec::new()).await;
    assert!(!file.exists());
    assert_eq!(db.query_as(Some(TOKEN), db.id, &select).await.0, 404);
}
