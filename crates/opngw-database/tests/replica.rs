//! Read replicas and sessions (opngw ADR-0125): a replica on another node follows the primary
//! over HTTP, answers read-only batches of sessions at its bookmark, forwards writes, survives a
//! new generation and a reopened primary, and becomes the database when its node is promoted.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use http_body_util::BodyExt as _;
use opngw_database::{
    Bookmark, DatabaseSpec, Databases, Limits, Role, Statement, router, token_hash,
};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

const TOKEN: &str = "query-token";
const REPLICATION: &str = "replication-token";

fn spec(id: Uuid, role: Role, max_bytes: u64) -> DatabaseSpec {
    DatabaseSpec {
        id,
        tenant: Uuid::nil(),
        token_hashes: vec![token_hash(TOKEN)],
        max_bytes,
        restore: None,
        role,
        replication_token_hash: Some(token_hash(REPLICATION)),
    }
}

async fn databases() -> (Arc<Databases>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("opngw-rep-{}", Uuid::new_v4().simple()));
    let databases = Databases::open(&dir, Limits::default())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    (databases, dir)
}

/// Serves a node's API on a loopback port; its base URL.
async fn serve(databases: &Arc<Databases>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let address = listener.local_addr().unwrap_or_else(|e| panic!("{e}"));
    let app = router(Arc::clone(databases));
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("http://{address}")
}

async fn call(
    databases: &Arc<Databases>,
    method: &str,
    path: &str,
    token: &str,
    session: Option<&str>,
    body: Option<Value>,
) -> (u16, Value) {
    let mut request = axum::http::Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json");
    if let Some(session) = session {
        request = request.header("x-opngw-session", session);
    }
    let request = request
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
        .unwrap_or_else(|e| panic!("{e}"));
    let response = router(Arc::clone(databases))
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

async fn query(databases: &Arc<Databases>, id: Uuid, session: Option<&str>, body: Value) -> Value {
    let (status, body) = call(
        databases,
        "POST",
        &format!("/v1/databases/{id}/query"),
        TOKEN,
        session,
        Some(body),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    body
}

fn bookmark(body: &Value) -> Bookmark {
    body["bookmark"]
        .as_str()
        .and_then(|b| b.parse().ok())
        .unwrap_or_else(|| panic!("no bookmark in {body}"))
}

/// Waits until `check` holds for the replica's status.
async fn until_status(
    databases: &Arc<Databases>,
    id: Uuid,
    check: impl Fn(&Value) -> bool,
) -> Value {
    let mut last = Value::Null;
    for _ in 0..1500 {
        let (_, status) = call(
            databases,
            "GET",
            &format!("/v1/databases/{id}/replication"),
            TOKEN,
            None,
            None,
        )
        .await;
        if check(&status) {
            return status;
        }
        last = status;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the replica's status never matched: {last}");
}

/// A primary node, a replica node pulling from it over HTTP, and the database.
struct Pair {
    primary: Arc<Databases>,
    replica: Arc<Databases>,
    id: Uuid,
    dirs: [std::path::PathBuf; 2],
}

#[tokio::test]
async fn replicas_follow_the_primary_and_sessions_read_their_writes() {
    let pair = writes_and_session_reads().await;
    let at = many_commits_and_search(&pair).await;
    new_generations(&pair, at).await;
    reopened_primary_and_promotion(&pair).await;
    for dir in &pair.dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Writes through the replica's node run on the primary; sessions read them on the replica.
async fn writes_and_session_reads() -> Pair {
    let id = Uuid::new_v4();
    let (primary, primary_dir) = databases().await;
    assert_eq!(
        primary.sync(vec![spec(id, Role::Primary, 1 << 30)]).await,
        Vec::<Uuid>::new()
    );
    let url = serve(&primary).await;
    let (replica, replica_dir) = databases().await;
    let replica_role = Role::Replica {
        primary_url: url.clone(),
        token: REPLICATION.into(),
    };
    assert_eq!(
        replica
            .sync(vec![spec(id, replica_role.clone(), 1 << 30)])
            .await,
        Vec::<Uuid>::new()
    );

    // The replication API needs the replication token; a query token is not one.
    let (status, _) = call(
        &primary,
        "GET",
        &format!("/v1/databases/{id}/replication/frames?after=0000000000000000-0000000000000000"),
        TOKEN,
        None,
        None,
    )
    .await;
    assert_eq!(status, 403);

    // Writes sent to the replica's node run on the primary.
    let written = query(
        &replica,
        id,
        None,
        json!({ "batch": [
            { "sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)" },
            { "sql": "INSERT INTO notes (body) VALUES (?1)", "params": ["first"] },
        ]}),
    )
    .await;
    assert_eq!(written["results"][1]["meta"]["served_by_primary"], true);
    let after_write = bookmark(&written);

    // A session at that bookmark reads its write from the replica.
    let read = query(
        &replica,
        id,
        Some(&after_write.to_string()),
        json!({ "sql": "SELECT body FROM notes" }),
    )
    .await;
    assert_eq!(read["results"][0]["rows"], json!([["first"]]), "{read}");
    assert_eq!(
        read["results"][0]["meta"]["served_by_primary"], false,
        "{read}"
    );
    assert!(bookmark(&read) >= after_write);

    // Without a session the primary answers, as on D1.
    let primary_read = query(
        &replica,
        id,
        None,
        json!({ "sql": "SELECT count(*) FROM notes" }),
    )
    .await;
    assert_eq!(
        primary_read["results"][0]["meta"]["served_by_primary"],
        true
    );
    Pair {
        primary,
        replica,
        id,
        dirs: [primary_dir, replica_dir],
    }
}

/// Many commits and an FTS5 index reach the replica; its lag settles at zero. The primary's
/// position afterwards.
async fn many_commits_and_search(pair: &Pair) -> Bookmark {
    let (primary, replica, id) = (&pair.primary, &pair.replica, pair.id);
    let mut last = primary.position(id).unwrap_or_default();
    // Many commits, then a read at the last bookmark sees all of them.
    for i in 0..200 {
        let body = query(
            replica,
            id,
            Some(&last.to_string()),
            json!({ "sql": "INSERT INTO notes (body) VALUES (?1)", "params": [format!("note {i}")] }),
        )
        .await;
        last = bookmark(&body);
    }
    let count = query(
        replica,
        id,
        Some(&last.to_string()),
        json!({ "sql": "SELECT count(*) FROM notes" }),
    )
    .await;
    assert_eq!(count["results"][0]["rows"], json!([[201]]), "{count}");
    assert_eq!(count["results"][0]["meta"]["served_by_primary"], false);

    // Schema changes and full-text search reach the replica.
    query(
        replica,
        id,
        None,
        json!({ "batch": [
            { "sql": "CREATE VIRTUAL TABLE notes_fts USING fts5(body, content='notes', content_rowid='id')" },
            { "sql": "INSERT INTO notes_fts(notes_fts) VALUES ('rebuild')" },
        ]}),
    )
    .await;
    let search = query(
        replica,
        id,
        Some("first-unconstrained"),
        json!({ "sql": "SELECT count(*) FROM notes_fts WHERE notes_fts MATCH 'note'" }),
    )
    .await;
    // first-unconstrained may see an older state; a bookmark may not.
    let primary_now = primary.position(id).unwrap_or_default();
    let search_at = query(
        replica,
        id,
        Some(&primary_now.to_string()),
        json!({ "sql": "SELECT count(*) FROM notes_fts WHERE notes_fts MATCH 'note'" }),
    )
    .await;
    assert_eq!(
        search_at["results"][0]["rows"],
        json!([[200]]),
        "{search_at} {search}"
    );

    // Lag: in sync, one snapshot so far.
    let status = until_status(replica, id, |s| s["lag_commits"] == 0 && s["lag_ms"] == 0).await;
    assert_eq!(status["role"], "replica");
    assert_eq!(status["snapshots"], 1, "{status}");
    assert_eq!(status["bookmark"], primary_now.to_string());
    primary_now
}

/// A WAL beyond 64 MiB starts a new generation without a snapshot on a replica that kept up.
async fn new_generations(pair: &Pair, primary_now: Bookmark) {
    let (primary, replica, id) = (&pair.primary, &pair.replica, pair.id);
    // A WAL beyond 64 MiB starts a new generation; a replica that kept up continues without a
    // snapshot (one that was behind takes one: the old generation's frames are gone).
    for _ in 0..5 {
        let before = primary.position(id).unwrap_or_default().to_string();
        until_status(replica, id, |s| s["bookmark"] == before.as_str()).await;
        primary
            .query(
                id,
                TOKEN,
                vec![Statement {
                    sql: "INSERT INTO notes (body) VALUES (randomblob(15000000))".into(),
                    params: Vec::new(),
                }],
            )
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    let after_big = primary.position(id).unwrap_or_default();
    assert!(
        after_big.generation > primary_now.generation,
        "{after_big} {primary_now}"
    );
    let count = query(
        replica,
        id,
        Some(&after_big.to_string()),
        json!({ "sql": "SELECT count(*) FROM notes" }),
    )
    .await;
    assert_eq!(count["results"][0]["rows"], json!([[206]]), "{count}");
    let status = until_status(replica, id, |s| s["lag_commits"] == 0).await;
    assert_eq!(status["snapshots"], 1, "{status}");
}

/// A reopened primary makes the replica take a snapshot; a promoted replica keeps its copy.
async fn reopened_primary_and_promotion(pair: &Pair) {
    let (primary, replica, id) = (&pair.primary, &pair.replica, pair.id);
    // A reopened primary (new log, no previous generation) makes the replica take a snapshot.
    assert_eq!(
        primary.sync(vec![spec(id, Role::Primary, 2 << 30)]).await,
        Vec::<Uuid>::new()
    );
    let reopened = query(
        primary,
        id,
        None,
        json!({ "sql": "INSERT INTO notes (body) VALUES ('after reopening')" }),
    )
    .await;
    let count = query(
        replica,
        id,
        Some(&bookmark(&reopened).to_string()),
        json!({ "sql": "SELECT count(*) FROM notes" }),
    )
    .await;
    assert_eq!(count["results"][0]["rows"], json!([[207]]), "{count}");
    let status = until_status(replica, id, |s| s["snapshots"] == 2).await;
    assert_eq!(status["lag_commits"], 0, "{status}");

    // The replica's node becomes the primary: without a backup it keeps the replica's copy.
    assert_eq!(
        replica.sync(vec![spec(id, Role::Primary, 1 << 30)]).await,
        Vec::<Uuid>::new()
    );
    let promoted = query(
        replica,
        id,
        None,
        json!({ "sql": "SELECT count(*) FROM notes" }),
    )
    .await;
    assert_eq!(promoted["results"][0]["rows"], json!([[207]]), "{promoted}");
    assert_eq!(promoted["results"][0]["meta"]["served_by_primary"], true);

    // A database kept elsewhere loses its local files, not its backups.
    replica.sync_hosted(Vec::new(), &[id]).await;
    assert_eq!(
        std::fs::read_dir(&pair.dirs[1]).map_or(0, std::iter::Iterator::count),
        0
    );
}

#[tokio::test]
async fn a_replica_without_its_primary_forwards_and_reports_the_failure() {
    let id = Uuid::new_v4();
    let (replica, dir) = databases().await;
    let role = Role::Replica {
        primary_url: "http://127.0.0.1:9".into(),
        token: REPLICATION.into(),
    };
    assert_eq!(
        replica.sync(vec![spec(id, role, 1 << 30)]).await,
        Vec::<Uuid>::new()
    );
    let (status, body) = call(
        &replica,
        "POST",
        &format!("/v1/databases/{id}/query"),
        TOKEN,
        Some("first-unconstrained"),
        Some(json!({ "sql": "SELECT 1" })),
    )
    .await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "unavailable");
    let status = until_status(&replica, id, |s| !s["error"].is_null()).await;
    assert!(status["bookmark"].is_null(), "{status}");
    // A session header that is neither a constraint nor a bookmark is refused.
    let (status, _) = call(
        &replica,
        "POST",
        &format!("/v1/databases/{id}/query"),
        TOKEN,
        Some("latest"),
        Some(json!({ "sql": "SELECT 1" })),
    )
    .await;
    assert_eq!(status, 400);
    let _ = std::fs::remove_dir_all(dir);
}
