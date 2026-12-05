//! Continuous backups: every commit reaches the object store, a lost database comes back on
//! another node, and a restore can stop at a point in time.

use std::sync::Arc;
use std::time::Duration;

use opngw_database::backup::{self, MemoryStore, ObjectStore};
use opngw_database::{DatabaseSpec, Databases, Limits, Role, Statement, token_hash};
use uuid::Uuid;

fn spec(id: Uuid) -> DatabaseSpec {
    DatabaseSpec {
        id,
        tenant: Uuid::nil(),
        token_hashes: vec![token_hash("t")],
        max_bytes: 1 << 30,
        restore: None,
        role: Role::default(),
        replication_token_hash: None,
    }
}

fn sql(text: &str) -> Vec<Statement> {
    vec![Statement {
        sql: text.to_owned(),
        params: Vec::new(),
    }]
}

async fn node(store: &Arc<MemoryStore>, id: Uuid) -> (Arc<Databases>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("opngw-dbb-{}", Uuid::new_v4().simple()));
    let databases = Databases::open(&dir, Limits::default())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    databases.set_backup(Some(Arc::clone(store) as Arc<dyn ObjectStore>));
    assert_eq!(databases.sync(vec![spec(id)]).await, Vec::<Uuid>::new());
    (databases, dir)
}

/// Waits until the store holds a snapshot and `segments` WAL segments of the newest generation.
async fn uploaded(store: &MemoryStore, id: Uuid, segments: usize) {
    for _ in 0..200 {
        let generations = backup::generations(store, id).await.unwrap_or_default();
        if generations
            .last()
            .is_some_and(|g| g.snapshot && g.segments.len() >= segments)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("backups did not arrive");
}

async fn count(databases: &Databases, id: Uuid) -> serde_json::Value {
    let results = databases
        .query(id, "t", sql("SELECT count(*) FROM notes"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    results[0].rows[0][0].clone()
}

#[tokio::test]
async fn a_lost_database_comes_back_from_its_backup() {
    let store = Arc::new(MemoryStore::default());
    let id = Uuid::new_v4();
    let (first, first_dir) = node(&store, id).await;
    first
        .query(id, "t", sql("CREATE TABLE notes (v TEXT)"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for i in 0..5 {
        first
            .query(
                id,
                "t",
                sql(&format!("INSERT INTO notes VALUES ('note {i}')")),
            )
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    uploaded(&store, id, 6).await;
    let middle = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0));
    tokio::time::sleep(Duration::from_millis(20)).await;
    first
        .query(id, "t", sql("INSERT INTO notes VALUES ('late')"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    uploaded(&store, id, 7).await;

    // Another node without the file restores it with every commit.
    let (second, second_dir) = node(&store, id).await;
    assert_eq!(count(&second, id).await, 6);

    // A point-in-time restore stops before the last commit.
    let target = first_dir.join("restored.db");
    assert!(
        backup::restore(store.as_ref(), id, &target, Some(middle))
            .await
            .unwrap_or(false)
    );
    let restored = rusqlite::Connection::open(&target).unwrap_or_else(|e| panic!("{e}"));
    let rows: i64 = restored
        .query_row("SELECT count(*) FROM notes", [], |r| r.get(0))
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows, 5);

    // A requested restore rolls the serving database back, once per request.
    let restore = DatabaseSpec {
        restore: Some(("r1".into(), middle)),
        ..spec(id)
    };
    second.sync(vec![restore.clone()]).await;
    assert_eq!(count(&second, id).await, 5);
    second
        .query(id, "t", sql("INSERT INTO notes VALUES ('after')"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    second.sync(vec![restore]).await;
    assert_eq!(count(&second, id).await, 6);

    // Removing the database removes its backups.
    second.sync(Vec::new()).await;
    assert_eq!(
        backup::generations(store.as_ref(), id)
            .await
            .unwrap_or_default()
            .len(),
        0
    );
    let _ = std::fs::remove_dir_all(first_dir);
    let _ = std::fs::remove_dir_all(second_dir);
}
