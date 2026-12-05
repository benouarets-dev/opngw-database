//! Full-text search as Cloudflare D1 offers it: FTS5 tables with external content kept in sync by
//! triggers, `MATCH`, `bm25`, `snippet` and `highlight`, `fts5vocab`, backups and restores of the
//! shadow tables; every other virtual table module stays refused.

use std::sync::Arc;
use std::time::Duration;

use opngw_database::backup::{self, MemoryStore, ObjectStore};
use opngw_database::{
    DatabaseSpec, Databases, Limits, Outcome, Param, Role, Statement, token_hash,
};
use serde_json::{Value, json};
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

fn statement(sql: &str, params: Vec<Param>) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params,
    }
}

async fn node(store: Option<&Arc<MemoryStore>>, id: Uuid) -> (Arc<Databases>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("opngw-fts-{}", Uuid::new_v4().simple()));
    let databases = Databases::open(&dir, Limits::default())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    if let Some(store) = store {
        databases.set_backup(Some(Arc::clone(store) as Arc<dyn ObjectStore>));
    }
    assert_eq!(databases.sync(vec![spec(id)]).await, Vec::<Uuid>::new());
    (databases, dir)
}

async fn run(databases: &Databases, id: Uuid, statements: Vec<Statement>) -> Vec<Outcome> {
    databases
        .query(id, "t", statements)
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

async fn one(databases: &Databases, id: Uuid, sql: &str) -> Vec<Vec<Value>> {
    run(databases, id, vec![statement(sql, Vec::new())])
        .await
        .remove(0)
        .rows
}

/// What Strata creates for a search column: an FTS5 table with external content and the triggers
/// that keep it in sync.
const SCHEMA: [&str; 5] = [
    "CREATE TABLE articles (id INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL)",
    "CREATE VIRTUAL TABLE articles_search_fts USING fts5(title, body, content='articles', \
     content_rowid='id', tokenize='unicode61 remove_diacritics 2')",
    "CREATE TRIGGER articles_search_ai AFTER INSERT ON articles BEGIN \
     INSERT INTO articles_search_fts(rowid, title, body) VALUES (new.id, new.title, new.body); END",
    "CREATE TRIGGER articles_search_ad AFTER DELETE ON articles BEGIN \
     INSERT INTO articles_search_fts(articles_search_fts, rowid, title, body) \
     VALUES ('delete', old.id, old.title, old.body); END",
    "CREATE TRIGGER articles_search_au AFTER UPDATE ON articles BEGIN \
     INSERT INTO articles_search_fts(articles_search_fts, rowid, title, body) \
     VALUES ('delete', old.id, old.title, old.body); \
     INSERT INTO articles_search_fts(rowid, title, body) VALUES (new.id, new.title, new.body); END",
];

async fn create(databases: &Databases, id: Uuid) {
    run(
        databases,
        id,
        SCHEMA
            .iter()
            .map(|sql| statement(sql, Vec::new()))
            .collect(),
    )
    .await;
    let rows = [
        (
            "Rust and SQLite",
            "An embedded database with full-text search.",
        ),
        ("Cooking pasta", "Boil water, add salt, then the pasta."),
        ("Café culture", "Search for the best coffee in town."),
    ];
    run(
        databases,
        id,
        rows.iter()
            .map(|(title, body)| {
                statement(
                    "INSERT INTO articles (title, body) VALUES (?1, ?2)",
                    vec![Param::Text((*title).into()), Param::Text((*body).into())],
                )
            })
            .collect(),
    )
    .await;
}

/// Ids matching `query`, in order.
async fn search(databases: &Databases, id: Uuid, query: &str) -> Vec<Value> {
    let mut ids = run(
        databases,
        id,
        vec![statement(
            "SELECT rowid FROM articles_search_fts WHERE articles_search_fts MATCH ?1 \
             ORDER BY bm25(articles_search_fts, 10.0, 1.0)",
            vec![Param::Text(query.into())],
        )],
    )
    .await
    .remove(0)
    .rows
    .into_iter()
    .map(|mut row| row.remove(0))
    .collect::<Vec<_>>();
    ids.sort_by_key(Value::as_i64);
    ids
}

#[tokio::test]
async fn fts5_tables_with_triggers_search_rank_and_snippet() {
    let id = Uuid::new_v4();
    let (databases, dir) = node(None, id).await;
    create(&databases, id).await;

    assert_eq!(
        search(&databases, id, "search").await,
        vec![json!(1), json!(3)]
    );
    // remove_diacritics: "cafe" finds "Café".
    assert_eq!(search(&databases, id, "cafe").await, vec![json!(3)]);
    assert_eq!(search(&databases, id, "title:pasta").await, vec![json!(2)]);

    let rows = one(
        &databases,
        id,
        "SELECT highlight(articles_search_fts, 0, '<b>', '</b>'), \
         snippet(articles_search_fts, 1, '[', ']', '…', 4), \
         bm25(articles_search_fts) < 0 \
         FROM articles_search_fts WHERE articles_search_fts MATCH 'sqlite'",
    )
    .await;
    assert_eq!(
        rows,
        vec![vec![
            json!("Rust and <b>SQLite</b>"),
            json!("An embedded database with…"),
            json!(1)
        ]]
    );

    // The triggers follow updates and deletes.
    run(
        &databases,
        id,
        vec![
            statement(
                "UPDATE articles SET body = 'No more searching here.' WHERE id = 3",
                vec![],
            ),
            statement("DELETE FROM articles WHERE id = 1", vec![]),
        ],
    )
    .await;
    assert_eq!(search(&databases, id, "search").await, Vec::<Value>::new());
    assert_eq!(search(&databases, id, "searching").await, vec![json!(3)]);

    // FTS5's own commands and the vocabulary tables work as in D1.
    one(
        &databases,
        id,
        "INSERT INTO articles_search_fts(articles_search_fts) VALUES ('rebuild')",
    )
    .await;
    one(
        &databases,
        id,
        "INSERT INTO articles_search_fts(articles_search_fts) VALUES ('integrity-check')",
    )
    .await;
    one(
        &databases,
        id,
        "CREATE VIRTUAL TABLE articles_vocab USING fts5vocab(articles_search_fts, 'row')",
    )
    .await;
    let terms = one(
        &databases,
        id,
        "SELECT term FROM articles_vocab WHERE term = 'pasta'",
    )
    .await;
    assert_eq!(terms, vec![vec![json!("pasta")]]);
    one(&databases, id, "DROP TABLE articles_vocab").await;

    // The shadow tables stay read-only to queries (defensive mode).
    let error = databases
        .query(
            id,
            "t",
            vec![statement("DELETE FROM articles_search_fts_data", vec![])],
        )
        .await
        .expect_err("shadow tables are read-only");
    assert!(error.contains("may not be modified"), "{error}");

    // Dropping the table drops its shadow tables.
    one(&databases, id, "DROP TABLE articles_search_fts").await;
    let left = one(
        &databases,
        id,
        "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'articles_search_fts%'",
    )
    .await;
    assert_eq!(left, vec![vec![json!(0)]]);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn other_virtual_table_modules_stay_refused() {
    let id = Uuid::new_v4();
    let (databases, dir) = node(None, id).await;
    for sql in [
        "CREATE VIRTUAL TABLE r USING rtree(id, min_x, max_x)",
        "CREATE VIRTUAL TABLE f4 USING fts4(body)",
        "CREATE VIRTUAL TABLE f3 USING fts3(body)",
        "CREATE VIRTUAL TABLE s USING dbstat",
    ] {
        let error = databases
            .query(id, "t", vec![statement(sql, vec![])])
            .await
            .expect_err(sql);
        assert!(error.contains("not allowed"), "{sql}: {error}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn backups_and_restores_carry_the_search_index() {
    let store = Arc::new(MemoryStore::default());
    let id = Uuid::new_v4();
    let (first, first_dir) = node(Some(&store), id).await;
    create(&first, id).await;
    // Schema (1) and rows (2): two committed requests after the snapshot.
    for _ in 0..200 {
        let generations = backup::generations(store.as_ref(), id)
            .await
            .unwrap_or_default();
        if generations
            .last()
            .is_some_and(|g| g.snapshot && g.segments.len() >= 2)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Another node without the file restores it, the index included.
    let (second, second_dir) = node(Some(&store), id).await;
    assert_eq!(
        search(&second, id, "search").await,
        vec![json!(1), json!(3)]
    );
    one(
        &second,
        id,
        "INSERT INTO articles_search_fts(articles_search_fts) VALUES ('integrity-check')",
    )
    .await;
    // The restored triggers keep working.
    run(
        &second,
        id,
        vec![statement(
            "INSERT INTO articles (title, body) VALUES ('Search engines', 'Ranking')",
            vec![],
        )],
    )
    .await;
    assert_eq!(
        search(&second, id, "search").await,
        vec![json!(1), json!(3), json!(4)]
    );
    let _ = std::fs::remove_dir_all(first_dir);
    let _ = std::fs::remove_dir_all(second_dir);
}
