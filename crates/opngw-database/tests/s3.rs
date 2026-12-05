//! The backup client against opngw's own object storage: objects, multipart uploads, listings,
//! and a database restored on another node through it.

use std::sync::Arc;
use std::time::Duration;

use opngw_database::backup::{self, ObjectStore};
use opngw_database::s3::{S3Config, S3Store};
use opngw_database::{DatabaseSpec, Databases, Limits, Role, Statement, token_hash};
use opngw_storage::{AccessKey, Bucket, Storage};
use uuid::Uuid;

async fn storage() -> (S3Store, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("opngw-s3c-{}", Uuid::new_v4().simple()));
    let storage = Storage::open(&dir).await.unwrap_or_else(|e| panic!("{e}"));
    storage
        .sync(
            vec![Bucket {
                id: Uuid::from_u128(7),
                name: "opngw-backups".into(),
                tenant: Uuid::nil(),
                key: [9; 32],
            }],
            vec![AccessKey {
                id: "OGWBACKUPS0000000000".into(),
                secret: "backup-secret".into(),
                tenant: Uuid::nil(),
                buckets: vec!["opngw-backups".into()],
                write: true,
            }],
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let address = listener.local_addr().unwrap_or_else(|e| panic!("{e}"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, opngw_storage::s3::router(storage)).await;
    });
    let store = S3Store::new(S3Config {
        endpoint: format!("http://{address}"),
        bucket: "opngw-backups".into(),
        region: "auto".into(),
        access_key_id: "OGWBACKUPS0000000000".into(),
        secret_access_key: "backup-secret".into(),
    })
    .unwrap_or_else(|e| panic!("{e}"));
    (store, dir)
}

#[tokio::test]
async fn objects_large_files_and_listings() {
    let (store, dir) = storage().await;
    store
        .put("a/one", b"hello".to_vec())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        store.get("a/one").await.unwrap_or_default(),
        Some(b"hello".to_vec())
    );
    assert_eq!(store.get("a/missing").await.unwrap_or_default(), None);
    let big: Vec<u8> = (0..20 * 1024 * 1024u32)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let file = dir.join("big.bin");
    std::fs::write(&file, &big).unwrap_or_else(|e| panic!("{e}"));
    store
        .put_file("a/big", &file)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(store.get("a/big").await.unwrap_or_default(), Some(big));

    // Content types travel with uploads and downloads, also in parts.
    store
        .upload("a/typed", &file, Some("image/png"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let small = dir.join("small.txt");
    std::fs::write(&small, b"<p>hi</p>").unwrap_or_else(|e| panic!("{e}"));
    store
        .upload("a/page", &small, Some("text/html; charset=utf-8"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let down = dir.join("down");
    assert_eq!(
        store.download("a/typed", &down).await.unwrap_or_default(),
        Some("image/png".to_owned())
    );
    assert_eq!(
        std::fs::metadata(&down).map_or(0, |m| m.len()),
        20 * 1024 * 1024
    );
    assert_eq!(
        store.download("a/page", &down).await.unwrap_or_default(),
        Some("text/html; charset=utf-8".to_owned())
    );
    assert_eq!(
        store.download("a/none", &down).await.unwrap_or_default(),
        None
    );
    store
        .delete(vec!["a/typed".into(), "a/page".into()])
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        store.list("a/").await.unwrap_or_default(),
        ["a/big", "a/one"]
    );
    store
        .delete(vec!["a/one".into(), "a/big".into()])
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(store.list("a/").await.unwrap_or_default().len(), 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn databases_are_backed_up_to_the_object_storage() {
    let (store, dir) = storage().await;
    let store: Arc<dyn ObjectStore> = Arc::new(store);
    let id = Uuid::new_v4();
    let spec = DatabaseSpec {
        id,
        tenant: Uuid::nil(),
        token_hashes: vec![token_hash("t")],
        max_bytes: 1 << 30,
        restore: None,
        role: Role::default(),
        replication_token_hash: None,
    };
    let sql = |text: &str| {
        vec![Statement {
            sql: text.to_owned(),
            params: Vec::new(),
        }]
    };
    let first = Databases::open(&dir.join("a"), Limits::default())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    first.set_backup(Some(Arc::clone(&store)));
    first.sync(vec![spec.clone()]).await;
    first
        .query(id, "t", sql("CREATE TABLE t (v INTEGER)"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    first
        .query(id, "t", sql("INSERT INTO t VALUES (42)"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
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
    let second = Databases::open(&dir.join("b"), Limits::default())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    second.set_backup(Some(store));
    second.sync(vec![spec]).await;
    let rows = second
        .query(id, "t", sql("SELECT v FROM t"))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(rows[0].rows, [[serde_json::json!(42)]]);
    let _ = std::fs::remove_dir_all(dir);
}
