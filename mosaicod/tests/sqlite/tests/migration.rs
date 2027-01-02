use mosaicod_db_sqlite as db;

#[tokio::test]
#[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
async fn applies_migrations_once() {
    let directory = tempfile::tempdir().expect("create temporary directory");
    let path = directory.path().join("database.sqlite");
    let database = db::Database::try_new(&path)
        .await
        .expect("open migrated database");
    db::testing::sequence_insert(&database, "sequence", 42)
        .await
        .expect("insert sequence");
    database.close().await;

    let database = db::Database::try_new(&path)
        .await
        .expect("reopen migrated database");
    assert_eq!(
        db::testing::sequence_count(&database)
            .await
            .expect("count sequences"),
        1
    );
    database.close().await;
}
