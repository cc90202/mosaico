use mosaicod_db_sqlite as db;

#[tokio::test]
#[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
async fn creates_file_and_reconnects() {
    let directory = tempfile::tempdir().expect("create temporary directory");
    let path = directory.path().join("database.sqlite");
    assert!(!path.exists());
    db::Database::connect(&path)
        .await
        .expect("open database")
        .close()
        .await;
    assert!(path.is_file());
    db::Database::connect(&path)
        .await
        .expect("reopen database")
        .close()
        .await;
}
