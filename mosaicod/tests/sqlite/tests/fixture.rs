use mosaicod_db_sqlite as db;

#[tokio::test]
#[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
async fn keeps_databases_isolated() {
    let directory = tempfile::tempdir().expect("create temporary directory");
    let first_path = directory.path().join("first.sqlite");
    let second_path = directory.path().join("second.sqlite");
    let first = db::Database::try_new(&first_path)
        .await
        .expect("open first database");
    let second = db::Database::try_new(&second_path)
        .await
        .expect("open second database");
    db::testing::sequence_insert(&first, "sequence", 42)
        .await
        .expect("insert fixture");
    assert_eq!(
        db::testing::sequence_count(&second)
            .await
            .expect("count second database"),
        0
    );
    assert_eq!(
        db::testing::sequence_count(&first)
            .await
            .expect("count first database"),
        1
    );

    db::testing::sequence_insert(&second, "sequence", 43)
        .await
        .expect("reuse name in second database");
    db::testing::sequence_insert(&second, "another", 44)
        .await
        .expect("insert another sequence");
    assert_eq!(
        db::testing::sequence_count(&first)
            .await
            .expect("count first database"),
        1
    );
    first.close().await;
    assert_eq!(
        db::testing::sequence_count(&second)
            .await
            .expect("count second database"),
        2
    );

    let first = db::Database::try_new(&first_path)
        .await
        .expect("reopen first database");
    assert_eq!(
        db::testing::sequence_count(&first)
            .await
            .expect("count first database"),
        1
    );
    assert_eq!(
        db::testing::sequence_count(&second)
            .await
            .expect("count second database"),
        2
    );
    first.close().await;
    second.close().await;
}
