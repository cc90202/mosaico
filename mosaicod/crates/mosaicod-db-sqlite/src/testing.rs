//! Fixture operations for SQLite tests.

use crate::{Database, Error};

/// Inserts a sequence fixture with a name and a creation timestamp in Unix nanoseconds.
///
/// # Errors
///
/// Returns [`Error::BackendError`] if insertion fails, including a duplicate or empty name.
///
/// # Panics
///
/// Panics outside a Tokio runtime.
pub async fn sequence_insert(db: &Database, name: &str, created_at: i64) -> Result<(), Error> {
    sqlx::query!(
        "INSERT INTO sequence_t (locator_name, creation_unix_tstamp) VALUES (?1, ?2)",
        name,
        created_at
    )
    .execute(&db.pool)
    .await
    .map_err(|error| Error::BackendError(Box::new(error)))?;
    Ok(())
}

/// Returns the number of sequences in the database.
///
/// # Errors
///
/// Returns [`Error::BackendError`] if the query fails.
///
/// # Panics
///
/// Panics outside a Tokio runtime.
pub async fn sequence_count(db: &Database) -> Result<i64, Error> {
    sqlx::query_scalar!(r#"SELECT COUNT(*) AS "count!: i64" FROM sequence_t"#)
        .fetch_one(&db.pool)
        .await
        .map_err(|error| Error::BackendError(Box::new(error)))
}

#[cfg(test)]
pub(crate) async fn new_sequence_fixture(
    name: &str,
) -> (tempfile::TempDir, std::path::PathBuf, Database) {
    let directory = tempfile::tempdir().expect("create temporary directory");
    let path = directory.path().join("database.sqlite");
    let database = Database::try_new(&path)
        .await
        .expect("open migrated database");
    sequence_insert(&database, name, 42)
        .await
        .expect("insert fixture");
    (directory, path, database)
}

#[cfg(test)]
mod tests {
    use sqlx::error::ErrorKind;

    use super::*;

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn enforces_sequence_constraints() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let database = Database::try_new(&directory.path().join("database.sqlite"))
            .await
            .expect("open migrated database");
        sequence_insert(&database, "sequence", 42)
            .await
            .expect("insert fixture");
        for (name, expected) in [
            ("sequence", ErrorKind::UniqueViolation),
            ("", ErrorKind::CheckViolation),
        ] {
            assert_insert_error(&database, name, expected).await;
            assert_eq!(sequence_count(&database).await.expect("count sequences"), 1);
        }
        for id in [0_i64, i64::from(i32::MAX) + 1] {
            let error = sqlx::query(
                "INSERT INTO sequence_t (sequence_id, locator_name, creation_unix_tstamp)
                 VALUES (?, 'valid', 42)",
            )
            .bind(id)
            .execute(&database.pool)
            .await
            .expect_err("invalid sequence ID");
            assert_eq!(
                error.as_database_error().expect("constraint error").kind(),
                ErrorKind::CheckViolation
            );
            assert_eq!(sequence_count(&database).await.expect("count sequences"), 1);
        }
        sequence_insert(&database, "Sequence", 42)
            .await
            .expect("distinct case-sensitive name");
        assert_eq!(sequence_count(&database).await.expect("count sequences"), 2);

        let maximum = i64::from(i32::MAX);
        let stored: i64 = sqlx::query_scalar(
            "INSERT INTO sequence_t (sequence_id, locator_name, creation_unix_tstamp)
             VALUES (?, 'maximum', 42) RETURNING sequence_id",
        )
        .bind(maximum)
        .fetch_one(&database.pool)
        .await
        .expect("insert maximum valid ID");
        assert_eq!(stored, maximum);
        assert_insert_error(&database, "overflow", ErrorKind::CheckViolation).await;
        assert_eq!(sequence_count(&database).await.expect("count sequences"), 3);
        database.close().await;
    }

    async fn assert_insert_error(database: &Database, name: &str, expected: ErrorKind) {
        let error = sequence_insert(database, name, 42)
            .await
            .expect_err("invalid sequence");
        assert_eq!(database_error(&error).kind(), expected);
    }

    fn database_error(error: &Error) -> &dyn sqlx::error::DatabaseError {
        let Error::BackendError(source) = error else {
            panic!("expected backend error, got {error:?}");
        };
        source
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .unwrap_or_else(|| panic!("expected SQLite error, got {source:?}"))
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn creates_strict_sequence_table_with_creation_index() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let database = Database::try_new(&directory.path().join("database.sqlite"))
            .await
            .expect("open migrated database");
        let strict: bool = sqlx::query_scalar(
            "SELECT strict FROM pragma_table_list WHERE schema = 'main' AND name = 'sequence_t'",
        )
        .fetch_one(&database.pool)
        .await
        .expect("inspect sequence table");
        assert!(strict);
        let keys: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM pragma_index_info('sequence_creation_idx') ORDER BY seqno",
        )
        .fetch_all(&database.pool)
        .await
        .expect("read creation index");
        assert_eq!(keys, vec!["creation_unix_tstamp", "sequence_id"]);
        database.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn preserves_timestamp_range_and_ties() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let database = Database::try_new(&directory.path().join("database.sqlite"))
            .await
            .expect("open migrated database");
        for (name, timestamp) in [
            ("first", i64::MIN),
            ("second", i64::MAX),
            ("third", i64::MAX),
        ] {
            sequence_insert(&database, name, timestamp)
                .await
                .expect("insert fixture");
        }
        let timestamps: Vec<i64> =
            sqlx::query_scalar("SELECT creation_unix_tstamp FROM sequence_t ORDER BY sequence_id")
                .fetch_all(&database.pool)
                .await
                .expect("read timestamps");
        assert_eq!(timestamps, vec![i64::MIN, i64::MAX, i64::MAX]);
        database.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn never_reuses_deleted_sequence_ids_after_reopening() {
        let (_directory, path, database) = new_sequence_fixture("original").await;
        let removed_id: i64 = sqlx::query_scalar("DELETE FROM sequence_t RETURNING sequence_id")
            .fetch_one(&database.pool)
            .await
            .expect("delete only sequence");
        database.close().await;

        let database = Database::connect(&path).await.expect("reopen database");
        sequence_insert(&database, "replacement", 43)
            .await
            .expect("insert replacement");
        let replacement_id: i64 = sqlx::query_scalar("SELECT sequence_id FROM sequence_t")
            .fetch_one(&database.pool)
            .await
            .expect("read replacement ID");
        assert!(replacement_id > removed_id);
        database.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn sequence_count_fails_before_migration() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let database = Database::connect(&directory.path().join("database.sqlite"))
            .await
            .expect("open database");
        let error = sequence_count(&database)
            .await
            .expect_err("unmigrated database");
        assert_eq!(
            database_error(&error).message(),
            "no such table: sequence_t"
        );
        database.close().await;
    }
}
