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
            let Error::BackendError(source) = sequence_insert(&database, name, 42)
                .await
                .expect_err("invalid sequence")
            else {
                panic!("expected backend error");
            };
            let error = source
                .downcast_ref::<sqlx::Error>()
                .and_then(sqlx::Error::as_database_error)
                .expect("SQL constraint error");
            assert_eq!(error.kind(), expected);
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
        }
        sequence_insert(&database, "Sequence", 42)
            .await
            .expect("distinct case-sensitive name");
        assert_eq!(sequence_count(&database).await.expect("count sequences"), 2);
        database.close().await;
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
}
