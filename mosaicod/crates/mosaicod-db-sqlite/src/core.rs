use std::path::Path;

use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

use crate::Error;

// A single connection serializes access within each pool only.
const MAX_CONNECTIONS: u32 = 1;

/// A connection pool for a SQLite database file.
#[cfg_attr(test, derive(Debug))]
pub struct Database {
    pool: SqlitePool,
}

impl Database {
    /// Opens or creates a database file at an absolute path.
    ///
    /// The parent directory must exist. Opening the file does not validate its
    /// contents or guarantee that it is writable.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidPath`] if the path is relative, contains a NUL
    /// byte or cannot be represented as UTF-8. Returns [`Error::BackendError`]
    /// if the database cannot be opened.
    ///
    /// # Panics
    ///
    /// Panics when trying to open a file outside a Tokio runtime.
    pub async fn connect(path: &Path) -> Result<Self, Error> {
        if !path.is_absolute() || path.to_str().is_none_or(|path| path.contains('\0')) {
            return Err(Error::InvalidPath);
        }

        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(MAX_CONNECTIONS)
            .connect_with(options)
            .await
            .map_err(|error| Error::BackendError(Box::new(error)))?;
        Ok(Self { pool })
    }

    /// Closes the connection pool and waits for its connections to be returned.
    pub async fn close(self) {
        self.pool.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn rejects_invalid_paths() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        for path in [
            Path::new(""),
            Path::new("relative.sqlite"),
            Path::new(":memory:"),
            Path::new("sqlite:///tmp/db"),
            &directory.path().join("bad\0db"),
        ] {
            assert!(matches!(
                Database::connect(path).await,
                Err(Error::InvalidPath)
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let path = Path::new(std::ffi::OsStr::from_bytes(b"/tmp/\xff"));
            assert!(matches!(
                Database::connect(path).await,
                Err(Error::InvalidPath)
            ));
        }
        Database::connect(&directory.path().join("valid.sqlite"))
            .await
            .expect("open database at a valid absolute path")
            .close()
            .await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn reports_unopenable_paths() {
        const SQLITE_CANTOPEN: i32 = 14;

        let directory = tempfile::tempdir().expect("create temporary directory");
        let parent = directory.path().join("missing");
        let path = parent.join("database.sqlite");
        for invalid in [path.as_path(), directory.path()] {
            let error = Database::connect(invalid)
                .await
                .expect_err("cannot open database");
            let Error::BackendError(source) = error else {
                panic!("unexpected error for {invalid:?}: {error:?}");
            };
            let code = source
                .downcast_ref::<sqlx::Error>()
                .and_then(sqlx::Error::as_database_error)
                .and_then(|error| error.code())
                .expect("SQLite error code")
                .parse::<i32>()
                .expect("numeric result code");
            assert_eq!(code & 0xff, SQLITE_CANTOPEN);
        }
        assert!(!parent.exists());
        let database = Database::connect(&directory.path().join("database.sqlite"))
            .await
            .expect("open database");
        database.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn preserves_data_on_reconnect() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("database.sqlite");
        let database = Database::connect(&path).await.expect("open database");
        assert_eq!(database.pool.options().get_max_connections(), 1);
        let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&database.pool)
            .await
            .expect("read foreign key setting");
        assert_eq!(foreign_keys, 1);
        sqlx::query("CREATE TABLE sample_t (value INTEGER NOT NULL)")
            .execute(&database.pool)
            .await
            .expect("create table");
        sqlx::query("INSERT INTO sample_t VALUES (42)")
            .execute(&database.pool)
            .await
            .expect("insert data");
        let pool = database.pool.clone();
        database.close().await;
        assert!(pool.is_closed());
        assert_eq!(pool.size(), 0);

        let database = Database::connect(&path).await.expect("reopen database");
        let value: i64 = sqlx::query_scalar("SELECT value FROM sample_t")
            .fetch_one(&database.pool)
            .await
            .expect("read persisted data");
        assert_eq!(value, 42);
        database.close().await;
    }
}
