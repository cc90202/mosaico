use std::path::Path;

use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

use crate::Error;

// A single connection serializes access within each pool only.
const MAX_CONNECTIONS: u32 = 1;
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// A connection pool for a SQLite database file.
#[cfg_attr(test, derive(Debug))]
pub struct Database {
    pub(crate) pool: SqlitePool,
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

    /// Applies pending migrations to the database.
    ///
    /// Callers must serialize migrations against the same database file.
    /// On error, earlier migrations remain applied. The history table may exist
    /// and the current migration may already have committed.
    ///
    /// # Errors
    ///
    /// Returns [`Error::MigrationError`] if applying or recording a migration fails
    /// or the recorded history does not match the embedded migrations.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime.
    pub async fn migrate(&self) -> Result<(), Error> {
        MIGRATOR
            .run(&self.pool)
            .await
            .map_err(|error| Error::MigrationError(Box::new(error)))
    }

    /// Opens or creates the database at an absolute path and applies pending migrations.
    ///
    /// Serialize calls against the same file. If migration fails, the file may
    /// remain with the changes described in [`Self::migrate`].
    ///
    /// # Errors
    ///
    /// Returns the errors documented by [`Self::connect`] and [`Self::migrate`].
    ///
    /// # Panics
    ///
    /// Panics when trying to open a file outside a Tokio runtime.
    pub async fn try_new(path: &Path) -> Result<Self, Error> {
        let database = Self::connect(path).await?;
        if let Err(error) = database.migrate().await {
            database.close().await;
            return Err(error);
        }
        Ok(database)
    }

    /// Closes the connection pool and waits for its connections to be returned.
    pub async fn close(self) {
        self.pool.close().await;
    }
}

#[cfg(test)]
mod tests {
    use sqlx::migrate::MigrateError;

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
            assert_sqlite_code(source.downcast_ref().expect("SQLx error"), SQLITE_CANTOPEN);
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

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn applies_migrations_once() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("database.sqlite");
        let database = Database::connect(&path).await.expect("open database");
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'sequence_t')",
        )
        .fetch_one(&database.pool)
        .await
        .expect("inspect schema");
        assert!(!exists);
        database.migrate().await.expect("apply migration");
        crate::testing::sequence_insert(&database, "sequence", 42)
            .await
            .expect("insert fixture");
        database.migrate().await.expect("repeat migrations");
        let history: Vec<(i64, bool)> =
            sqlx::query_as("SELECT version, success FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&database.pool)
                .await
                .expect("read migration history");
        let expected: Vec<_> = MIGRATOR
            .iter()
            .map(|migration| (migration.version, true))
            .collect();
        assert_eq!(history, expected);
        let timestamp: i64 = sqlx::query_scalar(
            "SELECT creation_unix_tstamp FROM sequence_t WHERE locator_name = 'sequence'",
        )
        .fetch_one(&database.pool)
        .await
        .expect("read persisted timestamp");
        assert_eq!(timestamp, 42);
        database.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn preserves_conflicting_schema_on_migration_failure() {
        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("database.sqlite");
        let database = Database::connect(&path).await.expect("open database");
        sqlx::query("CREATE TABLE sequence_t (value INTEGER NOT NULL)")
            .execute(&database.pool)
            .await
            .expect("create conflicting schema");
        sqlx::query("INSERT INTO sequence_t VALUES (42)")
            .execute(&database.pool)
            .await
            .expect("insert data");
        database.close().await;
        let result = Database::try_new(&path).await;
        let Err(Error::MigrationError(source)) = result else {
            panic!("expected a migration error");
        };
        assert!(matches!(source.downcast_ref::<MigrateError>(),
            Some(MigrateError::ExecuteMigration(_, version))
                if *version == MIGRATOR.iter().next().expect("migration").version));
        let database = Database::connect(&path).await.expect("reopen database");
        let recorded: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&database.pool)
            .await
            .expect("read migration history");
        assert_eq!(recorded, 0);
        let value: i64 = sqlx::query_scalar("SELECT value FROM sequence_t")
            .fetch_one(&database.pool)
            .await
            .expect("read preserved data");
        assert_eq!(value, 42);
        database.close().await;
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn preserves_invalid_database_contents() {
        const SQLITE_NOTADB: i32 = 26;

        let directory = tempfile::tempdir().expect("create temporary directory");
        let path = directory.path().join("database.sqlite");
        let contents = [b'x'; 128];
        std::fs::write(&path, contents).expect("write non-database contents");
        let Err(Error::MigrationError(source)) = Database::try_new(&path).await else {
            panic!("expected a migration error");
        };
        let Some(MigrateError::Execute(error)) = source.downcast_ref() else {
            panic!("expected a database error while initializing migration history");
        };
        assert_sqlite_code(error, SQLITE_NOTADB);
        assert_eq!(
            std::fs::read(path).expect("read original contents"),
            contents
        );
    }

    fn assert_sqlite_code(error: &sqlx::Error, expected: i32) {
        let code = error
            .as_database_error()
            .and_then(|error| error.code())
            .expect("SQLite error code")
            .parse::<i32>()
            .expect("numeric result code");
        assert_eq!(code & 0xff, expected, "{error}");
    }

    async fn migration_history_error(statement: &'static str, version: i64) -> MigrateError {
        let (_directory, path, database) = crate::testing::new_sequence_fixture("sequence").await;
        let updated = sqlx::query(statement)
            .bind(version)
            .execute(&database.pool)
            .await
            .expect("modify migration history");
        assert_eq!(updated.rows_affected(), 1);
        database.close().await;

        let result = Database::try_new(&path).await;
        let Err(Error::MigrationError(source)) = result else {
            panic!("expected a migration error, got {result:?}");
        };
        let database = Database::connect(&path).await.expect("reopen database");
        assert_eq!(
            crate::testing::sequence_count(&database)
                .await
                .expect("count sequences"),
            1
        );
        database.close().await;
        *source
            .downcast::<MigrateError>()
            .expect("SQLx migration error")
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn rejects_changed_migration_checksum() {
        let version = MIGRATOR.iter().next().expect("migration").version;
        let error = migration_history_error(
            "UPDATE _sqlx_migrations SET checksum = X'00' WHERE version = ?",
            version,
        )
        .await;
        assert!(
            matches!(error, MigrateError::VersionMismatch(v) if v == version),
            "expected version {version}, got {error:?}"
        );
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn rejects_dirty_migration() {
        let version = MIGRATOR.iter().next().expect("migration").version;
        let error = migration_history_error(
            "UPDATE _sqlx_migrations SET success = 0 WHERE version = ?",
            version,
        )
        .await;
        assert!(
            matches!(error, MigrateError::Dirty(v) if v == version),
            "expected version {version}, got {error:?}"
        );
    }

    #[sqlx::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
    async fn rejects_unknown_migration_version() {
        let version = MIGRATOR.iter().last().expect("migration").version + 1;
        let error = migration_history_error(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
             VALUES (?, 'unknown', 1, X'00', 0)",
            version,
        )
        .await;
        assert!(
            matches!(error, MigrateError::VersionMissing(v) if v == version),
            "expected version {version}, got {error:?}"
        );
    }

    #[cfg(unix)]
    mod read_only {
        use std::fs::{OpenOptions, Permissions, set_permissions};
        use std::io::ErrorKind;
        use std::os::unix::fs::PermissionsExt;

        use super::*;
        use crate::testing::{sequence_count, sequence_insert};

        const SQLITE_READONLY: i32 = 8;

        fn make_read_only(path: &Path) -> Option<Permissions> {
            let original = path.metadata().expect("read file metadata").permissions();
            set_permissions(path, Permissions::from_mode(0o400)).expect("make file read-only");
            match OpenOptions::new().read(true).write(true).open(path) {
                Err(error) if error.kind() == ErrorKind::PermissionDenied => Some(original),
                Err(error) => panic!("unexpected error probing write access to {path:?}: {error}"),
                Ok(_) => {
                    set_permissions(path, original).expect("restore file permissions");
                    assert!(
                        std::env::var("CI").as_deref() != Ok("true"),
                        "Run read-only tests without privileges that bypass mode 0400"
                    );
                    eprintln!("Skipping read-only test because mode 0400 allows writes here");
                    None
                }
            }
        }

        #[sqlx::test]
        #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
        async fn opens_read_only_database_but_rejects_writes() {
            let (_directory, path, database) =
                crate::testing::new_sequence_fixture("sequence").await;
            database.close().await;
            let Some(original) = make_read_only(&path) else {
                return;
            };

            let database = Database::connect(&path)
                .await
                .expect("reopen read-only database");
            assert_eq!(sequence_count(&database).await.expect("read database"), 1);
            let error = sequence_insert(&database, "another", 43)
                .await
                .expect_err("read-only database");
            let Error::BackendError(source) = error else {
                panic!("expected backend error, got {error:?}");
            };
            assert_sqlite_code(source.downcast_ref().expect("SQLx error"), SQLITE_READONLY);
            assert_eq!(sequence_count(&database).await.expect("read database"), 1);
            database.close().await;
            set_permissions(&path, original).expect("restore file permissions");
        }

        #[sqlx::test]
        #[cfg_attr(miri, ignore = "Miri cannot execute SQLite C code")]
        async fn rejects_migrations_on_read_only_database() {
            let directory = tempfile::tempdir().expect("create temporary directory");
            let path = directory.path().join("database.sqlite");
            let database = Database::connect(&path).await.expect("open database");
            database.close().await;
            let Some(original) = make_read_only(&path) else {
                return;
            };

            let result = Database::try_new(&path).await;
            let Err(Error::MigrationError(source)) = result else {
                panic!("expected a migration error, got {result:?}");
            };
            let Some(MigrateError::Execute(error)) = source.downcast_ref() else {
                panic!("expected an error creating migration history, got {source:?}");
            };
            assert_sqlite_code(error, SQLITE_READONLY);
            set_permissions(&path, original).expect("restore file permissions");
        }
    }
}
