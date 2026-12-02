//! The daemon starts on its own database and store and answers basic requests.

use ::tests::actions;
use mosaicod_db as db;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::daemon::{self, Daemon};
use crate::env::TestEnv;

/// The pre-release the daemon reports: a build with debug assertions is a development build.
const PRE_RELEASE: &str = if cfg!(debug_assertions) { "devel" } else { "" };

/// The daemon answers the `info` action with the version it was built with.
#[sqlx::test(migrations = false)]
async fn daemon_answers_info_with_its_version(_pool: PgPoolOptions, database: PgConnectOptions) {
    let env = TestEnv::new(database);
    let mut daemon = Daemon::start(&env, 0);
    let mut client = daemon.connect().await;

    // The request has no timeout of its own: an answer that never ends must not block the test.
    let info = tokio::time::timeout(daemon::TIMEOUT, actions::server_info(&mut client))
        .await
        .expect("the daemon did not answer `info` in time")
        .unwrap();

    let package = env!("CARGO_PKG_VERSION");
    let expected = if PRE_RELEASE.is_empty() {
        package.to_owned()
    } else {
        format!("{package}-{PRE_RELEASE}")
    };
    assert_eq!(info.version, expected);
    let semver = info.semver.expect("semver is missing");
    assert_eq!(
        format!(
            "{major}.{minor}.{patch}",
            major = semver.major,
            minor = semver.minor,
            patch = semver.patch
        ),
        package
    );
    assert_eq!(semver.pre, PRE_RELEASE);
}

/// The daemon applies all its migrations to the database of the test it belongs to, which
/// nothing migrated before, not to a shared one.
#[sqlx::test(migrations = false)]
async fn daemon_migrates_its_own_database(pool: PgPoolOptions, database: PgConnectOptions) {
    let env = TestEnv::new(database);
    let pool = env.connect(pool).await;
    let migrated: bool = sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!migrated, "the test database should start empty");

    let mut daemon = Daemon::start(&env, 0);
    daemon.connect().await;

    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations WHERE success ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap_or_else(|e| panic!("the daemon did not migrate the test database: {e}"));
    let expected: Vec<i64> = db::testing::MIGRATOR
        .iter()
        .filter(|migration| !migration.migration_type.is_down_migration())
        .map(|migration| migration.version)
        .collect();
    assert_eq!(applied, expected, "the daemon should apply every migration");

    pool.close().await;
}
