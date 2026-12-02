//! Black-box tests: they run the real `mosaicod` binary and only look at what it exposes from
//! the outside (exit code, output, network).
//!
//! Every test gets its own database and its own store directory (see [`env::TestEnv`]), and
//! the daemon runs its own migrations, as in production. The database is created by
//! `#[sqlx::test]` from `DATABASE_URL`; the daemon reads the password from
//! `MOSAICOD_DB_PASSWORD`, like the rest of the test suite, or from the file that
//! `MOSAICOD_DB_PASSWORD_FILE` names.

mod daemon;
mod env;
mod lifecycle;
mod roundtrip;
mod smoke;
mod startup;
mod transfer;
