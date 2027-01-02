/// Errors returned by the SQLite adapter.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The path must be absolute, valid UTF-8 and free of NUL bytes.
    #[error("invalid database path")]
    InvalidPath,

    /// An operation on the database failed.
    #[error("database operation failed")]
    BackendError(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// A schema migration failed.
    #[error("database migration failed")]
    MigrationError(#[source] Box<dyn std::error::Error + Send + Sync>),
}
