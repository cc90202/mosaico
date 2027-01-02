//! SQLite database connections.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `sqlite` | Enable the database adapter. | |
//! | `testing` | Enable the adapter for integration tests. | |

#[cfg(any(test, feature = "sqlite"))]
mod core;
#[cfg(any(test, feature = "sqlite"))]
pub use core::Database;

#[cfg(any(test, feature = "sqlite"))]
mod error;
#[cfg(any(test, feature = "sqlite"))]
pub use error::Error;
