//! SQLite database connections and migrations.
//!
//! ## Feature flags
//!
//! | name | description | default |
//! |------|-------------|---------|
//! | `sqlite` | Enable the database adapter. | |
//! | `testing` | Enable database test utilities. | |

#[cfg(any(test, feature = "sqlite"))]
mod core;
#[cfg(any(test, feature = "sqlite"))]
pub use core::Database;

#[cfg(any(test, feature = "sqlite"))]
mod error;
#[cfg(any(test, feature = "sqlite"))]
pub use error::Error;

#[cfg(any(test, feature = "testing"))]
pub mod testing;
