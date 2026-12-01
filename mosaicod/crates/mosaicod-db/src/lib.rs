mod core;
pub(crate) use core::UNREGISTERED;
pub use core::{AsExec, Config, Cx, Database, DatabaseType, RowLocking, Tx};

mod error;
pub use error::Error;

mod sql;
#[cfg(any(test, feature = "testing"))]
pub use core::testing;

pub use sql::*;
