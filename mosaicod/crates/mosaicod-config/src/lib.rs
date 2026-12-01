#![cfg_attr(
    test,
    allow(
        clippy::too_many_lines,
        clippy::cast_possible_truncation,
        reason = "test code; production code is held to these lints by the non-test build"
    )
)]

mod builder;
pub use builder::*;

mod file;
pub use file::*;

pub mod default;
pub mod param;

#[cfg(any(test, feature = "testing"))]
pub mod testing;
