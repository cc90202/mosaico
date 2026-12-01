#![cfg_attr(
    test,
    allow(
        clippy::too_many_lines,
        clippy::cast_possible_truncation,
        reason = "test code; production code is held to these lints by the non-test build"
    )
)]

pub mod cleanup;
pub use cleanup::*;

pub mod store_optimizer;
pub use store_optimizer::*;
