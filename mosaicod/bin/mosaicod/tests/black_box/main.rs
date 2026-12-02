//! Black-box tests: they run the real `mosaicod` binary and only look at what it exposes from
//! the outside (exit code, output, network).
//!
//! The daemon reads its database and store settings from the same `MOSAICOD_*` variables as
//! the rest of the test suite.

mod daemon;
#[expect(dead_code, reason = "the daemon harness does not use it yet")]
mod env;
mod startup;
