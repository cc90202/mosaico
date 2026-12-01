//! Helpers for tests, here and in the crates depending on this one, enabled by the
//! `testing` feature.

use crate::{ConfigBuilder, builder::CONFIG, default::DefaultConfig};

/// Sets a configuration made of [`DefaultConfig::testing`], unless one is already set.
pub fn load() {
    set_config(ConfigBuilder::new().add_conf(DefaultConfig::testing()));
}

/// Sets a configuration built from `builder`, unless one is already set: the first
/// call in a test binary wins, the later ones do nothing.
///
/// # Panics
///
/// If `builder` fails to build.
#[expect(
    clippy::expect_used,
    reason = "testing helper: an invalid testing configuration is a bug in the test setup"
)]
fn set_config(builder: ConfigBuilder) {
    if CONFIG.get().is_none() {
        // Another test thread may set the configuration first: that one is kept.
        crate::set_config(builder.build(None).expect("invalid testing configuration")).ok();
    }
}
