//!
//! Format properties definitions
//!
//! This module implements the Strategy pattern to encapsulate format-specific
//! configurations. Each format variant has its own strategy that defines compression settings,
//! file extensions, and reading options.

use std::sync::Arc;

use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::ListingOptions;
use datafusion::prelude::*;
use mosaicod_config::default;
use mosaicod_core::{constants, traits::AsExtension, types};
use parquet::{
    basic::{Compression, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties, WriterVersion},
    schema::types::ColumnPath,
};

// ////////////////////////////////////////////////////////////////////////////
// Format Properties Traits
// ////////////////////////////////////////////////////////////////////////////

/// Base strategy trait for all storage formats.
///
/// This trait defines the minimal interface that all formats must satisfy,
/// regardless of their underlying storage mechanism (Parquet, point clouds, etc.).
///
/// This follows the Strategy pattern to adhere to the Open/Closed Principle:
/// - Open for extension: New formats can be added by implementing this trait
/// - Closed for modification: Existing code doesn't need to change when adding formats.
pub trait FormatProperties: AsExtension + Send + Sync {
    /// Returns a human-readable name for this format strategy.
    fn name(&self) -> &'static str;
}

/// Strategy trait for Parquet-based storage formats.
///
/// Extends `FormatStrategy` with Parquet-specific configuration for compression,
/// statistics, and DataFusion integration. Formats that store data as Parquet
/// files should implement this trait.
pub trait ParquetFormatProperties: FormatProperties {
    /// Returns the Parquet writer properties configured for this format.
    fn writer_properties(&self) -> WriterProperties;

    /// Returns DataFusion ListingOptions configured for reading files in this format.
    fn listing_options(&self) -> ListingOptions {
        // Keep schema/field-level metadata (e.g. client-supplied metadata written at
        // `do_put` time) instead of having DataFusion strip it during schema inference.
        let parquet_format = ParquetFormat::default().with_skip_metadata(false);

        ListingOptions::new(Arc::new(parquet_format))
            .with_file_extension(format!(".{}", self.as_extension()))
            .with_file_sort_order(vec![vec![
                // null_first set to FALSE to match datafusion ASC ordering while retrieving data.
                col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP).sort(true, false),
            ]])
    }

    /// Preallocates memory for the internal writer buffer to avoid dynamic resizing.
    ///
    /// Set this close to your target chunk size, accounting for potential
    /// serialization overshoot. Different compression formats and schemas
    /// will affect the final peak memory footprint.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a buffer size estimate: dropping the fraction is intended"
    )]
    fn buffer_capacity(&self) -> usize {
        // (cabba) NOTE: not tuned yet :)
        ((default::params()
            .parquet_in_memory_encoding_buffer_size
            .value as f64)
            * 1.1) as usize
    }
}

// ////////////////////////////////////////////////////////////////////////////
// Formats Implementation
// ////////////////////////////////////////////////////////////////////////////

/// Writer properties of the ZSTD-compressed formats, with optimized timestamp column handling:
/// - Timestamp column is uncompressed for fast range queries
/// - Bloom filters enabled on timestamp for efficient filtering
/// - Page-level statistics on timestamp for predicate pushdown.
#[expect(
    clippy::expect_used,
    reason = "called only with the `COMPRESSION_LEVEL` constants of the formats, which are valid"
)]
fn zstd_writer_properties(compression_level: i32) -> WriterProperties {
    let ts_path = ColumnPath::from(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP);

    WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(compression_level).expect("valid ZSTD compression level"),
        ))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        // Timestamp column: uncompressed for fast seeking
        .set_column_compression(ts_path.clone(), Compression::UNCOMPRESSED)
        .set_column_statistics_enabled(ts_path.clone(), EnabledStatistics::Page)
        .set_column_bloom_filter_enabled(ts_path, true)
        .build()
}

/// Strategy for standard columnar data with fixed-width columns.
/// Uses Parquet 2.0 with default compression settings.
#[derive(Debug, Clone, Copy)]
pub struct DefaultFormatProperties;

impl AsExtension for DefaultFormatProperties {
    fn as_extension(&self) -> String {
        constants::ext::PARQUET.to_owned()
    }
}

impl FormatProperties for DefaultFormatProperties {
    fn name(&self) -> &'static str {
        "default"
    }
}

impl ParquetFormatProperties for DefaultFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .build()
    }
}

/// Properties for ragged/variable-length data (nested or list-like structures).
///
/// Uses ZSTD level 5 compression with optimized timestamp column handling:
/// - Timestamp column is uncompressed for fast range queries
/// - Bloom filters enabled on timestamp for efficient filtering
/// - Page-level statistics on timestamp for predicate pushdown.
#[derive(Debug, Clone, Copy)]
pub struct RaggedFormatProperties;

impl RaggedFormatProperties {
    /// ZSTD compression level 5 provides good balance between compression ratio
    /// and speed for variable-length data structures.
    const COMPRESSION_LEVEL: i32 = 5;
}

impl AsExtension for RaggedFormatProperties {
    fn as_extension(&self) -> String {
        constants::ext::PARQUET.to_owned()
    }
}

impl FormatProperties for RaggedFormatProperties {
    fn name(&self) -> &'static str {
        "ragged"
    }
}

impl ParquetFormatProperties for RaggedFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        zstd_writer_properties(Self::COMPRESSION_LEVEL)
    }
}

/// Format properties for images and dense multi-dimensional arrays.
///
/// Uses ZSTD level 5 compression with optimized timestamp column handling:
/// - Timestamp column is uncompressed for fast range queries
/// - Bloom filters enabled on timestamp for efficient filtering
/// - Page-level statistics on timestamp for predicate pushdown.
#[derive(Debug, Clone, Copy)]
pub struct ImageFormatProperties;

impl ImageFormatProperties {
    /// ZSTD compression level 5 provides good balance between compression ratio
    /// and speed for image data.
    const COMPRESSION_LEVEL: i32 = 5;
}

impl AsExtension for ImageFormatProperties {
    fn as_extension(&self) -> String {
        constants::ext::PARQUET.to_owned()
    }
}

impl FormatProperties for ImageFormatProperties {
    fn name(&self) -> &'static str {
        "image"
    }
}

impl ParquetFormatProperties for ImageFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        zstd_writer_properties(Self::COMPRESSION_LEVEL)
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "a buffer size estimate: dropping the fraction is intended"
    )]
    fn buffer_capacity(&self) -> usize {
        // (cabba) NOTE: not tuned yet :)
        ((default::params()
            .parquet_in_memory_encoding_buffer_size
            .value as f64)
            * 1.3) as usize
    }
}

/// The properties of a format chosen at runtime from a [`types::Format`].
///
/// Each call is dispatched to the format's properties with a `match`, without a
/// trait object: no allocation and no virtual call.
#[derive(Debug, Clone, Copy)]
pub enum AnyFormatProperties {
    Default(DefaultFormatProperties),
    Ragged(RaggedFormatProperties),
    Image(ImageFormatProperties),
}

impl AsExtension for AnyFormatProperties {
    fn as_extension(&self) -> String {
        match self {
            Self::Default(p) => p.as_extension(),
            Self::Ragged(p) => p.as_extension(),
            Self::Image(p) => p.as_extension(),
        }
    }
}

impl FormatProperties for AnyFormatProperties {
    fn name(&self) -> &'static str {
        match self {
            Self::Default(p) => p.name(),
            Self::Ragged(p) => p.name(),
            Self::Image(p) => p.name(),
        }
    }
}

impl ParquetFormatProperties for AnyFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        match self {
            Self::Default(p) => p.writer_properties(),
            Self::Ragged(p) => p.writer_properties(),
            Self::Image(p) => p.writer_properties(),
        }
    }

    fn listing_options(&self) -> ListingOptions {
        match self {
            Self::Default(p) => p.listing_options(),
            Self::Ragged(p) => p.listing_options(),
            Self::Image(p) => p.listing_options(),
        }
    }

    fn buffer_capacity(&self) -> usize {
        match self {
            Self::Default(p) => p.buffer_capacity(),
            Self::Ragged(p) => p.buffer_capacity(),
            Self::Image(p) => p.buffer_capacity(),
        }
    }
}

/// Returns the base properties for this format variant.
///
/// Use this method when you only need format-agnostic behavior like
/// file extension or format name.
///
/// # Example
///
/// ```
/// use mosaicod_core::{traits::AsExtension, types::Format};
/// use mosaicod_rw::{FormatProperties, ToProperties};
///
/// let props = Format::Default.to_properties();
/// let file_ext = props.as_extension();
/// let name = props.name();
/// ```
pub trait ToProperties {
    fn to_properties(&self) -> AnyFormatProperties;
}

fn as_format_property(format: types::Format) -> AnyFormatProperties {
    match format {
        types::Format::Default => AnyFormatProperties::Default(DefaultFormatProperties),
        types::Format::Ragged => AnyFormatProperties::Ragged(RaggedFormatProperties),
        types::Format::Image => AnyFormatProperties::Image(ImageFormatProperties),
    }
}

impl ToProperties for types::Format {
    fn to_properties(&self) -> AnyFormatProperties {
        as_format_property(*self)
    }
}

/// Returns the Parquet-specific properties if this format uses Parquet storage.
///
/// Use this method when you need Parquet-specific configuration like
/// writer properties or DataFusion listing options. Returns `None` for
/// formats that don't use Parquet as their underlying storage.
///
/// # Example
///
/// ```
/// use mosaicod_core::types::Format;
/// use mosaicod_rw::{ParquetFormatProperties, ToParquetProperties};
///
/// // Returns option since not every format is based on parquet
/// if let Some(props) = Format::Default.to_parquet_properties(){
///     let wprops = props.writer_properties();
///     let loptions = props.listing_options();
/// }
/// ```
pub trait ToParquetProperties {
    fn to_parquet_properties(&self) -> Option<AnyFormatProperties>;
}

fn as_parquet_properties(format: types::Format) -> Option<AnyFormatProperties> {
    // Every format is Parquet-based today: a non-Parquet format would return `None` here.
    Some(as_format_property(format))
}

impl ToParquetProperties for types::Format {
    fn to_parquet_properties(&self) -> Option<AnyFormatProperties> {
        as_parquet_properties(*self)
    }
}

// ////////////////////////////////////////////////////////////////////////////
// TEST
// ////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use mosaicod_core::types::Format;

    use super::*;

    #[test]
    fn strategy_names() {
        assert_eq!(Format::Default.to_properties().name(), "default");
        assert_eq!(Format::Ragged.to_properties().name(), "ragged");
        assert_eq!(Format::Image.to_properties().name(), "image");
    }

    #[test]
    fn strategy_extensions() {
        assert_eq!(Format::Default.to_properties().as_extension(), "parquet");
        assert_eq!(Format::Ragged.to_properties().as_extension(), "parquet");
        assert_eq!(Format::Image.to_properties().as_extension(), "parquet");
    }

    #[test]
    fn parquet_strategy_writer_properties() {
        let _ = Format::Default
            .to_parquet_properties()
            .unwrap()
            .writer_properties();
        let _ = Format::Ragged
            .to_parquet_properties()
            .unwrap()
            .writer_properties();
        let _ = Format::Image
            .to_parquet_properties()
            .unwrap()
            .writer_properties();
    }

    #[test]
    fn parquet_strategy_listing_options() {
        let _ = Format::Default
            .to_parquet_properties()
            .unwrap()
            .listing_options();
        let _ = Format::Ragged
            .to_parquet_properties()
            .unwrap()
            .listing_options();
        let _ = Format::Image
            .to_parquet_properties()
            .unwrap()
            .listing_options();
    }

    #[test]
    fn as_parquet_returns_some_for_parquet_formats() {
        assert!(Format::Default.to_parquet_properties().is_some());
        assert!(Format::Ragged.to_parquet_properties().is_some());
        assert!(Format::Image.to_parquet_properties().is_some());
    }
}
