use std::time::Instant;

use arrow::{array::RecordBatch, datatypes::SchemaRef};
use mosaicod_core::{traits, types};
use tracing::debug;

use super::*;

#[derive(Debug)]
pub struct SerializedChunk {
    pub path: std::path::PathBuf,
    pub ontology_stats: types::OntologyModelStats,
    pub metadata: ChunkMetadata,
}

/// Returns the path where the `n`-th chunk of a [`ChunkWriter`] is written.
///
/// Implemented by every matching closure.
pub trait ChunkPathProvider: Fn(usize) -> std::path::PathBuf + Send + Sync {}

impl<F: Fn(usize) -> std::path::PathBuf + Send + Sync> ChunkPathProvider for F {}

/// Writes [`RecordBatch`] into multiple chunks to a location. A location is a path-like structure.
/// Internally the [`ChunkWriter`] can subdivide the batches in multiple files.
///
/// When `max_chunk_size` is set and the internal buffer exceeds this size
/// after writing a batch, the current chunk is automatically finalized and
/// written to storage. A new chunk is started for subsequent writes.
pub struct ChunkWriter<W, F> {
    format: types::Format,

    /// Schema is here, even if can be deducted from a record batch to impose that a chunked writer
    /// can work on a single schema.
    schema: SchemaRef,

    /// Target of the write operation for this writer.
    write_target: W,

    /// Number of chunks serialized.
    chunk_count: usize,

    /// Callback used to format file path when new data needs to be serialized.
    path_provider: F,
}

/// The path provider is a closure without `Debug`: it is left out.
impl<W: std::fmt::Debug, F> std::fmt::Debug for ChunkWriter<W, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkWriter")
            .field("format", &self.format)
            .field("schema", &self.schema)
            .field("write_target", &self.write_target)
            .field("chunk_count", &self.chunk_count)
            .finish_non_exhaustive()
    }
}

impl<W, F: ChunkPathProvider> ChunkWriter<W, F> {
    /// Creates a new [`ChunkWriter`].
    pub fn new(target: W, format: types::Format, schema: SchemaRef, path_provider: F) -> Self {
        Self {
            write_target: target,
            format,
            schema,
            chunk_count: 0,
            path_provider,
        }
    }

    /// Writes a [`RecordBatch`] into the chunked writer.
    ///
    /// The [`ChunkWriter`] will internally manage the creation of chunks
    /// based on the serialization format and the maximum chunk size (if any).
    pub async fn write<A>(&mut self, batch: RecordBatch) -> Result<SerializedChunk, Error>
    where
        A: traits::AsyncWriteToPath,
        W: AsRef<A>,
    {
        let mut writer = InMemoryChunkEncoder::try_new(self.schema.clone(), self.format)?;

        let encoding_time = Instant::now();

        // Offload CPU-intensive parquet encoding/compression to blocking thread pool
        let (buffer, stats, chunk_metadata) = tokio::task::spawn_blocking(move || {
            writer.write(&batch)?;
            writer.finalize()
        })
        .await
        .map_err(|e| Error::BlockingOperationError(e.to_string()))??;

        let buffer_len = buffer.len();
        let encoding_time_ms = encoding_time.elapsed().as_millis();
        let store_time = Instant::now();

        let target_path = self.store(buffer).await?;
        self.chunk_count += 1;

        debug!(
            target = "chunk encoding",
            encoding_ms = encoding_time_ms,
            store_ms = store_time.elapsed().as_millis(),
            store_path = target_path.to_string_lossy().to_string(),
            buffer_size_kb = buffer_len / 1000
        );

        Ok(SerializedChunk {
            path: target_path,
            ontology_stats: stats,
            metadata: chunk_metadata,
        })
    }

    /// Finalize the writing process of a single chunk.
    async fn store<A>(&self, buffer: Vec<u8>) -> Result<std::path::PathBuf, Error>
    where
        A: traits::AsyncWriteToPath,
        W: AsRef<A>,
    {
        let path = (self.path_provider)(self.chunk_count);

        self.write_target
            .as_ref()
            .write_to_path(&path, buffer)
            .await?;

        Ok(path)
    }
}
