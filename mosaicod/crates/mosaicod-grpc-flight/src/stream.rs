//! The stream that the `do_action` endpoints return, shared by the service and the endpoints.

use futures::stream::BoxStream;
use mosaicod_grpc_common as grpc_common;
use mosaicod_marshal as marshal;
use tonic::Status;

pub type DoActionStream = BoxStream<'static, std::result::Result<arrow_flight::Result, Status>>;

pub trait IntoStream {
    fn into_stream(self) -> grpc_common::Result<DoActionStream>;
}

impl IntoStream for marshal::ActionResponse {
    /// Wraps a single ActionResponse into a one-item
    /// DoActionStream, as expected by Arrow Flight's do_action endpoint.
    ///
    /// Use this when the handler produces a single payload rather than a
    /// stream of results.
    fn into_stream(self) -> grpc_common::Result<DoActionStream> {
        let bytes = self.bytes();
        Ok(Box::pin(futures::stream::once(async move {
            Ok(arrow_flight::Result::new(bytes))
        })))
    }
}
