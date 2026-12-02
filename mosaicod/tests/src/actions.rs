use arrow::array::RecordBatch;
use arrow_flight::Ticket;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::{Action, FlightData, FlightDescriptor, FlightInfo, PutResult};
use futures::Stream;
use futures::StreamExt;
use futures::TryStreamExt;
use mosaicod_core::types;
use mosaicod_ext as ext;
use mosaicod_marshal::{self as marshal, requests, responses};
use mosaicod_proto::v1::query as proto_query;
use prost::Message;
use tonic::Streaming;

use super::common::Client;

/// Encodes `msg` as raw protobuf binary into a Flight `Action` of the given type.
fn action(r#type: &str, msg: &impl Message) -> Action {
    let action = Action {
        r#type: r#type.to_owned(),
        body: msg.encode_to_vec().into(),
    };
    dbg!(&action);
    action
}

/// Create a new sequence.
/// Returns the `key` of the newly created sequence, this key is required to perform action
/// like create/upload topics, etc.
pub async fn sequence_create(
    client: &mut Client,
    sequence_name: &str,
    json_metadata: &str,
) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_create",
        &requests::SequenceCreate {
            locator: sequence_name.to_owned(),
            user_metadata: json_metadata.as_bytes().to_vec(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn sequence_delete(client: &mut Client, locator: &str) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_delete",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn session_create(
    client: &mut Client,
    sequence_name: &str,
) -> Result<(types::SessionLocator, types::Uuid), tonic::Status> {
    let action = action(
        "session_create",
        &requests::ResourceLocator {
            locator: sequence_name.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    let mut key: Option<(types::SessionLocator, types::Uuid)> = None;

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::SessionCreate::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        let locator = r.locator.parse::<types::SessionLocator>().map_err(|e| {
            tonic::Status::internal(format!("Failed to parse session locator: {e}"))
        })?;

        let uuid = r
            .uuid
            .parse::<types::Uuid>()
            .map_err(|e| tonic::Status::internal(format!("Failed to parse session uuid: {e}")))?;

        key = Some((locator, uuid));
    }

    key.ok_or_else(|| tonic::Status::internal("Unable to return key"))
}

pub async fn session_finalize(
    client: &mut Client,
    session_uuid: &types::Uuid,
) -> Result<(), tonic::Status> {
    let action = action(
        "session_finalize",
        &requests::SessionUuid {
            session_uuid: session_uuid.to_string(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

/// Send an action to delete the current session.
pub async fn session_delete(
    client: &mut Client,
    session_locator: &types::SessionLocator,
) -> Result<(), tonic::Status> {
    let action = action(
        "session_delete",
        &requests::ResourceLocator {
            locator: session_locator.to_string(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

/// Create a new topic.
/// Returns the `key` of the newly created topic, this key is required to upload topic data.
pub async fn topic_create(
    client: &mut Client,
    key: &types::Uuid,
    topic_name: &str,
    json_metadata: &str,
) -> Result<types::Uuid, tonic::Status> {
    let action = action(
        "topic_create",
        &requests::TopicCreate {
            locator: topic_name.to_owned(),
            session_uuid: key.to_string(),
            serialization_format: marshal::Format::Default as i32,
            ontology_tag: "mock".to_owned(),
            user_metadata: json_metadata.as_bytes().to_vec(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    let mut key: Option<types::Uuid> = None;

    while let Some(result) = stream.message().await? {
        let r = responses::ResourceUuid::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        let uuid: types::Uuid = r
            .uuid
            .parse::<types::Uuid>()
            .map_err(|e| tonic::Status::internal(format!("Failed to parse uuid: {e}")))?;

        key = Some(uuid);
    }

    key.ok_or_else(|| tonic::Status::internal("Unable to return key"))
}

/// Like [`topic_create`], but takes the raw request so tests can send wire
/// values the `Format` enum can't represent (e.g. an out-of-range
/// `serialization_format`).
pub async fn topic_create_raw(
    client: &mut Client,
    raw: requests::TopicCreate,
) -> Result<types::Uuid, tonic::Status> {
    let action = action("topic_create", &raw);

    let mut stream = client.do_action(action).await?.into_inner();

    let mut key: Option<types::Uuid> = None;

    while let Some(result) = stream.message().await? {
        let r = responses::ResourceUuid::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;

        let uuid: types::Uuid = r
            .uuid
            .parse::<types::Uuid>()
            .map_err(|e| tonic::Status::internal(format!("Failed to parse uuid: {e}")))?;

        key = Some(uuid);
    }

    key.ok_or_else(|| tonic::Status::internal("Unable to return key"))
}

pub async fn topic_delete(client: &mut Client, locator: &str) -> Result<(), tonic::Status> {
    let action = action(
        "topic_delete",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn do_put(
    client: &mut Client,
    topic_uuid: &types::Uuid,
    topic_name: &str,
    batches: Vec<RecordBatch>,
    no_descriptor: bool,
) -> Result<tonic::Response<Streaming<PutResult>>, tonic::Status> {
    let input_stream = futures::stream::iter(batches.into_iter().map(Ok));

    let cmd = mosaicod_proto::v1::flight::DoPutCmd {
        locator: topic_name.to_owned(),
        topic_uuid: topic_uuid.to_string(),
    }
    .encode_to_vec();

    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_max_flight_data_size(25_000_000)
        .with_flight_descriptor(if no_descriptor {
            None
        } else {
            Some(FlightDescriptor::new_cmd(cmd))
        })
        .build(input_stream)
        .map(|v| v.unwrap());

    client.do_put(flight_data_stream).await
}

/// Uploads `batches` to a topic like [`do_put`], then reads the answer to the end, so that an
/// error the server reports after it accepted the request is returned too.
pub async fn do_put_to_end(
    client: &mut Client,
    topic_uuid: &types::Uuid,
    topic_name: &str,
    batches: Vec<RecordBatch>,
) -> Result<Vec<PutResult>, tonic::Status> {
    do_put(client, topic_uuid, topic_name, batches, false)
        .await?
        .into_inner()
        .try_collect()
        .await
}

pub async fn do_get(
    client: &mut Client,
    topic_name: &str,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let locator = topic_name.parse().unwrap();
    let ticket_payload = types::flight::TicketTopic {
        locator,
        timestamp_range: None,
    };

    let ticket = Ticket {
        ticket: marshal::flight::ticket_topic_to_bytes(ticket_payload).into(),
    };

    do_get_with_ticket(client, ticket).await
}

pub async fn do_get_with_ticket(
    client: &mut Client,
    ticket: arrow_flight::Ticket,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let stream = client.do_get(ticket).await?.into_inner();

    decode_batches(stream).await
}

/// Decodes the answer of `do_get`: `stream` is read to its end and must hold one schema,
/// followed by the record batches that have it, which may be none. An answer without a
/// schema is an internal error, like a second schema or any message that can't be decoded.
async fn decode_batches(
    stream: impl Stream<Item = Result<FlightData, tonic::Status>> + Send + 'static,
) -> Result<Vec<RecordBatch>, tonic::Status> {
    let mut answer = FlightRecordBatchStream::new_from_flight_data(stream.map_err(Into::into));
    let batches = answer
        .by_ref()
        .map_err(tonic::Status::from)
        .try_collect()
        .await?;

    if answer.schema().is_none() {
        return Err(tonic::Status::internal("the server returned no schema"));
    }

    Ok(batches)
}

/// Calls the `info` action and returns the server information.
///
/// The server must answer with exactly one message: no message, or more than one, is an error.
pub async fn server_info(client: &mut Client) -> Result<responses::ServerInfo, tonic::Status> {
    let action = action("info", &requests::Empty {});

    let stream = client.do_action(action).await?.into_inner();

    decode_server_info(stream).await
}

/// Decodes the answer of the `info` action: `stream` must hold exactly one message, the
/// server information.
async fn decode_server_info(
    stream: impl Stream<Item = Result<arrow_flight::Result, tonic::Status>>,
) -> Result<responses::ServerInfo, tonic::Status> {
    let result = single_message(stream).await?;

    responses::ServerInfo::decode(result.body.as_ref())
        .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))
}

/// Returns the only message of `stream`.
///
/// After the first message it waits for the end of the stream. A stream that ends without a
/// message is an internal error, and so is a second message, as soon as it arrives: the
/// rest of the stream is not read.
async fn single_message<T>(
    stream: impl Stream<Item = Result<T, tonic::Status>>,
) -> Result<T, tonic::Status> {
    let mut stream = std::pin::pin!(stream);

    let Some(message) = stream.try_next().await? else {
        return Err(tonic::Status::internal("the server returned no message"));
    };
    if stream.try_next().await?.is_some() {
        return Err(tonic::Status::internal(
            "the server returned more than one message",
        ));
    }

    Ok(message)
}

/// Calls `list_flights` with the given raw `Criteria.expression`, usually a serialized
/// `ListFlightsCmd`, and collects the returned flight infos.
pub async fn list_flights(
    client: &mut Client,
    expression: Vec<u8>,
) -> Result<Vec<FlightInfo>, tonic::Status> {
    let criteria = arrow_flight::Criteria {
        expression: expression.into(),
    };

    client
        .list_flights(criteria)
        .await?
        .into_inner()
        .try_collect()
        .await
}

/// Returns flight info data for a sequence or a topic in the given interval.
pub async fn get_flight_info(
    client: &mut Client,
    topic_name: &str,
    interval: Option<types::TimestampRange>,
) -> Result<FlightInfo, tonic::Status> {
    let cmd = mosaicod_proto::v1::flight::GetFlightInfoCmd {
        locator: topic_name.to_owned(),
        timestamp_range: interval.map(marshal::timestamp_range_to_proto),
    }
    .encode_to_vec();

    dbg!(&cmd);

    let descriptor = FlightDescriptor::new_cmd(cmd);

    let info = client.get_flight_info(descriptor).await?.into_inner();

    Ok(info)
}

/// Returns the arrow schema for a topic.
pub async fn get_schema(
    client: &mut Client,
    topic_name: &str,
) -> Result<arrow::datatypes::Schema, tonic::Status> {
    let cmd = mosaicod_proto::v1::flight::GetSchemaCmd {
        locator: topic_name.to_owned(),
    }
    .encode_to_vec();

    dbg!(&cmd);

    let descriptor = FlightDescriptor::new_cmd(cmd);

    let schema_result = client.get_schema(descriptor).await?.into_inner();

    arrow::datatypes::Schema::try_from(schema_result)
        .map_err(|e| tonic::Status::internal(format!("failed to decode schema: {e}")))
}

pub async fn sequence_notification_create(
    client: &mut Client,
    locator: &str,
    notification_type: String,
    msg: String,
) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_notification_create",
        &requests::NotificationCreate {
            locator: locator.to_owned(),
            notification_type,
            msg,
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn sequence_notification_list(
    client: &mut Client,
    locator: &str,
) -> Result<responses::NotificationList, tonic::Status> {
    let action = action(
        "sequence_notification_list",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut ret = responses::NotificationList::default();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        ret = responses::NotificationList::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
    }

    Ok(ret)
}

pub async fn sequence_notification_purge(
    client: &mut Client,
    locator: &str,
) -> Result<(), tonic::Status> {
    let action = action(
        "sequence_notification_purge",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn topic_notification_create(
    client: &mut Client,
    locator: &str,
    notification_type: String,
    msg: String,
) -> Result<(), tonic::Status> {
    let action = action(
        "topic_notification_create",
        &requests::NotificationCreate {
            locator: locator.to_owned(),
            notification_type,
            msg,
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn topic_notification_list(
    client: &mut Client,
    locator: &str,
) -> Result<responses::NotificationList, tonic::Status> {
    let action = action(
        "topic_notification_list",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut ret = responses::NotificationList::default();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        ret = responses::NotificationList::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
    }

    Ok(ret)
}

pub async fn topic_notification_purge(
    client: &mut Client,
    locator: &str,
) -> Result<(), tonic::Status> {
    let action = action(
        "topic_notification_purge",
        &requests::ResourceLocator {
            locator: locator.to_owned(),
        },
    );

    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        assert!(result.body.is_empty());
    }

    Ok(())
}

pub async fn topic_filter_clusterize(
    client: &mut Client,
    locator: &str,
    clustering_dt_ns: u64,
    ontology: proto_query::OntologyFilter,
    timestamp_range: Option<marshal::TimestampRange>,
) -> Result<Vec<responses::TopicFilterClusterize>, tonic::Status> {
    let action = action(
        "topic_filter_clusterize",
        &requests::TopicClusterizeParams {
            locator: locator.to_owned(),
            clustering_dt_ns,
            ontology: Some(ontology),
            timestamp_range,
        },
    );

    let mut ret: Vec<responses::TopicFilterClusterize> = Vec::new();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::TopicFilterClusterize::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        ret.push(r);
    }

    Ok(ret)
}

pub async fn topic_filter_intersect(
    client: &mut Client,
    topics: Vec<mosaicod_marshal::requests::TopicClusterizeParams>,
    intersect_dt_ns: u64,
) -> Result<Vec<responses::TopicFilterClusterize>, tonic::Status> {
    let action = action(
        "topic_filter_intersect",
        &requests::TopicFilterIntersect {
            topics,
            intersect_dt_ns,
        },
    );

    let mut ret: Vec<responses::TopicFilterClusterize> = Vec::new();
    let mut stream = client.do_action(action).await?.into_inner();
    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::TopicFilterClusterize::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        ret.push(r);
    }

    Ok(ret)
}

pub async fn query(
    client: &mut Client,
    filter: proto_query::Filter,
) -> Result<Vec<responses::ResponseQueryItem>, tonic::Status> {
    let action = action(
        "query",
        &requests::Query {
            filter: Some(filter),
        },
    );

    let mut items: Vec<responses::ResponseQueryItem> = Vec::new();
    let mut stream = client.do_action(action).await?.into_inner();

    while let Some(result) = stream.message().await? {
        dbg!(&result);
        let r = responses::Query::decode(result.body.as_ref())
            .map_err(|e| tonic::Status::internal(format!("failed to decode response: {e}")))?;
        items.extend(r.items);
    }

    Ok(items)
}

/// Helper function to create sequence notifications.
pub async fn setup_sequence_with_notifications(
    client: &mut Client,
    sequence_name: &str,
    notification_type: String,
    notifications_size: usize,
) -> Result<(), tonic::Status> {
    sequence_create(client, sequence_name, "").await.unwrap();
    for i in 0..notifications_size {
        let error_msg = format!("Error {}_{}", sequence_name, i + 1);
        sequence_notification_create(client, sequence_name, notification_type.clone(), error_msg)
            .await?;
    }

    Ok(())
}

/// Helper function to create sequence notifications.
pub async fn setup_topic_with_notifications(
    client: &mut Client,
    sequence_name: &str,
    topic_name: &str,
    notification_type: String,
    notifications_size: usize,
) -> Result<(), tonic::Status> {
    sequence_create(client, sequence_name, "").await.unwrap();
    let (_, session_uuid) = session_create(client, sequence_name).await.unwrap();
    let topic_uuid = topic_create(client, &session_uuid, topic_name, "")
        .await
        .unwrap();

    let batches = vec![ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1)];
    do_put(client, &topic_uuid, topic_name, batches, false)
        .await
        .unwrap();

    session_finalize(client, &session_uuid).await.unwrap();

    for i in 0..notifications_size {
        let error_msg = format!("Error {}_{}", topic_name, i + 1);
        topic_notification_create(client, topic_name, notification_type.clone(), error_msg).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
    use arrow_flight::{
        Criteria, Empty, HandshakeRequest, HandshakeResponse, PollInfo, SchemaResult,
    };
    use futures::stream::BoxStream;
    use futures::{FutureExt, stream};
    use mosaicod_ext::arrow::testing::{dummy_batch, dummy_binary_batch};
    use tonic::transport::Server;
    use tonic::transport::server::TcpIncoming;
    use tonic::{Request, Response, Status};

    use super::*;
    use crate::common::{ClientBuilder, HOST};

    /// The answer of a request to [`Uploads`].
    type Answer<T> = Result<Response<T>, Status>;

    /// A stream of messages a Flight server answers with.
    type Messages<T> = BoxStream<'static, Result<T, Status>>;

    /// A Flight server that reads an upload to its end and then answers with `answer`, one
    /// message or error after the other. Every other request is unimplemented.
    struct Uploads {
        answer: Vec<Result<PutResult, Status>>,
    }

    #[tonic::async_trait]
    impl FlightService for Uploads {
        type HandshakeStream = Messages<HandshakeResponse>;
        type ListFlightsStream = Messages<FlightInfo>;
        type DoGetStream = Messages<FlightData>;
        type DoPutStream = Messages<PutResult>;
        type DoActionStream = Messages<arrow_flight::Result>;
        type ListActionsStream = Messages<arrow_flight::ActionType>;
        type DoExchangeStream = Messages<FlightData>;

        async fn do_put(
            &self,
            request: Request<Streaming<FlightData>>,
        ) -> Answer<Messages<PutResult>> {
            let mut upload = request.into_inner();
            while upload.message().await?.is_some() {}

            Ok(Response::new(stream::iter(self.answer.clone()).boxed()))
        }

        async fn handshake(
            &self,
            _: Request<Streaming<HandshakeRequest>>,
        ) -> Answer<Messages<HandshakeResponse>> {
            Err(Status::unimplemented("handshake"))
        }

        async fn list_flights(&self, _: Request<Criteria>) -> Answer<Messages<FlightInfo>> {
            Err(Status::unimplemented("list_flights"))
        }

        async fn get_flight_info(&self, _: Request<FlightDescriptor>) -> Answer<FlightInfo> {
            Err(Status::unimplemented("get_flight_info"))
        }

        async fn poll_flight_info(&self, _: Request<FlightDescriptor>) -> Answer<PollInfo> {
            Err(Status::unimplemented("poll_flight_info"))
        }

        async fn get_schema(&self, _: Request<FlightDescriptor>) -> Answer<SchemaResult> {
            Err(Status::unimplemented("get_schema"))
        }

        async fn do_get(&self, _: Request<Ticket>) -> Answer<Messages<FlightData>> {
            Err(Status::unimplemented("do_get"))
        }

        async fn do_action(&self, _: Request<Action>) -> Answer<Messages<arrow_flight::Result>> {
            Err(Status::unimplemented("do_action"))
        }

        async fn list_actions(
            &self,
            _: Request<Empty>,
        ) -> Answer<Messages<arrow_flight::ActionType>> {
            Err(Status::unimplemented("list_actions"))
        }

        async fn do_exchange(
            &self,
            _: Request<Streaming<FlightData>>,
        ) -> Answer<Messages<FlightData>> {
            Err(Status::unimplemented("do_exchange"))
        }
    }

    /// The messages a server sends to return `batches`: their schema, then the batches.
    async fn flight_data(batches: Vec<RecordBatch>) -> Vec<FlightData> {
        FlightDataEncoderBuilder::new()
            .build(stream::iter(batches.into_iter().map(Ok)))
            .try_collect()
            .await
            .unwrap()
    }

    /// Decodes `messages` as an answer that ends without an error.
    async fn decode(messages: Vec<FlightData>) -> Result<Vec<RecordBatch>, tonic::Status> {
        decode_batches(stream::iter(messages.into_iter().map(Ok))).await
    }

    /// What [`do_put_to_end`] returns for an upload to a server that answers with `answer`.
    async fn upload_answered_with(
        answer: Vec<Result<PutResult, Status>>,
    ) -> Result<Vec<PutResult>, Status> {
        let incoming = TcpIncoming::bind((HOST, 0).into()).unwrap();
        let port = incoming.local_addr().unwrap().port();
        let server = tokio::spawn(
            Server::builder()
                .add_service(FlightServiceServer::new(Uploads { answer }))
                .serve_with_incoming(incoming),
        );
        let mut client = ClientBuilder::new(HOST, port).build().await;
        let batches = vec![dummy_batch(3, 1000, 10, 0, 1)];

        let result =
            do_put_to_end(&mut client, &types::Uuid::new(), "sequence/topic", batches).await;

        server.abort();
        result
    }

    #[tokio::test]
    async fn do_put_to_end_returns_the_messages_of_the_answer_in_order() {
        let message = |metadata: &'static str| PutResult {
            app_metadata: metadata.into(),
        };
        let cases = [vec![], vec![message("first"), message("second")]];

        for messages in cases {
            let answer = messages.iter().cloned().map(Ok).collect();

            let result = upload_answered_with(answer).await;

            assert_eq!(result.unwrap(), messages);
        }
    }

    #[tokio::test]
    async fn do_put_to_end_returns_an_error_that_comes_after_an_answer() {
        let answer = vec![
            Ok(PutResult::default()),
            Err(Status::data_loss("the upload was not stored")),
        ];

        let status = upload_answered_with(answer).await.unwrap_err();

        assert_eq!(status.code(), tonic::Code::DataLoss);
    }

    #[tokio::test]
    async fn decode_batches_returns_the_batches_of_a_well_formed_answer() {
        let batches = vec![
            dummy_batch(3, 1000, 10, 0, 1),
            dummy_batch(2, 1030, 10, 3, 1),
        ];
        let messages = flight_data(batches.clone()).await;

        let result = decode(messages).await;

        assert_eq!(result.unwrap(), batches);
    }

    #[tokio::test]
    async fn decode_batches_accepts_a_schema_without_batches() {
        let mut messages = flight_data(vec![dummy_batch(3, 1000, 10, 0, 1)]).await;
        // The first message of an answer is its schema.
        messages.truncate(1);

        let result = decode(messages).await;

        assert_eq!(result.unwrap(), vec![]);
    }

    #[tokio::test]
    async fn decode_batches_refuses_an_answer_without_a_schema() {
        let status = decode_batches(stream::empty()).await.unwrap_err();

        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "the server returned no schema");
    }

    #[tokio::test]
    async fn decode_batches_refuses_a_second_schema_after_the_batches() {
        let first = flight_data(vec![dummy_batch(3, 1000, 10, 0, 1)]).await;
        let other = flight_data(vec![dummy_binary_batch(1, 1030, 10, 1, 4)]).await;
        // Each answer is valid on its own: only the second schema can be refused.
        for valid in [&first, &other] {
            assert!(decode(valid.clone()).await.is_ok());
        }
        let mut messages = first;
        // The first message of an answer is its schema.
        messages.push(other[0].clone());

        let status = decode(messages).await.unwrap_err();

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[tokio::test]
    async fn decode_batches_refuses_a_message_that_is_cut_short_after_the_batches() {
        let mut messages = flight_data(vec![dummy_batch(3, 1000, 10, 0, 1)]).await;
        // The last message of an answer is a batch: half of its header can't be decoded.
        let mut cut_short = messages.last().unwrap().clone();
        cut_short.data_header = cut_short
            .data_header
            .slice(..cut_short.data_header.len() / 2);
        messages.push(cut_short);

        let status = decode(messages).await.unwrap_err();

        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[tokio::test]
    async fn decode_batches_returns_an_error_that_comes_after_the_batches() {
        let messages = flight_data(vec![dummy_batch(3, 1000, 10, 0, 1)]).await;
        let answer = stream::iter(messages.into_iter().map(Ok)).chain(stream::iter([Err(
            tonic::Status::data_loss("the rest of the topic can't be read"),
        )]));

        let status = decode_batches(answer).await.unwrap_err();

        assert_eq!(status.code(), tonic::Code::DataLoss);
    }

    #[tokio::test]
    async fn decode_server_info_accepts_exactly_one_valid_message() {
        let info = responses::ServerInfo {
            version: "1.2.3".to_owned(),
            ..Default::default()
        };
        let valid = arrow_flight::Result {
            body: info.encode_to_vec().into(),
        };
        // A field key that is cut short.
        let malformed = arrow_flight::Result {
            body: vec![0xff].into(),
        };
        let cases = [
            (vec![], Err("the server returned no message")),
            (vec![valid.clone()], Ok(info)),
            (
                vec![valid.clone(), valid],
                Err("the server returned more than one message"),
            ),
            (vec![malformed], Err("failed to decode response")),
        ];

        for (messages, expected) in cases {
            let case = format!("{messages:?}");

            let result = decode_server_info(stream::iter(messages.into_iter().map(Ok))).await;

            match expected {
                Ok(info) => assert_eq!(result.unwrap(), info, "for the messages {case}"),
                Err(message) => {
                    let status = result.unwrap_err();
                    assert_eq!(
                        status.code(),
                        tonic::Code::Internal,
                        "for the messages {case}"
                    );
                    assert!(
                        status.message().starts_with(message),
                        "for the messages {case}, unexpected error: {status}"
                    );
                }
            }
        }
    }

    /// A second message is an error as soon as it arrives, on a stream that never ends too.
    #[test]
    fn single_message_refuses_a_second_message_without_reading_the_rest_of_the_stream() {
        let endless = stream::iter([Ok(7), Ok(8)]).chain(stream::pending());

        let result = single_message(endless).now_or_never();

        let Some(Err(status)) = result else {
            panic!("the second message should be refused without waiting for a third one");
        };
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(
            status.message(),
            "the server returned more than one message"
        );
    }

    #[tokio::test]
    async fn single_message_returns_the_error_of_the_stream() {
        let gone = || tonic::Status::unavailable("the server is gone");
        let cases = [vec![Err(gone())], vec![Ok(7), Err(gone())]];

        for messages in cases {
            let case = format!("{messages:?}");

            let status = single_message(stream::iter(messages)).await.unwrap_err();

            assert_eq!(
                status.code(),
                tonic::Code::Unavailable,
                "for the messages {case}"
            );
        }
    }
}
