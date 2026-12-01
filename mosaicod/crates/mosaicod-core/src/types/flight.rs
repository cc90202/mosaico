use crate::types;
use crate::types::TimestampRange;

/// Message used to initiate the flight communication to upload a new datastream.
#[derive(Debug)]
pub struct DoPutCmd {
    pub locator: String,
    pub key: String,
}

/// Request info on a mosaico resource (topic or sequence).
#[derive(Debug)]
pub struct GetFlightInfoCmd {
    pub locator: String,
    pub timestamp_range: Option<TimestampRange>,
}

/// Request the schema of a mosaico topic.
#[derive(Debug)]
pub struct GetSchemaCmd {
    pub locator: String,
}

/// Request a page of sequences.
#[derive(Debug)]
pub struct ListFlightsCmd {
    pub start: types::ListStart,
    pub limit: types::ListLimit,
}

#[derive(Debug)]
pub struct TicketTopic {
    /// Locator for the topic.
    pub locator: types::TopicLocator,
    /// Optional timestamp range used to limit the data stream.
    pub timestamp_range: Option<TimestampRange>,
}
