//! `user_metadata` fields on the wire: [`JsonMetadataBlob`] to and from raw bytes.

use mosaicod_core::types::{self, JsonMetadataBlob, MetadataBlob};

type Error = types::MetadataError;

/// `user_metadata` fields carry arbitrary user-supplied JSON as raw bytes.
/// Empty bytes means `None`.
pub(crate) fn user_metadata_to_bytes(value: Option<JsonMetadataBlob>) -> Result<Vec<u8>, Error> {
    match value {
        Some(metadata) => metadata.to_bytes(),
        None => Ok(vec![]),
    }
}

/// `user_metadata` fields carry arbitrary user-supplied JSON as raw bytes.
/// Empty bytes means `None`.
pub(crate) fn user_metadata_from_bytes(bytes: &[u8]) -> Result<Option<JsonMetadataBlob>, Error> {
    if bytes.is_empty() {
        return Ok(None);
    }

    let json: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| Error::DeserializationError(e.to_string()))?;

    Ok(Some(JsonMetadataBlob::from(json)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_user_metadata_bytes_empty_means_none() {
        // No metadata must serialize to empty bytes.
        assert_eq!(user_metadata_to_bytes(None).unwrap(), Vec::<u8>::new());

        // Empty bytes on the wire must deserialize back to `None`, not a parse error.
        assert!(user_metadata_from_bytes(&[]).unwrap().is_none());
    }
}
