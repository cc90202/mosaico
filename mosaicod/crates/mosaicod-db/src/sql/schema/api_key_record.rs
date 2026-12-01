use mosaicod_core::types;

/// To inspect inner fields this type needs to be converted in a [`types::ApiKey`].
pub struct ApiKeyRecord {
    /// Unique identifier of the authorization policy used as primary key.
    ///
    /// This identifier is the fingerprint part of the API key.
    pub(crate) fingerprint: Vec<u8>,

    /// Payload part of the API key.
    pub(crate) payload: Vec<u8>,

    /// Permissions are stored as 2 bytes (for future usages, and since some modern database
    /// system have no support for 1 byte words).
    pub(crate) permissions: i16,

    /// Authorization policy description.
    pub description: String,

    /// UNIX timestamp in milliseconds since the creation.
    pub(crate) creation_unix_timestamp: i64,

    /// UNIX timestamp in milliseconds of the expiration date.
    pub(crate) expiration_unix_timestamp: Option<i64>,
}

/// Leaves out the payload, which is the secret part of the API key.
impl std::fmt::Debug for ApiKeyRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiKeyRecord")
            .field("fingerprint", &String::from_utf8_lossy(&self.fingerprint))
            .field("permissions", &self.permissions)
            .field("description", &self.description)
            .field("creation_unix_timestamp", &self.creation_unix_timestamp)
            .field("expiration_unix_timestamp", &self.expiration_unix_timestamp)
            .finish_non_exhaustive()
    }
}

impl TryFrom<ApiKeyRecord> for types::ApiKey {
    type Error = types::auth::ApiKeyError;

    fn try_from(value: ApiKeyRecord) -> Result<Self, Self::Error> {
        let payload: types::auth::TokenPayload = value
            .payload
            .try_into()
            .map_err(|_| types::auth::ApiKeyError::BadTokenPayload)?;

        let fingerprint: types::auth::TokenFingerprint = value
            .fingerprint
            .try_into()
            .map_err(|_| types::auth::ApiKeyError::BadTokenFingerprint)?;

        Ok(Self {
            key: types::auth::Token::from_bytes(payload, fingerprint),
            permission: u8::try_from(value.permissions)
                .map_err(|_| types::auth::ApiKeyError::InvalidIntToPermissionCast)?
                .try_into()?,
            description: value.description,
            created_at: value.creation_unix_timestamp.into(),
            expires_at: value.expiration_unix_timestamp.map(Into::into),
        })
    }
}

impl From<types::ApiKey> for ApiKeyRecord {
    fn from(value: types::ApiKey) -> Self {
        Self {
            fingerprint: value.token().fingerprint().as_bytes().into(),
            payload: value.token().payload().as_bytes().into(),
            permissions: i16::from(value.permission.bits()),
            description: value.description,
            creation_unix_timestamp: value.created_at.into(),
            expiration_unix_timestamp: value.expires_at.map(std::convert::Into::into),
        }
    }
}
