use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_bounded;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// The protocol an endpoint speaks, such as `kameo-remote`.
///
/// Protocols are defined by the applications that publish them, so this is an open,
/// bounded value rather than a closed set.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EndpointProtocol(String);

impl EndpointProtocol {
    pub const MAX_BYTES: usize = 64;
}

impl ValidatedString for EndpointProtocol {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        const KIND: &str = "endpoint protocol";

        check_bounded(KIND, value, Self::MAX_BYTES)?;
        if let Some(at) = value.bytes().position(|b| !is_protocol_byte(b)) {
            return Err(ValidationError::new(
                KIND,
                format!(
                    "contains {:?}, outside of [a-z0-9._-]",
                    value[at..].chars().next().unwrap()
                ),
            ));
        }
        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

fn is_protocol_byte(byte: u8) -> bool {
    byte.is_ascii_lowercase()
        || byte.is_ascii_digit()
        || byte == b'.'
        || byte == b'-'
        || byte == b'_'
}

impl_validated_string_serde!(EndpointProtocol);

impl fmt::Display for EndpointProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
