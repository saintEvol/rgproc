use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_bounded;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// The name of one endpoint position within a member, such as `rpc`.
///
/// A slot holds at most one endpoint. Adding requires the slot to be empty; replacing
/// or withdrawing compares the endpoint id currently in it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EndpointSlot(String);

impl EndpointSlot {
    pub const MAX_BYTES: usize = 32;
}

impl ValidatedString for EndpointSlot {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        const KIND: &str = "endpoint slot";

        check_bounded(KIND, value, Self::MAX_BYTES)?;
        if let Some(at) = value.bytes().position(|b| !is_slot_byte(b)) {
            return Err(ValidationError::new(
                KIND,
                format!(
                    "contains {:?}, outside of [a-z0-9_-]",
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

fn is_slot_byte(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
}

impl_validated_string_serde!(EndpointSlot);

impl fmt::Display for EndpointSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
