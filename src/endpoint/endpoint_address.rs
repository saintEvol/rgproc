use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_bounded;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// How to reach the endpoint, in the notation of its protocol.
///
/// The directory keeps it opaque and bounded. The adapter of the protocol interprets
/// it and verifies what it can.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EndpointAddress(String);

impl EndpointAddress {
    pub const MAX_BYTES: usize = 4096;
}

impl ValidatedString for EndpointAddress {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        check_bounded("endpoint address", value, Self::MAX_BYTES)?;
        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

impl_validated_string_serde!(EndpointAddress);

impl fmt::Display for EndpointAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
