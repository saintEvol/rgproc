use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_bounded;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// The authenticated subject a session is bound to.
///
/// The directory takes it from the connection that opened the session, never from the
/// request body. Exclusive claims, group registration and voter management are each
/// authorized separately against it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Principal(String);

impl Principal {
    pub const MAX_BYTES: usize = 253;
}

impl ValidatedString for Principal {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        check_bounded("principal", value, Self::MAX_BYTES)?;
        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

impl_validated_string_serde!(Principal);

impl fmt::Display for Principal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
