use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_bounded;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// How the keys and the values of a dataset are encoded, such as `json` or `cbor`.
///
/// The library moves keys and values as bytes. The encoding is what the processes
/// sharing a dataset agree on, and what they refuse to disagree on: a process that
/// finds a dataset under another encoding does not read it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Encoding(String);

impl Encoding {
    pub const MAX_BYTES: usize = 64;
}

impl ValidatedString for Encoding {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        check_bounded("dataset encoding", value, Self::MAX_BYTES)?;
        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

impl_validated_string_serde!(Encoding);

impl fmt::Display for Encoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
