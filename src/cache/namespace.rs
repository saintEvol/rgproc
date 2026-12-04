use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_segment;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// The namespace a dataset is named in.
///
/// It is one segment of a dotted name, and every name the dataset takes in the
/// directory starts with it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Namespace(String);

impl ValidatedString for Namespace {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        check_segment("dataset namespace", value)?;
        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

impl_validated_string_serde!(Namespace);

impl fmt::Display for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
