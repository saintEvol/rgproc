use std::fmt;

use crate::validated::ValidatedString;
use crate::validated::check_segment;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// The name of a dataset inside its namespace.
///
/// It is one segment of a dotted name. Keys never appear in the directory: only the
/// names the dataset takes there do.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DatasetName(String);

impl ValidatedString for DatasetName {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        check_segment("dataset name", value)?;
        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

impl_validated_string_serde!(DatasetName);

impl fmt::Display for DatasetName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
