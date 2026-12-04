use std::fmt;

use crate::validated::MAX_SEGMENT_BYTES;
use crate::validated::ValidatedString;
use crate::validated::check_segment;
use crate::validated::impl_validated_string_serde;
use crate::validation_error::ValidationError;

/// The resource key that holder and callers agreed on, such as `example.archive.writer`.
///
/// The first successful claim decides whether the name is exclusive or a group; the mode
/// is kept with the name. Segments are lowercase letters, digits, `-` and `_`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ResourceName(String);

impl ResourceName {
    pub const MAX_BYTES: usize = 253;
    pub const MAX_SEGMENTS: usize = 8;
    pub const MAX_SEGMENT_BYTES: usize = MAX_SEGMENT_BYTES;
}

impl ValidatedString for ResourceName {
    fn validate(value: &str) -> Result<Self, ValidationError> {
        const KIND: &str = "resource name";

        if value.is_empty() {
            return Err(ValidationError::new(KIND, "is empty"));
        }
        if value.len() > Self::MAX_BYTES {
            return Err(ValidationError::new(
                KIND,
                format!(
                    "is {} bytes, more than the maximum of {}",
                    value.len(),
                    Self::MAX_BYTES
                ),
            ));
        }

        let segments: Vec<&str> = value.split('.').collect();
        if segments.len() > Self::MAX_SEGMENTS {
            return Err(ValidationError::new(
                KIND,
                format!(
                    "has {} segments, more than the maximum of {}",
                    segments.len(),
                    Self::MAX_SEGMENTS
                ),
            ));
        }
        for segment in segments {
            check_segment(KIND, segment)?;
        }

        Ok(Self(value.to_owned()))
    }

    fn text(&self) -> &str {
        &self.0
    }
}

impl_validated_string_serde!(ResourceName);

impl fmt::Display for ResourceName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
