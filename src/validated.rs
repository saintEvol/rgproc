//! Shared validation and serde for open values that a newtype keeps within bounds.

use crate::validation_error::ValidationError;

/// Rules every bounded open string follows before its own checks.
pub(crate) fn check_bounded(
    kind: &'static str,
    value: &str,
    max_bytes: usize,
) -> Result<(), ValidationError> {
    if value.is_empty() {
        return Err(ValidationError::new(kind, "is empty"));
    }
    if value.len() > max_bytes {
        return Err(ValidationError::new(
            kind,
            format!(
                "is {} bytes, more than the maximum of {max_bytes}",
                value.len()
            ),
        ));
    }
    if value.chars().any(char::is_control) {
        return Err(ValidationError::new(kind, "contains a control character"));
    }
    Ok(())
}

/// The most bytes one segment of a dotted name has.
pub(crate) const MAX_SEGMENT_BYTES: usize = 63;

/// Check one segment of a dotted name, reported as part of `kind`.
pub(crate) fn check_segment(kind: &'static str, segment: &str) -> Result<(), ValidationError> {
    if segment.is_empty() {
        return Err(ValidationError::new(kind, "has an empty segment"));
    }
    if segment.len() > MAX_SEGMENT_BYTES {
        return Err(ValidationError::new(
            kind,
            format!(
                "has a segment of {} bytes, more than the maximum of {MAX_SEGMENT_BYTES}",
                segment.len()
            ),
        ));
    }
    if let Some(at) = segment.bytes().position(|b| !is_segment_byte(b)) {
        return Err(ValidationError::new(
            kind,
            format!(
                "contains {:?}, outside of [a-z0-9_-]",
                segment[at..].chars().next().unwrap()
            ),
        ));
    }
    Ok(())
}

/// Whether `byte` may be in a segment of a dotted name.
pub(crate) fn is_segment_byte(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
}

/// What a validated string newtype provides for the shared glue below.
pub(crate) trait ValidatedString: Sized {
    /// Validate `value` and wrap it.
    fn validate(value: &str) -> Result<Self, ValidationError>;

    /// The accepted value.
    fn text(&self) -> &str;
}

/// Give a [`ValidatedString`] its public `parse` and `as_str`, its serde forms and its
/// `FromStr`. Decoding runs the same validation as parsing, so a value that bypassed the
/// checks cannot enter through serde.
macro_rules! impl_validated_string_serde {
    ($ty:ty) => {
        impl $ty {
            /// Validate `value` and wrap it.
            pub fn parse(value: &str) -> Result<Self, $crate::validation_error::ValidationError> {
                <$ty as $crate::validated::ValidatedString>::validate(value)
            }

            /// The accepted value.
            pub fn as_str(&self) -> &str {
                $crate::validated::ValidatedString::text(self)
            }
        }

        impl ::serde::Serialize for $ty {
            fn serialize<S: ::serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $ty {
            fn deserialize<D: ::serde::Deserializer<'de>>(
                deserializer: D,
            ) -> Result<Self, D::Error> {
                struct Visitor;

                impl<'de> ::serde::de::Visitor<'de> for Visitor {
                    type Value = $ty;

                    fn expecting(
                        &self,
                        formatter: &mut ::std::fmt::Formatter<'_>,
                    ) -> ::std::fmt::Result {
                        formatter.write_str("a valid bounded string")
                    }

                    fn visit_str<E: ::serde::de::Error>(
                        self,
                        value: &str,
                    ) -> Result<Self::Value, E> {
                        <$ty>::parse(value).map_err(E::custom)
                    }
                }

                deserializer.deserialize_str(Visitor)
            }
        }

        impl ::core::str::FromStr for $ty {
            type Err = $crate::validation_error::ValidationError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                <$ty>::parse(value)
            }
        }
    };
}

pub(crate) use impl_validated_string_serde;
