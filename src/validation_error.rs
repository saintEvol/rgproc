use std::fmt;

/// Why a validated open value was rejected.
///
/// Callers only decide between accepting and refusing the value; the kind and reason
/// exist for diagnostics at the boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationError {
    kind: &'static str,
    reason: String,
}

impl ValidationError {
    pub(crate) fn new(kind: &'static str, reason: impl Into<String>) -> Self {
        Self {
            kind,
            reason: reason.into(),
        }
    }

    /// What was being validated, such as `resource name`.
    pub fn kind(&self) -> &'static str {
        self.kind
    }

    /// Why it was refused.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid {}: {}", self.kind, self.reason)
    }
}

impl std::error::Error for ValidationError {}
