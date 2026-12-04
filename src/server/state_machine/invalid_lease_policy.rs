use std::fmt;

/// An observation window below [`super::lease_policy::LeasePolicy::MIN_WINDOW`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidLeasePolicy;

impl fmt::Display for InvalidLeasePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the observation window is shorter than one second")
    }
}

impl std::error::Error for InvalidLeasePolicy {}
