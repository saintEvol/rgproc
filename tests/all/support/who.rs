//! A principal of the client listener a test can act as, and what it may do.

use rgproc::protocol::Capability;

/// A principal of the client listener, with fixed capabilities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Who {
    /// Holds every capability.
    Admin,
    /// Claims exclusive names.
    Writer,
    /// Registers into groups.
    Worker,
    /// Authenticates, but may claim nothing.
    Observer,
}

/// Every principal, in a fixed order.
pub(super) const EVERYONE: [Who; 4] = [Who::Admin, Who::Writer, Who::Worker, Who::Observer];

impl Who {
    /// Every principal, in a fixed order.
    #[cfg(feature = "cache")]
    pub(crate) fn all() -> [Who; 4] {
        EVERYONE
    }

    /// The principal name a session of this identity is bound to.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Writer => "writer",
            Self::Worker => "worker",
            Self::Observer => "observer",
        }
    }

    pub(super) fn capabilities(self) -> &'static [Capability] {
        match self {
            Self::Admin => &[Capability::Admin, Capability::Exclusive, Capability::Group],
            Self::Writer => &[Capability::Exclusive],
            Self::Worker => &[Capability::Group],
            Self::Observer => &[],
        }
    }
}
