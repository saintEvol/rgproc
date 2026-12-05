use std::fmt;

/// Why a resource refused an activation proof. Nothing was activated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationRefused {
    /// The proof answers another challenge: it was sent again, or was made for another
    /// activation.
    AnotherChallenge,
    /// The authenticated caller is not the principal the view names as the holder.
    AnotherPrincipal,
    /// The proof names another session or another process start than the view does: an
    /// earlier start of the same deployment.
    AnotherBoot,
    /// The holder is not ready to route: it is starting again, or draining.
    Draining,
    /// The confirmed view does not name the grant the challenge was issued for, or names
    /// nobody. Read the holder again.
    StaleView,
    /// The directory holds no key for the session, so nothing can prove the holder.
    Unbound,
    /// The proof was not made by the key the session is bound to.
    InvalidSignature,
}

impl fmt::Display for ActivationRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Self::AnotherChallenge => "the proof answers another challenge",
            Self::AnotherPrincipal => "the caller is not the principal holding the grant",
            Self::AnotherBoot => "the proof is of another session or process start",
            Self::Draining => "the holder is not ready",
            Self::StaleView => "the view of the holder is not the grant of the challenge",
            Self::Unbound => "the session of the holder is bound to no key",
            Self::InvalidSignature => "the proof was not made by the holder's key",
        };
        f.write_str(reason)
    }
}

impl std::error::Error for ActivationRefused {}
