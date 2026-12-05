//! The binding of a session to the process start that opened it.
//!
//! The directory takes the principal of a session from the authenticated connection, and
//! a second credential from the `Open` itself: the public key of a signing key that
//! exists in that one process alone. The session is bound to the key from then on. Every
//! command and renew of the session carries a proof made with the private key, which the
//! directory verifies as it applies the entry, on every replica alike. Another process
//! that presents the same certificate, an earlier start of the same deployment, holds
//! another key, and can neither command nor renew the session.
//!
//! A lookup returns the key with the holder. A resource that is to take writes from the
//! holder gives it a [`HolderChallenge`] over the authenticated connection, and checks
//! the [`ActivationProof`] it gets back against a confirmed view of the holder with
//! [`verify_activation`].

mod activation;
mod activation_proof;
mod activation_refusal;
mod boot_key;
mod challenge;
mod hex;
mod holder_challenge;
mod holder_key;
mod holder_proof;
mod signing;

pub use activation_proof::ActivationProof;
pub use activation_refusal::ActivationRefused;
pub use boot_key::BootKey;
pub use challenge::Challenge;
pub use holder_challenge::HolderChallenge;
pub use holder_key::HolderKey;
pub use holder_key::InvalidHolderKey;
pub use holder_proof::HolderProof;

pub use activation::verify_activation;
