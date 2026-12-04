//! What the handler of an exported actor checks before it takes a business call.
//!
//! A native remote reference of Kameo encodes only an actor id. A peer key that is
//! reused after a restart, or an actor that a supervisor restarted, both let a call
//! reach an instance other than the one the caller meant. The handler therefore checks
//! the call against what this activation is, before any side effect.

use crate::id::Target;
use crate::registration::Ownership;
use crate::resource::GrantFence;

use super::admission_error::AdmissionError;

/// Admit a business call that names `requested` and carries `presented`.
///
/// `published` is the activation that handles the call and `grant` the grant its
/// resource was activated with. A call is admitted only when the local admission gate
/// is open, the call names this activation and carries this grant.
pub fn admit(
    ownership: &Ownership,
    published: Target,
    requested: Target,
    grant: &GrantFence,
    presented: &GrantFence,
) -> Result<(), AdmissionError> {
    // The gate comes first. A session that lost its ownership closed it, and a
    // restarted actor does not open it again.
    ownership.admit().map_err(AdmissionError::Gate)?;
    if requested != published {
        return Err(AdmissionError::StaleTarget {
            requested,
            published,
        });
    }
    if presented != grant {
        return Err(AdmissionError::FenceMismatch {
            presented: presented.clone(),
            grant: grant.clone(),
        });
    }
    Ok(())
}
