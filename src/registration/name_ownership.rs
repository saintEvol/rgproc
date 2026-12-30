use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::client::ClientError;
use crate::registration::Ownership;
use crate::resource::Hold;

/// The admission gate for one generation of one name. A release closes all
/// copies of this gate permanently. Reacquiring the same name creates a new gate.
#[derive(Clone, Debug)]
pub struct NameOwnership {
    hold: Hold,
    session: Ownership,
    retired: Arc<AtomicBool>,
}

impl NameOwnership {
    pub(super) fn new(hold: Hold, session: Ownership) -> Self {
        Self {
            hold,
            session,
            retired: Arc::default(),
        }
    }

    pub fn hold(&self) -> &Hold {
        &self.hold
    }

    /// Both the lease and this particular grant must still admit work.
    pub fn admit(&self) -> Result<(), ClientError> {
        self.session.admit()?;
        if self.retired.load(Ordering::Acquire) {
            return Err(ClientError::NotHeld {
                name: self.hold.name.clone(),
            });
        }
        Ok(())
    }

    pub(super) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
}
