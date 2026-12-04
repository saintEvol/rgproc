use std::collections::BTreeSet;

use crate::id::Principal;

/// The principals that may read a dataset, and those that may change it.
///
/// The process that hosts part of a dataset checks every request against this, by
/// the certificate the request was authenticated with.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Allowed {
    pub readers: BTreeSet<Principal>,
    pub writers: BTreeSet<Principal>,
}

impl Allowed {
    /// Whether `principal` may read the dataset.
    pub fn may_read(&self, principal: &Principal) -> bool {
        self.readers.contains(principal)
    }

    /// Whether `principal` may change the dataset.
    pub fn may_write(&self, principal: &Principal) -> bool {
        self.writers.contains(principal)
    }
}
