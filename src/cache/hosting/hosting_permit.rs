use std::collections::HashSet;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::cache::DatasetId;
use crate::id::ClusterId;
use crate::id::SessionId;

type HostingKey = (ClusterId, SessionId, DatasetId);

static HOSTS: LazyLock<Mutex<HashSet<HostingKey>>> = LazyLock::new(Mutex::default);

/// The sole data service for this dataset under a local session, including while
/// publishing it. A new host can replace an old slot once the old service stops.
#[derive(Debug)]
pub(crate) struct HostingPermit(HostingKey);

impl HostingPermit {
    pub(super) fn acquire(
        cluster: ClusterId,
        session: SessionId,
        dataset: &DatasetId,
    ) -> Option<Self> {
        let key = (cluster, session, dataset.clone());
        let acquired = HOSTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone());
        if !acquired {
            return None;
        }
        Some(Self(key))
    }
}

impl Drop for HostingPermit {
    fn drop(&mut self) {
        HOSTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}
