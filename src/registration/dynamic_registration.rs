//! Incremental, generation-checked operations over one serial session driver.

use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::client::ClientError;
use crate::holder::{ActivationProof, HolderChallenge};
use crate::id::{BootId, SessionId};
use crate::registration::{CommandReceipt, NameOwnership, Ownership, Registration};
use crate::resource::{Claim, Hold, Offer, ResourceName};
use crate::server::state_machine::{CommandReply, Publication, SessionCommand};

/// A session with a mutable set of names. Obtain it from
/// [DirectoryClient::register_dynamic](crate::client::DirectoryClient::register_dynamic).
/// The static registration stays private so its initial snapshot cannot be
/// used for activation or publication after a name has changed generation.
#[derive(Clone, Debug)]
pub struct DynamicRegistration {
    session: Registration,
    names: Arc<Mutex<BTreeMap<ResourceName, NameOwnership>>>,
}

impl DynamicRegistration {
    pub(crate) fn new(session: Registration) -> Self {
        let names = session
            .holds()
            .iter()
            .map(|hold| {
                (
                    hold.name.clone(),
                    NameOwnership::new(hold.clone(), session.ownership()),
                )
            })
            .collect();
        Self {
            session,
            names: Arc::new(Mutex::new(names)),
        }
    }

    pub fn boot(&self) -> BootId {
        self.session.boot()
    }
    pub fn session(&self) -> SessionId {
        self.session.session()
    }

    /// Session liveness only. Use the per-name gate for resource access.
    pub fn ownership(&self) -> Ownership {
        self.session.ownership()
    }

    /// Current local snapshot, including any retired hold awaiting a release retry.
    pub async fn holds(&self) -> Vec<NameOwnership> {
        self.names.lock().await.values().cloned().collect()
    }

    pub async fn grant(&self, name: &ResourceName) -> Result<NameOwnership, ClientError> {
        let owned = self
            .names
            .lock()
            .await
            .get(name)
            .cloned()
            .ok_or_else(|| ClientError::NotHeld { name: name.clone() })?;
        owned.admit()?;
        Ok(owned)
    }

    /// Claim or confirm a name. All mutations finish in an owned task: dropping
    /// the caller cannot strand a committed grant outside the shared snapshot.
    pub async fn claim(&self, claim: Claim) -> Result<NameOwnership, ClientError> {
        let this = self.clone();
        tokio::spawn(async move {
            let mut names = this.names.lock().await;
            this.ownership().admit()?;
            if let Some(previous) = names.get(&claim.name) {
                previous.admit()?;
            }
            let name = claim.name.clone();
            let receipt = this
                .session
                .confirmed(SessionCommand::ClaimOne { claim })
                .await?;
            let CommandReply::Claimed { hold } = receipt.reply else {
                return Err(ClientError::Protocol("missing incremental grant".into()));
            };
            if hold.name != name || hold.fence.name != name || hold.fence.index() == 0 {
                return Err(ClientError::Protocol("mismatched incremental grant".into()));
            }
            if let Some(previous) = names.get(&name) {
                if previous.hold() == &hold {
                    previous.admit()?;
                    return Ok(previous.clone());
                }
                previous.retire();
            }
            let owned = NameOwnership::new(hold, this.ownership());
            names.insert(name, owned.clone());
            owned.admit()?;
            Ok(owned)
        })
        .await
        .map_err(|e| ClientError::Protocol(e.to_string()))?
    }

    /// First withdraw routing and drain accepted work. The exact generation
    /// must be supplied. A failed release remains locally retired and can be
    /// retried with the same hold without affecting any other name.
    pub async fn release(&self, hold: &Hold) -> Result<CommandReceipt, ClientError> {
        let this = self.clone();
        let hold = hold.clone();
        tokio::spawn(async move {
            let mut names = this.names.lock().await;
            Self::current(&names, &hold)?.retire();
            let result = this
                .session
                .confirmed(SessionCommand::ReleaseOne { hold: hold.clone() })
                .await?;
            names.remove(&hold.name);
            Ok(result)
        })
        .await
        .map_err(|e| ClientError::Protocol(e.to_string()))?
    }

    fn current<'a>(
        names: &'a BTreeMap<ResourceName, NameOwnership>,
        hold: &Hold,
    ) -> Result<&'a NameOwnership, ClientError> {
        names
            .get(&hold.name)
            .filter(|owned| owned.hold() == hold)
            .ok_or_else(|| ClientError::NotHeld {
                name: hold.name.clone(),
            })
    }

    /// Publish only under the grant used to create the actor and its endpoints.
    pub async fn ready(&self, hold: &Hold, offer: Offer) -> Result<CommandReceipt, ClientError> {
        let names = self.names.lock().await;
        Self::current(&names, hold)?.admit()?;
        if offer.name != hold.name {
            return Err(ClientError::NotHeld { name: offer.name });
        }
        let publication = Publication {
            hold: hold.clone(),
            endpoints: offer.endpoints,
        };
        self.session
            .confirmed(SessionCommand::Ready {
                publications: vec![publication],
            })
            .await
    }

    /// Stop routing while retaining the grant for a final flush.
    pub async fn suspend(&self, hold: &Hold) -> Result<CommandReceipt, ClientError> {
        let names = self.names.lock().await;
        Self::current(&names, hold)?.admit()?;
        self.session
            .confirmed(SessionCommand::Suspend {
                holds: vec![hold.clone()],
            })
            .await
    }

    pub async fn prove_activation(
        &self,
        challenge: &HolderChallenge,
    ) -> Result<ActivationProof, ClientError> {
        let names = self.names.lock().await;
        let hold = Hold::new(challenge.fence.name.clone(), challenge.fence.clone());
        Self::current(&names, &hold)?.admit()?;
        Ok(self.session.activation_for(challenge))
    }

    /// End the entire session. All name gates also observe this loss.
    pub async fn close(self) -> Result<CommandReceipt, ClientError> {
        self.session.close().await
    }
}
