use serde::Deserialize;
use serde::Serialize;

use crate::holder::HolderKey;
use crate::holder::HolderProof;
use crate::id::BootId;
use crate::id::CommandSeq;
use crate::id::Principal;
use crate::id::RenewRound;
use crate::id::Revision;
use crate::id::SessionId;

use crate::server::state_machine::AppliedCommand;
use crate::server::state_machine::SessionCommand;
use crate::server::state_machine::SessionPhase;

/// What the directory keeps about one open session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionState {
    pub(super) id: SessionId,
    pub(super) principal: Principal,
    pub(super) boot: BootId,
    pub(super) phase: SessionPhase,
    /// The log position of the last applied `Open` or effective `Renew`.
    pub(super) renew_revision: Revision,
    /// The highest renew round applied since the last `Open` of the session: a repeated
    /// `Open` starts the rounds again.
    pub(super) renew_round: RenewRound,
    /// The latest sequenced command applied and its reply.
    pub(super) last_command: Option<AppliedCommand>,
    /// The public key the session is bound to. `None` for a session opened before
    /// sessions were bound: it takes its commands without a proof, as it did then, until
    /// a repeated `Open` presents a key.
    #[serde(default)]
    pub(super) holder: Option<HolderKey>,
}

impl SessionState {
    /// The session `id`, bound to `principal`, `boot` and the holder key, opened by the
    /// entry at `log_position`.
    pub(super) fn opened(
        id: SessionId,
        principal: Principal,
        boot: BootId,
        holder: Option<HolderKey>,
        log_position: Revision,
    ) -> Self {
        Self {
            id,
            principal,
            boot,
            phase: SessionPhase::Open,
            renew_revision: log_position,
            renew_round: RenewRound::BEFORE_FIRST,
            last_command: None,
            holder,
        }
    }

    /// Whether `proof` was made by the holder the session is bound to for its command
    /// `(seq, body)`. A session bound to no key needs no proof.
    pub(super) fn command_proven(
        &self,
        proof: Option<&HolderProof>,
        seq: CommandSeq,
        body: &SessionCommand,
    ) -> bool {
        self.holder.as_ref().is_none_or(|holder| {
            proof.is_some_and(|proof| holder.verifies_command(proof, self.id, seq, body))
        })
    }

    /// Whether `proof` was made by the holder the session is bound to for its renew
    /// `round`. A session bound to no key needs no proof.
    pub(super) fn renew_proven(&self, proof: Option<&HolderProof>, round: RenewRound) -> bool {
        self.holder.as_ref().is_none_or(|holder| {
            proof.is_some_and(|proof| holder.verifies_renew(proof, self.id, round))
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::SessionState;

    /// A record written before sessions were bound names no key. It reads back as a
    /// session bound to none, which is what it is: the upgrade of a node loses no session
    /// it kept.
    #[test]
    fn a_record_written_before_sessions_were_bound_reads_back_unbound() {
        let id = uuid::Uuid::from_u128(0x5eed_0000_0000_4000_8000_0000_0000_0002);
        let record = json!({
            "id": id.hyphenated().to_string(),
            "principal": "writer",
            "boot": uuid::Uuid::from_u128(0xb007_0000_0000_4000_8000_0000_0000_0003).hyphenated().to_string(),
            "phase": "open",
            "renew_revision": 1,
            "renew_round": 0,
            "last_command": null,
        });
        let state: SessionState = serde_json::from_value(record).expect("the old record is read");
        assert_eq!(state.holder, None);
        assert_eq!(
            serde_json::to_value(&state).unwrap()["holder"],
            serde_json::Value::Null
        );
    }
}
