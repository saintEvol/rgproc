//! The outcomes of commands that were unknown, kept for a caller that asks for them
//! later.

use std::collections::BTreeMap;

use crate::client::ClientError;
use crate::id::CommandSeq;
use crate::registration::command_receipt::CommandReceipt;

/// How many outcomes are kept. A caller that was told an outcome is unknown asks for
/// it soon; one that asks later is told nothing is pending.
const KEPT: usize = 64;

/// The outcomes of the commands that were unknown, once they settled.
///
/// A caller that was told a command's outcome is unknown asks for it by its sequence
/// number, which may be after the driver settled the command on its own. The newest
/// outcomes are kept, and the oldest forgotten.
#[derive(Debug, Default)]
pub(crate) struct Remembered(BTreeMap<CommandSeq, Result<CommandReceipt, ClientError>>);

impl Remembered {
    /// Keep what the command sent under `seq` came to.
    pub(crate) fn keep(&mut self, seq: CommandSeq, outcome: Result<CommandReceipt, ClientError>) {
        self.0.insert(seq, outcome);
        while self.0.len() > KEPT {
            let oldest = *self.0.keys().next().expect("the outcomes are not empty");
            self.0.remove(&oldest);
        }
    }

    /// What the command sent under `seq` came to, if that is still kept.
    pub(crate) fn get(&self, seq: CommandSeq) -> Option<&Result<CommandReceipt, ClientError>> {
        self.0.get(&seq)
    }
}

#[cfg(test)]
mod tests {
    use crate::id::CommandSeq;
    use crate::id::Revision;
    use crate::registration::command_receipt::CommandReceipt;
    use crate::server::state_machine::CommandReply;

    use super::Remembered;

    fn drained() -> CommandReceipt {
        CommandReceipt {
            revision: Revision::BEFORE_ANY,
            reply: CommandReply::Drained,
        }
    }

    #[test]
    fn the_newest_outcomes_are_kept_and_the_oldest_forgotten() {
        let mut kept = Remembered::default();
        let mut seq = CommandSeq::FIRST;
        let mut kept_seq = Vec::new();
        for _ in 0..70 {
            kept.keep(seq, Ok(drained()));
            kept_seq.push(seq);
            seq = seq.next();
        }

        // The newest sixty-four are there, each under its own number, and the first
        // six are gone.
        let forgotten = kept_seq.len() - 64;
        for gone in &kept_seq[..forgotten] {
            assert!(kept.get(*gone).is_none(), "{gone:?} is still kept");
        }
        for still in &kept_seq[forgotten..] {
            assert_eq!(
                kept.get(*still)
                    .map(|outcome| outcome.as_ref().unwrap().reply.clone()),
                Some(CommandReply::Drained)
            );
        }
    }
}
