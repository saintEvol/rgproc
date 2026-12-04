use tokio::sync::oneshot;

use crate::client::ClientError;
use crate::registration::command_receipt::CommandReceipt;

/// One caller waiting for the reply of a command.
pub(crate) struct Waiter {
    pub(crate) reply: oneshot::Sender<Result<CommandReceipt, ClientError>>,
    /// Whether the caller stays through an unknown outcome.
    ///
    /// A caller that holds no registration yet, as during the first `AcquireAll`, cannot
    /// settle the command later: it waits until the command is decided or the session
    /// is lost. So do the callers of `close` and of `settle`, the first because nobody
    /// could ask again for it, the second because waiting is what it asks. Every other
    /// caller is told the outcome is unknown when an attempt of the command ends with
    /// it possibly taken, and settles on its own. A renew that cuts an attempt tells
    /// nobody: the command is sent again once the renew is confirmed, and what that
    /// comes to is told as before.
    pub(crate) patient: bool,
}

impl Waiter {
    /// A caller that is told when the outcome becomes unknown.
    pub(crate) fn impatient(reply: oneshot::Sender<Result<CommandReceipt, ClientError>>) -> Self {
        Self {
            reply,
            patient: false,
        }
    }

    /// A caller that waits until the command is decided or the session is lost.
    pub(crate) fn patient(reply: oneshot::Sender<Result<CommandReceipt, ClientError>>) -> Self {
        Self {
            reply,
            patient: true,
        }
    }

    /// Answer with `result`. A caller that stopped waiting is not an error.
    pub(crate) fn answer(self, result: Result<CommandReceipt, ClientError>) {
        let _ = self.reply.send(result);
    }
}
