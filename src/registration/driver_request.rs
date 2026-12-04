use crate::id::CommandSeq;
use crate::registration::waiter::Waiter;
use crate::server::state_machine::SessionCommand;

/// What a [`Registration`](crate::registration::Registration) asks of its driver.
// One of these is made per command and carried by value. Boxing its largest payload
// would cost every caller an allocation for the sake of the few largest ones.
#[allow(clippy::large_enum_variant)]
pub(crate) enum DriverRequest {
    /// Send a command as the next sequenced command of the session.
    Send {
        body: SessionCommand,
        waiter: Waiter,
    },

    /// Wait for the reply of the command sent under `seq`, whose outcome was unknown.
    Settle { seq: CommandSeq, waiter: Waiter },

    /// The session is the registration's own, to close once nobody holds it. It is so
    /// when the registration was handed to the application, and when its names were
    /// refused for a reason that is no fault of the numbers: no registration of the
    /// start ever got any on the session, and one left open would answer the next with
    /// the refusal it keeps. A registration refused for a fault of the numbers, or
    /// abandoned while it was being made, closes nothing: the session may be another
    /// registration's of the same start by then.
    OwnsSession,
}
