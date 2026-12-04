use crate::client::LostReason;
use crate::registration::lease_deadline::LeaseDeadline;

/// The state of the local admission gate of one session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateState {
    /// The session owns its names, and admits work until the deadline.
    Open { deadline: LeaseDeadline },
    /// The holder asked to drain the session. It takes no new work from that moment,
    /// which comes before the directory hears of the drain, while work in flight may
    /// finish. The session still owns what it holds, and keeps renewing. It ends in
    /// `Lost`, or admits again once every drain asked for is decided as one that no
    /// node took or that the directory refused, or given up by the caller before it
    /// was handed to the driver, and none was applied. A drain answered with no
    /// answer keeps the question open until one after it is refused for good.
    Draining,
    /// The session no longer owns anything. This is final.
    Lost(LostReason),
}
