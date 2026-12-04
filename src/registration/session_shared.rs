//! What the holder of a session and its driver share, apart from the queue of its
//! commands.

use crate::registration::drains::Drains;
use crate::registration::gate::Gate;
use crate::registration::session_end::SessionEnd;

/// What the holder of a session and its driver share: the gate, which the driver
/// decides and the holder reads through [`Ownership`](crate::registration::Ownership);
/// the drains, which the holder asks for and the driver receives; and why the driver
/// ended the session, for a caller whose answer was lost with it.
///
/// The driver holds it. The holder holds the other side of each: an [`Ownership`], the
/// [`DrainIntents`](crate::registration::drain_intents::DrainIntents) and the same
/// [`SessionEnd`].
#[derive(Debug)]
pub(crate) struct SessionShared {
    pub(crate) gate: Gate,
    pub(crate) drains: Drains,
    pub(crate) end: SessionEnd,
}
