use serde::Deserialize;
use serde::Serialize;

/// The phase of one name held by one session.
///
/// Only [`MemberPhase::Ready`] is routable. `Ready` reports that the holder activated
/// the grant and finished its startup reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberPhase {
    /// Granted, the holder is not routable yet.
    Starting,
    /// Published and routable.
    Ready,
    /// Routing withdrawn while the grant is kept, so work in flight can finish.
    Draining,
}
