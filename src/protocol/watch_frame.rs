use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use crate::id::ClusterId;
use crate::id::Revision;
use crate::protocol::Interrupt;
use crate::protocol::LeaderHint;
use crate::protocol::Refusal;
use crate::protocol::UnavailableReason;
use crate::server::state_machine::NameView;

/// How often a node that serves a watch says it is there when nothing changed.
///
/// A stream that stays silent for several of these is, to the caller, a line that went
/// dead: it takes the view for interrupted and asks elsewhere.
pub const WATCH_HEARTBEAT: Duration = Duration::from_secs(1);

/// One frame of a watch stream, encoded as one JSON line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WatchFrame {
    /// A complete view of the name: the first frame, and the first frame after an
    /// interruption. `None` when the name does not exist.
    Snapshot {
        cluster: ClusterId,
        revision: Revision,
        name: Option<NameView>,
    },

    /// The name changed. `None` when it stopped existing.
    Changed {
        cluster: ClusterId,
        revision: Revision,
        name: Option<NameView>,
    },

    /// Nothing changed. The node says it is there, so that a line that went dead is
    /// told from a quiet one. Carries no event to the caller of the watch.
    KeepAlive { cluster: ClusterId },

    /// The view was interrupted; a snapshot follows.
    Interrupted {
        cluster: ClusterId,
        reason: Interrupt,
    },

    /// Another node has to serve the watch. The stream ends after this frame.
    Forward {
        cluster: ClusterId,
        leader: Option<LeaderHint>,
    },

    /// No authoritative view exists right now. The stream ends after this frame.
    Unavailable {
        cluster: ClusterId,
        reason: UnavailableReason,
    },

    /// The node refuses to serve this watch: the request named another cluster than
    /// the node serves, or is not one the node understands. It is the only frame of
    /// the stream. It says which cluster it comes from, as every frame does, so that
    /// a caller who reached the wrong cluster learns of it.
    Refused { cluster: ClusterId, reason: Refusal },
}

impl WatchFrame {
    /// The cluster the node that sent the frame serves.
    pub fn cluster(&self) -> ClusterId {
        match self {
            Self::Snapshot { cluster, .. }
            | Self::Changed { cluster, .. }
            | Self::KeepAlive { cluster }
            | Self::Interrupted { cluster, .. }
            | Self::Forward { cluster, .. }
            | Self::Unavailable { cluster, .. }
            | Self::Refused { cluster, .. } => *cluster,
        }
    }
}
