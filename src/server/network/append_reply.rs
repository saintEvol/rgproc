//! The wire form of an append reply.
//!
//! [`AppendResult`] implements no serde, so the transport defines how it travels. This
//! form keeps the log id the follower accepted and its conflict hint, which lets the
//! leader skip part of its binary search after a conflict. It follows the
//! `utils/append_reply.rs` file of the OpenRaft examples.

use openraft::RaftTypeConfig;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::raft::AppendError;
use openraft::raft::AppendResult;
use openraft::raft::ConflictHint;
use serde::Deserialize;
use serde::Serialize;

/// An append result as it travels between voters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub enum AppendReply<C>
where
    C: RaftTypeConfig,
{
    /// The follower accepted the entries up to this log id.
    Accepted(Option<LogIdOf<C>>),

    /// The log of the follower does not hold the previous log id of the request.
    Conflict {
        /// The previous log id of the rejected request.
        log_id: LogIdOf<C>,

        /// The conflict hint of the follower, when it sent one. An empty list is a hint
        /// of its own: the log of the follower is empty.
        hint: Option<Vec<LogIdOf<C>>>,
    },

    /// The follower has a higher vote than the leader.
    HigherVote(VoteOf<C>),
}

impl<C> From<AppendResult<C>> for AppendReply<C>
where
    C: RaftTypeConfig,
{
    fn from(result: AppendResult<C>) -> Self {
        match result {
            Ok(log_id) => Self::Accepted(log_id),
            Err(AppendError::Conflict { log_id, hint }) => Self::Conflict {
                log_id,
                hint: hint.map(|hint| hint.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl<C> From<AppendReply<C>> for AppendResult<C>
where
    C: RaftTypeConfig,
{
    fn from(reply: AppendReply<C>) -> Self {
        match reply {
            AppendReply::Accepted(log_id) => Ok(log_id),
            AppendReply::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendReply::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}
