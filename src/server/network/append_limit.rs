//! How large one replication request may be.
//!
//! A command the client listener took has to reach every voter: an entry no follower
//! takes could never commit, and nothing after it either. So a request carries what the
//! listener of the other voter takes, and no more.

use crate::https::http::MAX_BODY_BYTES;

/// How much the JSON around an entry and around a request may take over the bytes of
/// the client request the entry came from: the log id, the principal and the tags.
const ENVELOPE_BYTES: usize = 4096;

/// The largest append request the inner-network listener reads.
///
/// An entry is at most as large as the client request it came from, which the client
/// listener caps at `MAX_BODY_BYTES`, with its envelope.
pub(crate) const MAX_APPEND_BYTES: usize = MAX_BODY_BYTES + ENVELOPE_BYTES;

/// The bytes of entries one request carries when it carries more than one. A single
/// entry goes alone however large it is: smaller requests, of more entries than one,
/// are cut where the next entry would not fit.
pub(crate) const APPEND_ENTRIES_BUDGET: usize = MAX_BODY_BYTES;
