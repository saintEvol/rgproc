//! What the reply blackhole does with what passes through it: pass it on, or hold it
//! back.

#[derive(Default)]
pub(super) struct Policy {
    /// The responses on a connection whose reply is held back, by number, counting
    /// from 1. The request itself reaches the voter.
    pub(super) discarded: Vec<u64>,
    /// Whether every reply is held back from now on, and no new connection is kept.
    pub(super) everything: bool,
    /// Whether the next response the voter sends is held back, once.
    pub(super) next: bool,
    /// The requests seen so far, over every connection, to count the next one.
    pub(super) seen: u64,
    /// From this request on, counting over every connection from 1, no request reaches
    /// the voter.
    pub(super) hold_requests_from: Option<u64>,
}
