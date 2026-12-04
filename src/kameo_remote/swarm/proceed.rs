use libp2p::Multiaddr;

/// How a dial goes on to its next address.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Proceed {
    /// Ask for the address: no attempt of it is under way.
    Dial(Multiaddr),
    /// Wait for the attempt under way of the address, which an earlier dial started.
    /// The address is not asked for again.
    Awaiting,
    /// No address is left to come to.
    Exhausted,
}
