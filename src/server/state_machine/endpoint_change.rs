use crate::endpoint::EndpointSpec;

/// What a `ReplaceEndpoint` does to one slot once its precondition held.
pub(super) enum EndpointChange {
    /// Put the endpoint into an empty slot.
    Add(EndpointSpec),
    /// Swap the endpoint of the slot for another activation.
    Replace(EndpointSpec),
    /// Remove the endpoint of the slot.
    Withdraw,
}
