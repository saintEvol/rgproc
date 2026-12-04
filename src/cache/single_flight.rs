//! One fill of a key at a time.

mod leading;
#[expect(clippy::module_inception)]
mod single_flight;

pub(crate) use single_flight::SingleFlight;
