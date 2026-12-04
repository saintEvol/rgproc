//! One dataset as a process takes part in it, which every handle of the dataset shares.

mod came;
mod committing;
// The file of `Dataset` is named after its type, as this crate's layout rules say.
// That the type is also named after its module is what the lint objects to.
#[expect(clippy::module_inception)]
mod dataset;
mod filling;
mod key_place;
mod reading;
mod routing;
mod state;

pub(crate) use dataset::Dataset;
