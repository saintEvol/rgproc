//! What the tests of the Kameo bridge on its own share: the actors a test publishes
//! behind a slot, and the fixture that publishes one.

mod mistyped;
mod published;
mod published_actor;

pub(crate) use mistyped::Mistyped;
pub(crate) use published::Published;
pub(crate) use published::published;
pub(crate) use published_actor::PublishedActor;
