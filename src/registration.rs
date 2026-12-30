//! A registration: the session of one process start, driven by one serial driver that
//! renews the lease, sends the commands and keeps the local admission gate.

mod answered;
mod command_receipt;
mod drain_intent;
mod drain_intents;
mod drains;
mod driver_request;
mod dynamic_registration;
mod gate;
mod gate_state;
mod inflight;
mod lease_clock;
mod lease_deadline;
mod lease_now;
mod name_ownership;
mod not_held;
mod ownership;
mod pending_command;
mod queued;
mod refusals;
mod remembered;
// The file of `Registration` is named after its type, as this crate's layout rules
// say. That the type is also named after its module is what the lint objects to.
#[expect(clippy::module_inception)]
mod registration;
mod registration_inner;
mod registration_permit;
mod renew_attempt;
mod session_driver;
mod session_end;
mod session_shared;
mod unattended_close;
mod waiter;

pub(crate) use drain_intents::DrainIntents;
pub(crate) use drains::Drains;
pub(crate) use lease_clock::LeaseClock;
pub(crate) use queued::Queued;
pub(crate) use refusals::Refusals;
pub(crate) use registration_permit::RegistrationPermit;
pub(crate) use remembered::Remembered;

pub use crate::client::LostReason;
pub use command_receipt::CommandReceipt;
pub use dynamic_registration::DynamicRegistration;
pub use name_ownership::NameOwnership;
pub use not_held::NotHeld;
pub use ownership::Ownership;
pub use registration::Registration;
