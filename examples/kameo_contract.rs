//! The business contract of the Kameo example, shared by the service process and the
//! caller process.
//!
//! Every remote actor and remote message carries an explicit id. Kameo derives a
//! missing one from the name of the crate that compiles it, and the two processes are
//! two crates: without the explicit ids they would not recognize each other's actors
//! and messages.
//!
//! The resources and messages are generic on purpose: they show what an application
//! supplies around the directory. The service holds one exclusive name and publishes
//! one actor behind it; the caller looks the name up and asks the actor.

mod activation_target;
mod afterward;
mod call_outcome;
mod control_action;
mod control_reply;
mod control_request;
mod crash_gateway;
mod failure;
mod gateway_activated;
mod gateway_args;
mod gateway_exited;
mod gateway_settings;
mod manager_args;
mod operation;
mod other_actor;
mod process_start;
mod report;
mod service_actor;
mod service_event;
mod service_manager;
mod service_query;
mod service_query_reply;
mod service_reply;
mod service_request;
mod serving;

/// The slot the service publishes its gateway in.
pub const RPC: &str = "rpc";

/// The slot the service publishes the manager of the gateway in.
pub const CONTROL: &str = "control";

pub use activation_target::ActivationTarget;
pub use afterward::Afterward;
pub use call_outcome::CallOutcome;
pub use control_action::ControlAction;
pub use control_reply::ControlReply;
pub use control_request::ControlRequest;
pub use failure::Failure;
pub use gateway_settings::GatewaySettings;
pub use manager_args::ManagerArgs;
pub use operation::Operation;
pub use other_actor::OtherActor;
pub use process_start::ProcessStart;
pub use report::Report;
pub use service_actor::ServiceActor;
pub use service_event::ServiceEvent;
pub use service_manager::ServiceManager;
pub use service_query::ServiceQuery;
pub use service_query_reply::ServiceQueryReply;
pub use service_reply::ServiceReply;
pub use service_request::ServiceRequest;
pub use serving::Serving;
