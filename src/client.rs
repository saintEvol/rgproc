//! The default client: reach a directory node over authenticated HTTPS, follow leader
//! hints, and speak the read, write and observation protocol.

mod admin_client;
mod admin_error;
mod attempt;
mod attempt_failure;
mod client_error;
mod client_timings;
mod connect_error;
mod directory_client;
mod exchange;
mod exchange_outcome;
#[cfg(all(test, any(feature = "server", feature = "cache")))]
pub(crate) mod fake_node;
mod frame_error;
mod leader_router;
mod lookup_error;
mod lookup_view;
mod lost_reason;
mod opened_session;
mod principal_permissions;
mod route;
mod seeds;
mod transport;
mod watch;
mod watch_event;
mod watch_phase;
mod watch_step;

pub(crate) use exchange_outcome::ExchangeOutcome;
pub(crate) use leader_router::LeaderRouter;
pub(crate) use opened_session::OpenedSession;
pub(crate) use transport::SharedTransport;

pub use admin_client::AdminClient;
pub use admin_error::AdminError;
pub use client_error::ClientError;
pub use client_timings::ClientTimings;
pub use connect_error::ConnectError;
pub use directory_client::DirectoryClient;
pub use lookup_error::LookupError;
pub use lookup_view::LookupView;
pub use lost_reason::LostReason;
pub use principal_permissions::PrincipalPermissions;
pub use watch::Watch;
pub use watch_event::WatchEvent;
