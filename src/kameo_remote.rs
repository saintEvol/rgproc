//! The Kameo adapter: publish a Kameo actor behind a directory target, and reach the
//! actor a directory lookup returns.
//!
//! A business name is looked up in the directory once; the call itself travels directly
//! between two Kameo nodes. Resource ownership, the activation of the actor and the
//! acknowledgement of a business message are three different things, expressed by the
//! grant fence, the target and the handler reply.
//!
//! # Two networks
//!
//! Kameo `0.22.2` with its `remote` feature changes its local registration and lookup
//! interface, and features are shared by every crate of a Cargo build graph. An
//! application that uses this adapter has to check that its local name lookups and its
//! remote calls both work in the same build. The global swarm of Kameo can be taken
//! once per process, so two Kameo nodes are two processes.
//!
//! # One contract, two crates
//!
//! Kameo identifies a remote actor and a remote message by an id. For an actor without
//! `#[remote_actor(id = "...")]` and for every `#[remote_message]` it derives the id
//! from the name of the crate that compiles the handler. Two processes are two crates,
//! so a contract they share has to name every id explicitly, or each process refuses
//! the actors and messages of the other as unknown. The example does that for its
//! actors and its messages alike.

mod admission;
mod admission_error;
mod bridge_error;
mod kameo_address;
mod kameo_address_error;
mod kameo_bridge;
mod message_authentication_error;
mod resolved_route;
mod signed_message;
mod swarm;

pub use admission::admit;
pub use admission_error::AdmissionError;
pub use bridge_error::BridgeError;
pub use kameo_address::KameoAddress;
pub use kameo_address_error::KameoAddressError;
pub use kameo_bridge::KameoBridge;
pub use kameo_bridge::PROTOCOL;
pub use message_authentication_error::MessageAuthenticationError;
pub use resolved_route::ResolvedRoute;
pub use signed_message::SignedMessage;
pub use signed_message::authorize;
pub use swarm::DialError;
pub use swarm::EnsurePeerError;
pub use swarm::KameoSwarm;
pub use swarm::PeerKeyError;
pub use swarm::SwarmConfig;
pub use swarm::SwarmError;
