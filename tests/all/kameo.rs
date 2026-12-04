//! The Kameo adapter: what the handler of an exported actor checks before it takes a
//! call, what the bridge checks before it hands out a reference, and the two example
//! processes against a live directory.

mod admission;
mod bridge;
mod swarm;
mod trust;
mod two_processes;
