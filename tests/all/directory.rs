//! The directory as clients see it: a cluster of voters that registers sessions, answers
//! lookups and keeps its state through restarts.

mod arbitration;
mod authorization;
mod bootstrap;
mod deployment;
mod holder;
mod identity;
mod incremental;
mod lease_recovery;
mod membership;
mod nobody_holds;
mod node;
mod outcomes;
mod permissions;
mod registering;
mod replication;
mod sessions;
mod three_processes;
mod voters;
mod watching;
mod winding_down;
