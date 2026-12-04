//! The HTTPS pieces two listeners of this crate share: accepting a mutually
//! authenticated connection, answering one request, and owning the connections a
//! listener accepted.
//!
//! The client and Raft listeners of a directory node use them, and so does the data
//! channel of the cache.

mod accept_error;
mod connection;
pub(crate) mod http;
mod listen;
// Only the data channel of the cache bounds how long a caller may take nothing of
// what is written to it.
#[cfg(feature = "cache")]
mod writing;

pub(crate) use connection::Connection;
pub(crate) use listen::listen;
#[cfg(feature = "cache")]
pub(crate) use writing::Writing;
