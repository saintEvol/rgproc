//! Doubles for what stands behind a dataset in the tests.

#[cfg(feature = "server")]
mod cache_process;
#[cfg(feature = "server")]
pub(crate) mod command;
#[cfg(feature = "server")]
mod counting_source;
#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod fault;
mod gate;
mod gated_loader;
#[cfg(feature = "server")]
mod held;
#[cfg(feature = "server")]
mod held_snapshot;
#[cfg(feature = "server")]
mod hold;
mod map_loader;
#[cfg(feature = "server")]
mod node;
#[cfg(feature = "server")]
mod node_files;
mod persistent_source;
#[cfg(feature = "server")]
mod processes;
#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod replaying;
#[cfg(feature = "server")]
pub(crate) mod report;
#[cfg(feature = "server")]
mod resident_watch;
mod slow_key_store;
#[cfg(feature = "server")]
mod slow_store;
#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod stream_hold;
#[cfg(feature = "server")]
mod way;

#[cfg(feature = "server")]
pub(crate) use cache_process::CacheProcess;
#[cfg(feature = "server")]
pub(crate) use counting_source::CountingSource;
pub(crate) use fault::Fault;
pub(crate) use gated_loader::GatedLoader;
pub(crate) use map_loader::MapLoader;
#[cfg(feature = "server")]
pub(crate) use node::Node;
#[cfg(feature = "server")]
pub(crate) use node_files::NodeFiles;
pub(crate) use persistent_source::PersistentSource;
#[cfg(feature = "server")]
pub(crate) use processes::Processes;
pub(crate) use replaying::Replaying;
#[cfg(feature = "server")]
pub(crate) use resident_watch::ResidentWatch;
pub(crate) use slow_key_store::SlowKeyStore;
#[cfg(feature = "server")]
pub(crate) use slow_store::SlowStore;
#[cfg(feature = "server")]
pub(crate) use way::Way;
