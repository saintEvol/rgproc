//! The cache of datasets: the source that lives in memory, and the datasets a process
//! holds itself.

#[cfg(feature = "server")]
mod channel;
#[cfg(feature = "server")]
mod hosting;
mod local;
mod memory_source;
mod on_demand;
#[cfg(feature = "server")]
mod os_processes;
#[cfg(feature = "server")]
mod replicated;
#[cfg(feature = "server")]
mod sharded;
