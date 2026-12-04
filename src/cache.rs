//! The cache of datasets that application processes share.
//!
//! A dataset is a set of keys and values. Where they live is the placement of the
//! dataset, and it decides how far a change spreads:
//!
//! - [`CacheMode::Local`]: this process alone holds the dataset.
//! - [`CacheMode::Sharded`]: the keys are split into shards, and the process that owns
//!   the name of a shard holds it.
//! - [`CacheMode::Replicated`]: every process of the cluster holds every key.
//!
//! In every placement a process reads from one view of the dataset in its own memory,
//! and every caller in the process that attached the dataset shares that view. What
//! commits a change is the source of the dataset, exactly one per dataset. It says
//! where in the history of the dataset a change is with a [`DataCursor`], which is
//! what a view follows to be current, and what a caller waits for to read its own
//! change.
//!
//! ```
//! use rgproc::cache::{CacheRuntime, DatasetId, DatasetSpec, Encoding};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let runtime = CacheRuntime::new();
//! let dataset = DatasetId::new("example", "greeting")?;
//! let spec = DatasetSpec::local(dataset, Encoding::parse("text")?, 1 << 20);
//! let cache = runtime.attach(spec, None).await?;
//! cache.put(b"hello", b"world".to_vec()).await?;
//! assert_eq!(cache.get(b"hello").await?.as_deref(), Some(&b"world"[..]));
//! # Ok(())
//! # }
//! ```

mod access;
mod allowed;
mod attach_error;
mod bounded;
mod cache_error;
mod cache_mode;
mod cache_phase;
mod cache_runtime;
mod cache_status;
mod change;
mod change_batch;
mod change_request;
mod channel;
mod cluster;
mod commit;
mod data_cursor;
mod dataset;
mod dataset_cache;
mod dataset_id;
mod dataset_name;
mod dataset_source;
mod dataset_spec;
mod encoding;
mod entry;
mod fill;
mod filled;
mod history_id;
mod host;
mod hosted;
mod hosting;
mod interrupt;
mod invalid_cursor;
mod key_loader;
#[cfg(test)]
mod letting;
mod memory_entry;
mod memory_snapshot;
mod memory_source;
mod memory_state;
mod namespace;
mod opening;
mod operation;
mod purpose;
mod read_set;
mod replica;
mod request_id;
mod shard_count;
mod shard_id;
mod shard_layout;
mod single_flight;
mod snapshot;
mod snapshot_load;
mod snapshot_page;
mod source;
mod source_error;
mod stale_read;
mod table;
mod tasks;
mod traffic;
mod traffic_counters;
mod view;
mod write_receipt;

pub use access::Access;
pub use allowed::Allowed;
pub use attach_error::AttachError;
pub use cache_error::CacheError;
pub use cache_mode::CacheMode;
pub use cache_phase::CachePhase;
pub use cache_runtime::CacheRuntime;
pub use cache_status::CacheStatus;
pub use change::Change;
pub use change_batch::ChangeBatch;
pub use change_request::ChangeRequest;
pub use channel::MAX_CHANGE_BYTES;
pub use channel::MAX_MESSAGE_BYTES;
pub use cluster::Cluster;
pub use commit::Commit;
pub use data_cursor::DataCursor;
pub use dataset_cache::DatasetCache;
pub use dataset_id::DatasetId;
pub use dataset_name::DatasetName;
pub use dataset_source::DatasetSource;
pub use dataset_spec::DatasetSpec;
pub use encoding::Encoding;
pub use entry::Entry;
pub use history_id::HistoryId;
pub use interrupt::Interrupt;
pub use invalid_cursor::InvalidCursor;
pub use key_loader::KeyLoader;
pub use memory_snapshot::MemorySnapshot;
pub use memory_source::DEFAULT_WINDOW;
pub use memory_source::MemorySource;
pub use namespace::Namespace;
pub use operation::Operation;
pub use read_set::ReadSet;
pub use request_id::RequestId;
pub use shard_count::DEFAULT_SHARDS;
pub use shard_count::ShardCount;
pub use shard_id::ShardId;
pub use shard_layout::ShardLayout;
pub use snapshot::Snapshot;
pub use snapshot_page::PAGE_BYTES;
pub use snapshot_page::PAGE_ENTRIES;
pub use snapshot_page::SnapshotPage;
pub use source::Source;
pub use source_error::SourceError;
pub use stale_read::StaleRead;
pub use traffic::Traffic;
pub use write_receipt::WriteReceipt;
