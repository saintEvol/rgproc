//! The data channel: how a process reads and changes a dataset that another process
//! hosts, over mutually authenticated HTTPS.
//!
//! A host publishes its data service in the `data` slot of the name it holds. A caller
//! resolves the name, checks that the endpoint serves the dataset it expects, and sends
//! every request with the holder it resolved. The host checks who the caller is, that
//! it is that holder, and that it still holds the name.

mod broken;
mod data_address;
mod data_reply;
mod data_request;
mod data_service;
mod expected;
mod holder;
mod link;
mod pinned;
mod pinned_snapshot;
mod placement;
mod refusal;
mod remote_dataset;
mod remote_snapshot;
mod snapshot_id;

pub use crate::cache::purpose::MAX_CHANGE_BYTES;
pub use crate::cache::purpose::MAX_MESSAGE_BYTES;
pub(crate) use data_address::DataAddress;
pub(crate) use data_request::DataRequest;
pub(crate) use data_request::MAX_KEYS;
pub(crate) use data_service::DataService;
pub(crate) use expected::Expected;
pub(crate) use placement::Placement;
pub(crate) use remote_dataset::RemoteDataset;

/// The slot a host publishes its data service in.
pub(crate) const DATA_SLOT: &str = "data";

/// The protocol of the endpoints of the data channel.
pub(crate) const DATA_PROTOCOL: &str = "rgproc-data";
