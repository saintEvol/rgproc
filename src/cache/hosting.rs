//! Starting to host a dataset: the data service of this process, and the endpoint
//! the directory holds for it.

mod hosting_permit;
mod published;
mod start;

pub(crate) use hosting_permit::HostingPermit;
pub(crate) use published::Published;
pub(crate) use start::start;
