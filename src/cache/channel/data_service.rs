//! The data channel of a host: what the holder of a name of a dataset serves to the
//! other processes, over mutually authenticated HTTPS.

// The file of `DataService` is named after its type, as this crate's layout rules
// say. That the type is also named after its module is what the lint objects to.
mod asking;
mod carried;
#[expect(clippy::module_inception)]
mod data_service;
mod reply;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod tests;

pub(crate) use data_service::DataService;
