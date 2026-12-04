//! The column families of one state-machine generation.

use rocksdb::ColumnFamilyDescriptor;
use rocksdb::Options;

/// The applied position and the membership.
pub(crate) const META: &str = "sm_meta";

/// Every open session, by session id.
pub(crate) const SESSIONS: &str = "sm_sessions";

/// Every name that has a holder, by name.
pub(crate) const NAMES: &str = "sm_names";

/// Every column family, in the order they are created.
pub(crate) const ALL: [&str; 3] = [META, SESSIONS, NAMES];

/// Options that create a missing database and its column families.
pub(crate) fn create_options() -> Options {
    let mut options = Options::default();
    options.create_missing_column_families(true);
    options.create_if_missing(true);
    options
}

/// The column families, each with its default options.
pub(crate) fn descriptors() -> impl Iterator<Item = ColumnFamilyDescriptor> {
    ALL.into_iter()
        .map(|name| ColumnFamilyDescriptor::new(name, Options::default()))
}
