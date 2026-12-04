use std::fmt;

use crate::cache::Namespace;
use crate::cache::ShardId;
use crate::cache::dataset_name::DatasetName;
use crate::resource::ResourceName;
use crate::validation_error::ValidationError;

/// Which dataset is meant: its namespace and its name, such as `example/prices`.
///
/// Every process that shares a dataset names it the same way. The names it takes in
/// the directory follow from it, so a process finds the holder of a dataset, or of one
/// of its shards, without any other agreement.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct DatasetId {
    pub namespace: Namespace,
    pub name: DatasetName,
}

impl DatasetId {
    /// The dataset `name` of the namespace `namespace`.
    pub fn new(namespace: &str, name: &str) -> Result<Self, ValidationError> {
        Ok(Self {
            namespace: Namespace::parse(namespace)?,
            name: DatasetName::parse(name)?,
        })
    }

    /// The exclusive name whose holder commits the changes of the whole dataset, and
    /// publishes the endpoint the others read it through.
    pub fn source_name(&self) -> ResourceName {
        ResourceName::parse(&format!("{}.{}.source", self.namespace, self.name))
            .expect("a dataset name with one more segment is a resource name")
    }

    /// The exclusive name whose holder owns one shard of the dataset.
    pub fn shard_name(&self, shard: ShardId) -> ResourceName {
        ResourceName::parse(&format!(
            "{}.{}.shard.{}",
            self.namespace,
            self.name,
            shard.get()
        ))
        .expect("a dataset name with two more segments is a resource name")
    }

    /// The shard that `name` names, when it is the name of a shard of this dataset.
    pub fn shard_of(&self, name: &ResourceName) -> Option<ShardId> {
        let prefix = format!("{}.{}.shard.", self.namespace, self.name);
        let number = name.as_str().strip_prefix(&prefix)?;
        // The number is the whole rest of the name: a longer name is another's.
        if number.is_empty() || number.contains('.') {
            return None;
        }
        number.parse().ok().map(ShardId::new)
    }
}

impl fmt::Display for DatasetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}
