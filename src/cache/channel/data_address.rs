use crate::cache::DatasetId;
use crate::cache::Encoding;
use crate::cache::SourceError;
use crate::cache::channel::placement::Placement;

/// What the endpoint description of a data service says.
///
/// A caller that resolves the name of a dataset finds it there, and checks the dataset,
/// the encoding and the placement against what it expects before it sends anything.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct DataAddress {
    pub dataset: DatasetId,
    pub encoding: Encoding,
    pub placement: Placement,
    /// Where the data service listens, as `host:port`.
    pub service: String,
}

impl DataAddress {
    pub(crate) fn text(&self) -> Result<String, SourceError> {
        serde_json::to_string(self).map_err(|error| SourceError::Unavailable(error.to_string()))
    }

    pub(crate) fn parse(text: &str) -> Result<Self, SourceError> {
        serde_json::from_str(text).map_err(|error| {
            SourceError::Unavailable(format!(
                "the data endpoint is not one this crate wrote: {error}"
            ))
        })
    }
}
