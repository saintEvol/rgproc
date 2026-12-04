use bytes::Bytes;

use crate::cache::CacheError;

/// What a fill of one key came to.
#[derive(Debug, Clone)]
pub(crate) enum Filled {
    /// The key's value as the view holds it now. `None` when the dataset has none.
    Held(Option<Bytes>),
    /// The fill could not be made, for what the source of the dataset said.
    Failed(CacheError),
    /// The layer behind the dataset could not be asked. That says nothing of the
    /// source, and the view is as current as it was.
    Behind(CacheError),
    /// The view started over while the key was read: the fill is made again, for the
    /// view that is then.
    Again,
}

impl Filled {
    /// What a caller of the dataset is answered.
    pub(crate) fn into_result(self) -> Result<Option<Bytes>, CacheError> {
        match self {
            Self::Held(value) => Ok(value),
            Self::Failed(error) | Self::Behind(error) => Err(error),
            Self::Again => Err(CacheError::Unavailable(
                "the view started over while the key was read".to_owned(),
            )),
        }
    }
}
