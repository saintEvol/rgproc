use crate::id::ClusterId;
use crate::id::Revision;

/// The answer to a directory lookup and the applied position it was read at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupView<T> {
    pub cluster: ClusterId,
    pub revision: Option<Revision>,
    pub value: T,
}

impl<T> LookupView<T> {
    pub(crate) fn map<R>(self, map: impl FnOnce(T) -> R) -> LookupView<R> {
        LookupView {
            cluster: self.cluster,
            revision: self.revision,
            value: map(self.value),
        }
    }
}
