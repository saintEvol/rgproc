use crate::cache::CachePhase;
use crate::cache::DataCursor;
use crate::cache::Traffic;

/// Where the view of a dataset in this process is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheStatus {
    pub phase: CachePhase,
    /// The cursor the view is applied to.
    pub applied: Option<DataCursor>,
    /// When the view got to the cursor it is applied to, on the clock of this machine.
    /// It is `None` while the view holds no cursor.
    pub applied_at: Option<std::time::SystemTime>,
    /// When the view last became ready, on the clock of this machine. It is `None`
    /// while the view was never ready.
    pub ready_at: Option<std::time::SystemTime>,
    /// The decoded bytes the view holds.
    pub bytes: usize,
    pub capacity: usize,
    pub traffic: Traffic,
    /// The requests this process received on the data channel, by what they were for.
    /// It counts nothing when this process hosts no part of the dataset.
    pub received: Traffic,
}
