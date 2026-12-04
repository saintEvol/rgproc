/// The requests this process sent on the data channel of a dataset, by what they were for.
///
/// Reads and writes are what the calls of the application cost. Sync is what keeping
/// the view current costs in the background, which goes on without any call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Traffic {
    pub read: u64,
    pub write: u64,
    pub sync: u64,
}

impl Traffic {
    /// The requests that calls of the application sent.
    pub fn calls(&self) -> u64 {
        self.read + self.write
    }

    /// What was sent since an earlier reading.
    ///
    /// A counter that was reset in the meantime counts as nothing sent.
    pub fn since(&self, earlier: Traffic) -> Traffic {
        Traffic {
            read: self.read.saturating_sub(earlier.read),
            write: self.write.saturating_sub(earlier.write),
            sync: self.sync.saturating_sub(earlier.sync),
        }
    }
}
