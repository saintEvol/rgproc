/// What took a change in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Commit {
    /// A cache writer in memory adopted it. It lasts as long as that memory does.
    Cache,
    /// A persistent backend committed it.
    Persistent,
}
