/// Where the keys and values of a dataset live, which decides how far a change spreads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheMode {
    /// This process alone holds the dataset. A change touches this process only.
    Local,
    /// The keys are split into shards, each held by the process that owns its name.
    /// A change is made by the owner of the shard of its key.
    Sharded,
    /// Every process of the authorized cluster holds every key and value. A change
    /// that any of them makes reaches all of them.
    Replicated,
}
