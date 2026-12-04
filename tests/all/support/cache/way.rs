//! How a process of a test reaches the directory, and where it serves the data channel.

/// How a process of a test reaches the directory.
pub(crate) struct Way {
    /// The client listeners of the directory it starts from.
    pub(crate) seeds: Vec<String>,
    /// Where it serves the data channel.
    pub(crate) listen: String,
}
