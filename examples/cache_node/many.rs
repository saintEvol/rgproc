use rgproc::cache::DataCursor;

/// The values of several keys, read at one revision.
#[derive(Debug, serde::Serialize)]
pub struct Many {
    pub values: Vec<Option<String>>,
    pub cursor: Option<DataCursor>,
}
