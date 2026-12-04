use rgproc::cache::DataCursor;

use super::text_entry::TextEntry;

/// Every key and value of a view, in key order.
#[derive(Debug, serde::Serialize)]
pub struct Dump {
    pub cursor: Option<DataCursor>,
    pub entries: Vec<TextEntry>,
}
