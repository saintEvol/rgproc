/// One key and value of a view, as text.
#[derive(Debug, serde::Serialize)]
pub struct TextEntry {
    pub key: String,
    pub value: String,
}

/// The text of a value, as the example stores only text.
pub fn text(bytes: impl AsRef<[u8]>) -> String {
    String::from_utf8_lossy(bytes.as_ref()).into_owned()
}
