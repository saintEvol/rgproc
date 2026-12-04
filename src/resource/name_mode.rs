use serde::Deserialize;
use serde::Serialize;

/// Whether a name admits one holder or a group of them.
///
/// The first successful claim fixes the mode, and it is kept with the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NameMode {
    /// At most one holder at a time.
    Exclusive,
    /// Several sessions each publish their own member.
    Group,
}
