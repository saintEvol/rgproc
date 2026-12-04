/// What taking a key into the view came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Taken {
    /// The key is in the view.
    Yes,
    /// Nothing was taken in: the view changed the key since the fill began, or the
    /// view is at no cursor.
    No,
    /// Nothing was taken in: the key would make the view grow past its capacity.
    PastCapacity,
    /// Nothing was taken in: the view started over since the fill began, and what the
    /// fill read does not say where the key sits in the view that is now.
    Stale,
}
