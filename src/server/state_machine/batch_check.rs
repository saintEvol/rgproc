use std::collections::BTreeSet;

use crate::resource::ResourceName;

use crate::server::state_machine::InvalidRequest;

/// The format fault of a batch command, if it has one: empty, too large, or naming one
/// name twice.
pub(super) fn batch_fault<'a>(
    names: impl IntoIterator<Item = &'a ResourceName>,
    max_items: usize,
) -> Option<InvalidRequest> {
    let mut seen = BTreeSet::new();
    for (count, name) in names.into_iter().enumerate() {
        if count >= max_items {
            return Some(InvalidRequest::BatchTooLarge);
        }
        if !seen.insert(name) {
            return Some(InvalidRequest::DuplicateName { name: name.clone() });
        }
    }
    if seen.is_empty() {
        return Some(InvalidRequest::EmptyBatch);
    }
    None
}
