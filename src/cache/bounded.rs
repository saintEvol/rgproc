//! Reading a sequence of no more than so many elements.
//!
//! A request is decoded into its keys and its changes. One that says more of them than
//! a host takes in at once is not taken apart into them first: it fails as it is read,
//! at the element that is one too many.

use std::fmt;
use std::marker::PhantomData;

use serde::Deserialize;
use serde::Deserializer;
use serde::de::SeqAccess;
use serde::de::Visitor;

use crate::cache::Change;
use crate::cache::channel::MAX_KEYS;

/// What is said of a request with more elements than are taken in at once.
const TOO_MANY: &str = "more elements than are taken in at once";

/// Reads the elements of a sequence one by one, and fails once more came than `most`.
struct Bounded<T> {
    most: usize,
    elements: PhantomData<T>,
}

impl<'de, T: Deserialize<'de>> Visitor<'de> for Bounded<T> {
    type Value = Vec<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a sequence")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Vec<T>, A::Error> {
        let mut elements = Vec::new();
        // Taken one by one: what a request says of its length is not believed, and
        // nothing is kept for the elements beyond the bound.
        while let Some(element) = sequence.next_element()? {
            if elements.len() == self.most {
                return Err(serde::de::Error::custom(TOO_MANY));
            }
            elements.push(element);
        }
        Ok(elements)
    }
}

/// Read a sequence of at most `most` elements.
fn sequence<'de, D, T>(deserializer: D, most: usize) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    deserializer.deserialize_seq(Bounded {
        most,
        elements: PhantomData,
    })
}

/// The keys of a request that reads: as many as a host takes in at once.
pub(crate) fn keys<'de, D>(deserializer: D) -> Result<Vec<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    sequence(deserializer, MAX_KEYS)
}

/// The changes of a request that changes the dataset: as many as a host takes in at
/// once.
pub(crate) fn changes<'de, D>(deserializer: D) -> Result<Vec<Change>, D::Error>
where
    D: Deserializer<'de>,
{
    sequence(deserializer, MAX_KEYS)
}

/// Whether a request failed to be decoded for its number of keys or of changes.
pub(crate) fn too_many(error: &rmp_serde::decode::Error) -> bool {
    matches!(
        error,
        rmp_serde::decode::Error::Syntax(reason) if reason == TOO_MANY
    )
}

#[cfg(test)]
mod tests {
    use crate::cache::Change;
    use crate::cache::ChangeRequest;
    use crate::cache::channel::MAX_KEYS;

    use super::too_many;

    #[test]
    fn a_request_with_more_changes_than_are_taken_in_is_not_read_apart_into_them() {
        let change = Change::put([0u8], Vec::<u8>::new());
        let most = rmp_serde::to_vec_named(&ChangeRequest::transaction(
            (0..MAX_KEYS).map(|_| change.clone()),
        ))
        .unwrap();
        assert!(rmp_serde::from_slice::<ChangeRequest>(&most).is_ok());

        let one_more = rmp_serde::to_vec_named(&ChangeRequest::transaction(
            (0..=MAX_KEYS).map(|_| change.clone()),
        ))
        .unwrap();
        let refused = rmp_serde::from_slice::<ChangeRequest>(&one_more).unwrap_err();
        assert!(too_many(&refused), "{refused}");
    }

    #[test]
    fn another_failure_of_decoding_is_not_taken_for_too_many() {
        let refused = rmp_serde::from_slice::<ChangeRequest>(&[0xff]).unwrap_err();
        assert!(!too_many(&refused));
    }
}
