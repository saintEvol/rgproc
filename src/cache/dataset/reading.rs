//! Reading keys of the view, and filling what the view lacks from behind the dataset.

/// How many times a read that spans the view starting over is made again.
const READ_AGAIN: usize = 3;

/// How many times a fill that the view starting over under it is made again.
const FILL_AGAIN: usize = 3;

use std::sync::Arc;

use bytes::Bytes;

use crate::cache::CacheError;
use crate::cache::Change;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetSource;
use crate::cache::Entry;
use crate::cache::HistoryId;
use crate::cache::KeyLoader;
use crate::cache::ReadSet;
use crate::cache::SourceError;
use crate::cache::StaleRead;
use crate::cache::dataset::dataset::Dataset;
use crate::cache::dataset::filling::Filling;
use crate::cache::dataset::key_place::KeyPlace;
use crate::cache::fill::Fill;
use crate::cache::filled::Filled;

impl Dataset {
    /// Read a key: from the view, or from where its shard is held.
    pub(crate) async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, CacheError> {
        match self.where_key(key)? {
            KeyPlace::There(remote) => remote.get(key).await,
            KeyPlace::Here => self.get_here(key).await,
        }
    }

    /// Read a key of a shard this process holds, from its own view and what is behind
    /// it: no other process is asked, whoever asks here.
    ///
    /// The view is read as the one that was made current, and is not answered from once
    /// it starts over: a view that was taken away holds nothing, and that does not say
    /// the key is out of the dataset. Such a read is made again, for the view that is
    /// then, a few times at most. Which view it is has to be known before the view is
    /// made current: a view that started over before that is not the one that was made
    /// current.
    pub(crate) async fn get_here(&self, key: &[u8]) -> Result<Option<Bytes>, CacheError> {
        for _ in 0..READ_AGAIN {
            let view = self.table.generation();
            self.current().await?;
            let read = match self.table.get(key) {
                Some(value) => Some(value),
                None => match self.fill(key).await {
                    Ok(filled) => filled,
                    Err(error) => {
                        // The fill failed, maybe for a view that is gone in between:
                        // the view that is then says whether that is so.
                        if self.table.generation() != view {
                            continue;
                        }
                        return Err(error);
                    }
                },
            };
            if self.table.generation() != view {
                continue;
            }
            return Ok(read);
        }
        Err(CacheError::Unavailable(
            "the view started over again and again while the key was read".to_owned(),
        ))
    }

    /// Read several keys, each from where it is held. The keys this process holds
    /// come from one revision of one view.
    ///
    /// The cursor is the view's. A key filled from a store behind the dataset is read
    /// from there once the view was made current, and may be newer than the cursor
    /// says: the view cannot place it.
    pub(crate) async fn get_many(&self, keys: &[&[u8]]) -> Result<ReadSet, CacheError> {
        let mut values: Vec<Option<Option<Bytes>>> = vec![None; keys.len()];
        let mut here = Vec::new();
        for (at, key) in keys.iter().enumerate() {
            match self.where_key(key)? {
                KeyPlace::There(remote) => values[at] = Some(remote.get(key).await?),
                KeyPlace::Here => here.push(at),
            }
        }
        if here.is_empty() {
            return Ok(ReadSet {
                values: unwrapped(values),
                cursor: self.table.applied(),
            });
        }
        // The keys held here are taken at one revision of one view. The view is not
        // allowed to start over while they are read: a read that spans that is made
        // again, a few times at most. Which view it is is known before the view is made
        // current, as for one key, and the values are read together with which view
        // they were read of.
        'again: for _ in 0..READ_AGAIN {
            let view = self.table.generation();
            self.current().await?;
            // What the view lacks is filled first, so that one read takes every value.
            let held: Vec<&[u8]> = here.iter().map(|&at| keys[at]).collect();
            for key in &held {
                if self.table.get(key).is_none() {
                    // A fill that failed, maybe for a view that is gone in between:
                    // the view that is then says whether that is so.
                    if let Err(error) = self.fill(key).await {
                        if self.table.generation() != view {
                            continue 'again;
                        }
                        return Err(error);
                    }
                }
            }
            let (read, from) = self.table.get_many(&held);
            if from != view {
                continue;
            }
            for (position, at) in here.iter().enumerate() {
                values[*at] = Some(read.values[position].clone());
            }
            return Ok(ReadSet {
                values: unwrapped(values),
                cursor: read.cursor,
            });
        }
        Err(CacheError::Unavailable(
            "the view started over again and again while its keys were read".to_owned(),
        ))
    }

    /// Read a key from the view as it is, also when the view is no longer confirmed.
    ///
    /// Only what this process holds can be answered that way. A key whose shard
    /// another process holds is not read here at all.
    pub(crate) fn get_stale(&self, key: &[u8]) -> Result<StaleRead, CacheError> {
        self.held()?;
        // What is read is read as the view is, as of one step. A view that holds
        // nothing does not say the dataset has no such key.
        match self.where_key(key)? {
            KeyPlace::Here => self
                .table
                .get_as_it_is(key)
                .map_err(|_| self.holds_nothing()),
            KeyPlace::There(_) => Err(CacheError::Unavailable(
                "the key is held by another process, and this process holds no view of it"
                    .to_owned(),
            )),
        }
    }

    /// The cursor the key was last set or removed at in the view, or `None` when the
    /// view knows neither. It is of a shard this process holds: where another one is
    /// is known there.
    pub(crate) fn cursor_of(&self, key: &[u8]) -> Result<Option<DataCursor>, CacheError> {
        self.held()?;
        // What is said is said of the view as it is, as of one step. A view that holds
        // nothing does not say the key was never seen.
        match self.where_key(key)? {
            KeyPlace::Here => self
                .table
                .cursor_as_it_is(key)
                .map_err(|_| self.holds_nothing()),
            KeyPlace::There(_) => Err(CacheError::Unavailable(
                "the key is held by another process, and where it sits is known there".to_owned(),
            )),
        }
    }

    /// Read a key the view does not hold where the dataset keeps it.
    ///
    /// A view that hosts nothing is a full replica: a key it does not hold is a key
    /// the dataset does not have.
    async fn fill(&self, key: &[u8]) -> Result<Option<Bytes>, CacheError> {
        let Some(host) = &self.host else {
            return Ok(None);
        };
        match &host.fill {
            // The view is the whole of what this process commits: a key it lacks, the
            // dataset lacks.
            Fill::None => Ok(None),
            Fill::Loader(loader) => {
                // A view that fills itself is at a cursor of its source.
                let before = match self.table.applied() {
                    Some(before) => before,
                    None => return Err(self.holds_nothing()),
                };
                let work = {
                    let loader = Arc::clone(loader);
                    let source = Arc::clone(&host.source);
                    let seen = self.table.cursor_of(key);
                    let history = before.history;
                    let key = key.to_vec();
                    async move { fill_through(&loader, &source, &key, seen, history).await }
                };
                let filled = match self.fills.fill(key, work).await {
                    // The fill is a change of the source. Once the source could not be
                    // asked, whether the change is in is not known: the view is not said
                    // to be current with the source.
                    Filled::Failed(error) => return Err(self.failed(error)),
                    // What the layer behind the dataset said, or that the view started
                    // over meanwhile, is answered as it is: neither says the view is
                    // not current with the source.
                    filled => filled.into_result()?,
                };
                // The fill is in the view before it is answered.
                self.catch_up().await?;
                Ok(filled)
            }
            Fill::Store => {
                // While the key is read from behind the dataset, what removes keys
                // from the view is kept: this may be one of them. The note lasts as
                // long as this waits for the fill, as the one that makes it or as one
                // that waits.
                //
                // The fill reads for the view that is when it begins. The view may
                // start over while it does: then the fill is made again, for the view
                // that is then, a few times at most.
                for _ in 0..FILL_AGAIN {
                    // A view that holds nothing was taken away, while the key was read
                    // or before. It is not filled: why it may not be read is the answer.
                    if self.table.applied().is_none() {
                        return Err(self.holds_nothing());
                    }
                    let _filling = Filling::begin(&self.table);
                    let generation = _filling.generation;
                    let work = {
                        let source = Arc::clone(&host.source);
                        let table = Arc::clone(&self.table);
                        let key = key.to_vec();
                        async move {
                            let seen = table.cursor_of(&key);
                            let value = match source.load(&key).await {
                                Ok(value) => value,
                                Err(error) => return Filled::Failed(error.into()),
                            };
                            // Take in the commits already visible to the store after
                            // the read. A later write or deletion then wins over this
                            // fill even if it bypassed this cache handle.
                            if let Err(error) = self.catch_up().await {
                                return Filled::Failed(error);
                            }
                            let entry = value.map(|value| Entry {
                                key: key.clone(),
                                value,
                                cursor: None,
                            });
                            table.fill_here(&key, seen, entry, generation)
                        }
                    };
                    match self.fills.fill(key, work).await {
                        Filled::Again => continue,
                        filled => return filled.into_result(),
                    }
                }
                Err(CacheError::Unavailable(
                    "the view started over again and again while the key was read".to_owned(),
                ))
            }
        }
    }
}

/// The values of a read of several keys, every one of which was read.
fn unwrapped(values: Vec<Option<Option<Bytes>>>) -> Vec<Option<Bytes>> {
    values
        .into_iter()
        .map(|value| value.expect("every key asked for was read"))
        .collect()
}

/// Read a key where it is stored, and take it in as a change that only holds while
/// the key is as the view saw it when the fill began.
async fn fill_through(
    loader: &Arc<dyn KeyLoader>,
    source: &Arc<dyn DatasetSource>,
    key: &[u8],
    seen: Option<DataCursor>,
    history: HistoryId,
) -> Filled {
    let value = match loader.load(key).await {
        Ok(Some(value)) => value,
        // The loader is a layer behind the dataset that may not hold every key. That
        // it has nothing is a miss, not the absence of the key from the dataset.
        Ok(None) => return Filled::Failed(CacheError::Miss),
        // The layer behind the dataset could not be asked. That says nothing of the
        // source, and of the view.
        Err(error) => return Filled::Behind(error.into()),
    };
    let expected = seen.unwrap_or_else(|| DataCursor::start_of(history));
    let request = ChangeRequest::one(Change::put_if(key.to_vec(), value.clone(), expected));
    // The fill is a change of the source, and one the data channel could not carry is
    // not committed, as any other.
    if request.larger_than_carried() {
        return Filled::Failed(CacheError::TooLarge);
    }
    let taken = source.submit(request).await;
    match taken {
        Ok(_) => Filled::Held(Some(value)),
        // The key changed while it was read. What the source holds now is the answer.
        Err(SourceError::Conflict { .. }) => match source.load(key).await {
            Ok(value) => Filled::Held(value),
            Err(error) => Filled::Failed(error.into()),
        },
        Err(error) => Filled::Failed(error.into()),
    }
}
