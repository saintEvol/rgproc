use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::watch;

use rgproc::cache::Change;
use rgproc::cache::ChangeBatch;
use rgproc::cache::ChangeRequest;
use rgproc::cache::DataCursor;
use rgproc::cache::DatasetSource;
use rgproc::cache::KeyLoader;
use rgproc::cache::Snapshot;
use rgproc::cache::SourceError;
use rgproc::cache::WriteReceipt;

use crate::support::cache::fault::Fault;
use crate::support::cache::persistent_source::PersistentSource;
use crate::support::cache::stream_hold::StreamHold;
use crate::support::cache::stream_hold::stream_hold;

/// The storage of an application that answers a view with a fault.
///
/// A view that reads a store while it is written can meet a change twice, miss one,
/// or hear that what it asks for is no longer kept. The store plays the fault it was
/// given: once, when it can, or for good. Its stream of changes can be held back
/// while a test changes the dataset, so that several changes are there at once.
pub(crate) struct Replaying {
    kept: PersistentSource,
    fault: Mutex<Option<Fault>>,
    played: AtomicBool,
    snapshots: AtomicU64,
    /// How often the store was asked where it is, what came after a cursor, or for a
    /// snapshot.
    asked: AtomicU64,
    released: watch::Receiver<bool>,
}

impl Replaying {
    /// A store that plays `fault`.
    pub(crate) fn new(fault: Fault) -> Self {
        Self::with_hold(fault).0
    }

    /// A store that plays no fault, until one is armed.
    pub(crate) fn plain() -> Self {
        Self::held().0
    }

    /// A store that plays no fault, until one is armed, and the hold on its stream of
    /// changes.
    pub(crate) fn held() -> (Self, StreamHold) {
        let (hold, released) = stream_hold();
        (
            Self {
                kept: PersistentSource::new(),
                fault: Mutex::new(None),
                played: AtomicBool::new(false),
                snapshots: AtomicU64::new(0),
                asked: AtomicU64::new(0),
                released,
            },
            hold,
        )
    }

    /// Make the store play `fault` when it can.
    pub(crate) fn arm(&self, fault: Fault) {
        *self.fault.lock().unwrap() = Some(fault);
        self.played.store(false, Ordering::Relaxed);
    }

    /// A store that plays `fault`, and the hold on its stream of changes.
    pub(crate) fn with_hold(fault: Fault) -> (Self, StreamHold) {
        let (hold, released) = stream_hold();
        (
            Self {
                kept: PersistentSource::new(),
                fault: Mutex::new(Some(fault)),
                played: AtomicBool::new(false),
                snapshots: AtomicU64::new(0),
                asked: AtomicU64::new(0),
                released,
            },
            hold,
        )
    }

    /// Whether the fault was played.
    pub(crate) fn played(&self) -> bool {
        self.played.load(Ordering::Relaxed)
    }

    /// How many snapshots were opened: one for every view that was loaded from here.
    pub(crate) fn snapshots_opened(&self) -> u64 {
        self.snapshots.load(Ordering::Relaxed)
    }

    /// How often the store was asked where it is, what came after a cursor, or for a
    /// snapshot.
    pub(crate) fn asked(&self) -> u64 {
        self.asked.load(Ordering::Relaxed)
    }

    /// Commit a change, as a writer that does not go through a view would.
    pub(crate) fn commit(&self, change: Change) {
        let submitted = self.kept.submit(ChangeRequest::one(change));
        futures::executor::block_on(submitted).expect("the change is committed");
    }

    /// Play the fault that is played once, which is not played again.
    fn take_fault(&self) {
        *self.fault.lock().unwrap() = None;
        self.played.store(true, Ordering::Relaxed);
    }
}

impl KeyLoader for Replaying {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        self.kept.load(key)
    }
}

impl DatasetSource for Replaying {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        Box::pin(async move {
            // The fault is read under the lock, and played without it.
            let refused = matches!(*self.fault.lock().unwrap(), Some(Fault::RefuseChangeOnce));
            if refused {
                self.take_fault();
                return Err(SourceError::NotPermitted);
            }
            // The fault is read under the lock, and played without it.
            let rebuilt = matches!(
                *self.fault.lock().unwrap(),
                Some(Fault::ChangeOfAnotherHistoryOnce)
            );
            if rebuilt {
                self.take_fault();
                // Which history was left behind is not what the tests are about.
                let left = self.kept.head().await.unwrap().history;
                return Err(SourceError::HistoryChanged { left });
            }
            let committed = self.kept.submit(request).await;
            // The fault is read under the lock, and played without it.
            let lost = matches!(*self.fault.lock().unwrap(), Some(Fault::LoseAnswerOnce));
            if lost {
                self.take_fault();
                committed?;
                return Err(SourceError::Unavailable(
                    "the answer of the store was lost".to_owned(),
                ));
            }
            committed
        })
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        // The fault is read under the lock, and played without it.
        let refused = matches!(
            *self.fault.lock().unwrap(),
            Some(Fault::RefuseLoadingOnce | Fault::LostChanges)
        );
        if refused {
            if matches!(*self.fault.lock().unwrap(), Some(Fault::RefuseLoadingOnce)) {
                self.take_fault();
            }
            return Box::pin(std::future::ready(Err(SourceError::Unavailable(
                "the store cannot be loaded from".to_owned(),
            ))));
        }
        self.snapshots.fetch_add(1, Ordering::Relaxed);
        self.kept.open_snapshot()
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            // A held stream lets nobody read its changes until it is released.
            let mut released = self.released.clone();
            released.wait_for(|open| *open).await.unwrap();
            let batches = self.kept.changes_after(cursor).await?;
            // The fault is read under the lock, and played without it.
            let fault = *self.fault.lock().unwrap();
            match fault {
                // Every change is answered twice, for good.
                Some(Fault::RepeatEach) => Ok(batches
                    .iter()
                    .flat_map(|batch| [batch.clone(), batch.clone()])
                    .collect()),
                // Once there are two changes after the cursor, the first is left out.
                Some(Fault::SkipOne) if batches.len() >= 2 => {
                    self.take_fault();
                    Ok(batches[1..].to_vec())
                }
                // As long as there is a change after the cursor, the caller hears that
                // changes are no longer kept: the window of the store moved past it.
                // Once, refuse the reading as a source that does not let this process
                // read the dataset does.
                Some(Fault::RefuseReadingOnce) => {
                    self.take_fault();
                    Err(SourceError::NotPermitted)
                }
                // Once, say that what comes after the cursor is no longer kept.
                Some(Fault::BehindOnce) => {
                    self.take_fault();
                    Err(SourceError::Compacted { earliest: cursor })
                }
                // Once, the reading is refused as a store that cannot be reached is.
                Some(Fault::RefuseOnce) => {
                    self.take_fault();
                    Err(SourceError::Unavailable(
                        "the store cannot be reached".to_owned(),
                    ))
                }
                // For good, as long as there is a change after the cursor.
                Some(Fault::LostChanges) if !batches.is_empty() => Err(SourceError::Compacted {
                    earliest: batches[0].before,
                }),
                Some(Fault::ClaimCompacted) if !batches.is_empty() => {
                    self.played.store(true, Ordering::Relaxed);
                    Err(SourceError::Compacted {
                        earliest: batches[0].before,
                    })
                }
                _ => Ok(batches),
            }
        })
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        // The fault is read under the lock, and played without it.
        let refused = matches!(
            *self.fault.lock().unwrap(),
            Some(Fault::RefuseLoadingOnce | Fault::LostChanges)
        );
        if refused {
            if matches!(*self.fault.lock().unwrap(), Some(Fault::RefuseLoadingOnce)) {
                self.take_fault();
            }
            return Box::pin(std::future::ready(Err(SourceError::Unavailable(
                "the store cannot be loaded from".to_owned(),
            ))));
        }
        self.kept.head()
    }
}
