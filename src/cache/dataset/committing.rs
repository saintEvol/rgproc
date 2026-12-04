//! Committing changes, and having the view of a host take its own changes in.

use std::sync::Arc;

use futures::FutureExt;

use crate::cache::Access;
use crate::cache::CacheError;
use crate::cache::CacheMode;
use crate::cache::CachePhase;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetSource;
use crate::cache::Interrupt;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;
use crate::cache::channel::Expected;
use crate::cache::dataset::Dataset;
use crate::cache::dataset::came::Came;
use crate::cache::table::TableError;

impl Dataset {
    /// Commit a change request through the one that commits the changes it asks for.
    pub(crate) async fn commit(&self, request: ChangeRequest) -> Result<WriteReceipt, CacheError> {
        if self.spec.access == Access::Read {
            return Err(CacheError::NotPermitted);
        }
        if request.changes.is_empty() {
            return Err(CacheError::Unavailable(
                "a change request carries no change".to_owned(),
            ));
        }
        match self.spec.mode {
            CacheMode::Local => self.commit_here(request).await,
            CacheMode::Replicated => match &self.host {
                Some(_) => self.commit_here(request).await,
                None => self.source_remote()?.write(request).await,
            },
            CacheMode::Sharded => self.commit_sharded(request).await,
        }
    }

    /// Commit through what commits the changes here, and have the view take it in.
    ///
    /// Return the receipt of the authoritative commit. Update the local view through
    /// that cursor when possible. If that update fails, the view reports its
    /// interruption independently.
    pub(crate) async fn commit_here(
        &self,
        request: ChangeRequest,
    ) -> Result<WriteReceipt, CacheError> {
        if request.changes.is_empty() {
            return Err(CacheError::Unavailable(
                "a change request carries no change".to_owned(),
            ));
        }
        // A change is answered again to every view that follows the dataset: one that
        // the data channel could not carry is not committed through here either.
        if request.larger_than_carried() {
            return Err(CacheError::TooLarge);
        }
        let host = self.host.as_ref().ok_or(CacheError::NotPermitted)?;
        if self.spec.mode != CacheMode::Replicated && self.view.phase() != CachePhase::Ready {
            // Preserve an immediate recovery when one is possible. A pending read
            // must leave the authority free to commit or replay the write.
            let _ = self.current().now_or_never();
        }
        self.held()?;
        let receipt = match host.source.submit(request.clone()).await {
            Ok(receipt) => receipt,
            Err(SourceError::Unavailable(reason) | SourceError::Indeterminate(reason)) => {
                self.fail(Interrupt::Disconnected);
                return Err(CacheError::Indeterminate { request, reason });
            }
            Err(error @ (SourceError::HistoryChanged { .. } | SourceError::Compacted { .. })) => {
                return Err(self.failed(error));
            }
            // The source refused the change, or is busy: nothing is in, and the view
            // is as current as it was.
            Err(error) => return Err(error.into()),
        };
        let confirmed = self.view.source_changed();
        if self.spec.mode == CacheMode::Replicated {
            // A full replica is rebuilt by its follower. A snapshot or asynchronous
            // change feed can block without delaying this source receipt.
            if self.view.phase() == CachePhase::Ready {
                let _ = self.catch_up_to(receipt.cursor).now_or_never();
            }
        } else {
            // Memory sources can apply immediately. An asynchronous feed is taken
            // in by the next read or wait_applied, under the same recovery lock.
            let _ = self
                .make_current(Some((confirmed, receipt.cursor)))
                .now_or_never();
        }
        Ok(receipt)
    }

    /// Commit through the holder of the shard the changes are about.
    async fn commit_sharded(&self, request: ChangeRequest) -> Result<WriteReceipt, CacheError> {
        let layout = self
            .layout
            .as_ref()
            .expect("a sharded dataset is placed by its layout");
        let mut shards = request
            .changes
            .iter()
            .map(|change| layout.shard_of(change.key()));
        let shard = shards.next().expect("the request has a change");
        // One step changes one shard. What has to change several together is for the
        // store behind the dataset.
        if shards.any(|other| other != shard) {
            return Err(CacheError::AcrossShards);
        }
        if self.owns(shard) {
            return self.commit_here(request).await;
        }
        let remote = self.remote(
            &self.spec.dataset.shard_name(shard),
            Expected::Shard {
                count: layout.count(),
                shard,
            },
        )?;
        remote.write(request).await
    }

    /// Take the view from where it is up to the head of what commits the changes here.
    ///
    /// It starts at the cursor of the view, not at the head of the source: whatever was
    /// committed since the view last took changes in is taken in on the way, in order.
    /// A view at no cursor takes nothing in: it has to be loaded, or was taken away
    /// and says why.
    ///
    /// The view may be taken away, or loaded again, by another caller while the source
    /// is asked. What the source then said is of the view that was, and is said of no
    /// other: a view that was taken away answers why, and one that was loaded again
    /// and is ready takes in what comes after where it is now, once more, so that a
    /// change committed through here is in the view before the call answers.
    pub(crate) async fn catch_up(&self) -> Result<(), CacheError> {
        let source = &self
            .host
            .as_ref()
            .expect("a hosted view has a source")
            .source;
        let generation = self.table.generation();
        let head = source
            .head()
            .await
            .map_err(|error| self.failed_as(generation, error))?;
        self.catch_up_to(head).await
    }

    pub(super) async fn catch_up_to(&self, head: DataCursor) -> Result<(), CacheError> {
        if self.table.applied().is_none() {
            return Err(self.holds_nothing());
        }
        let source = &self
            .host
            .as_ref()
            .expect("a view catches up with what commits its changes")
            .source;
        for _ in 0..2 {
            match self.take_in(source, head).await {
                // The view that is now is ready: it takes in what comes after where
                // it is, this once more.
                Err(Came::Gone) if self.readable().is_ok() => {}
                taken => {
                    return match taken {
                        // What the view holds now is what it is said to hold, while it
                        // still is the view the source answered for: it may have grown
                        // past the capacity of this process.
                        Ok(view) if self.refresh_if(view) => Ok(()),
                        // The view was replaced once more, just as it was caught up.
                        // The change is committed; a caller sends the request again
                        // under its id.
                        Ok(_) => Err(CacheError::Unavailable(
                            "the view was replaced just as it was caught up".to_owned(),
                        )),
                        // The view did not take in what it should. It says what that
                        // means for it, and the call that needed it answers with that.
                        Err(Came::Failed { view, error }) => Err(self.failed_as(view, error)),
                        // The view that is now answers for itself, and nothing is said
                        // of it: one taken away says why, and one that is not ready
                        // says why too.
                        Err(Came::Gone) => self.readable(),
                    };
                }
            }
        }
        // The view was loaded again, and again, while it was caught up: more than once
        // is not retried. The change is committed all the same, and a caller sends the
        // request again under its id.
        Err(CacheError::Unavailable(
            "the view was loaded again and again while it was caught up".to_owned(),
        ))
    }

    /// Take into the view that is now whatever the source has after its cursor, and
    /// say which view that was.
    ///
    /// Nothing of what the source answers is taken into a view that is another one
    /// than the one it was asked for, and nothing is said of such a view.
    async fn take_in(
        &self,
        source: &Arc<dyn DatasetSource>,
        head: DataCursor,
    ) -> Result<u64, Came> {
        // Which view the source is asked for, known before where it is: a view
        // replaced in between is seen as another one.
        let view = self.table.generation();
        let taken: Result<(), Came> = async {
            loop {
                // The view may have been taken away while the source was asked.
                let Some(at) = self.table.applied() else {
                    return Err(Came::Gone);
                };
                if self.table.generation() != view {
                    // The view was replaced between the two looks: the source is not
                    // asked for a view that is gone.
                    return Err(Came::Gone);
                }
                if at.history != head.history {
                    return Err(Came::Failed {
                        view,
                        error: CacheError::Interrupted(Interrupt::HistoryChanged),
                    });
                }
                let batches = match source.changes_after(at).await {
                    Ok(batches) => batches,
                    Err(error) => {
                        // The view may have been taken away, or loaded again, while
                        // the source was asked. What the source said is of the view
                        // that was, and is not said of the view that is now.
                        if self.table.generation() != view {
                            return Err(Came::Gone);
                        }
                        return Err(Came::Failed {
                            view,
                            error: error.into(),
                        });
                    }
                };
                if !at.is_before(&head) {
                    // Even an up-to-date view has to hear that the source would
                    // let it read from this cursor.
                    return Ok(());
                }
                for batch in &batches {
                    match self.table.apply_as(batch, view) {
                        // The view started over or was replaced under the answer:
                        // nothing more of it is taken in, and nothing is said of the
                        // view that is now.
                        Ok(None) => return Err(Came::Gone),
                        Ok(Some(_)) if self.table.took_in(&head) => return Ok(()),
                        Ok(Some(_)) => {}
                        Err(error) => {
                            // Said of the view the answer was for, and of no other,
                            // wherever it is said.
                            return Err(match error {
                                TableError::HistoryChanged { .. } => Came::Failed {
                                    view,
                                    error: CacheError::Interrupted(Interrupt::HistoryChanged),
                                },
                                TableError::Gap { applied, before } => {
                                    // Nothing fills a gap in a view that reads its own
                                    // source in order. The view is loaded again.
                                    tracing::debug!(%applied, %before, "a change does not follow where the view is");
                                    Came::Failed {
                                        view,
                                        error: CacheError::Interrupted(Interrupt::Behind),
                                    }
                                }
                                // Cannot come: a view that loses its cursor starts
                                // over first, which is answered as that.
                                TableError::NoCursor => Came::Gone,
                                TableError::Capacity => Came::Failed {
                                    view,
                                    error: CacheError::Capacity,
                                },
                            });
                        }
                    }
                }
                if self.table.applied() == Some(at) {
                    return Err(Came::Failed {
                        view,
                        error: CacheError::Interrupted(Interrupt::Behind),
                    });
                }
            }
        }
        .await;
        taken?;
        // The view may have been replaced in the last moment before the answer.
        if self.table.generation() != view {
            return Err(Came::Gone);
        }
        Ok(view)
    }
}
