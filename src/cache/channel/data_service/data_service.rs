//! What a host serves, and how it answers the data channel.

mod snapshots;

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;

use bytes::Bytes;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::rt::TokioTimer;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use super::carried::carried;
use super::reply;
use crate::cache::Allowed;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetId;
use crate::cache::DatasetSource;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_request::DataRequest;
use crate::cache::channel::data_request::LONG_POLL_MS;
use crate::cache::channel::data_request::MAX_KEYS;
use crate::cache::channel::pinned::Pinned;
use crate::cache::channel::placement::Placement;
use crate::cache::channel::refusal::Refusal;
use crate::cache::dataset::Dataset;
use crate::cache::purpose::Purpose;
use crate::cache::shard_layout::ShardLayout;
use crate::cache::traffic_counters::TrafficCounters;
use crate::https::Connection;
use crate::https::Writing;
use crate::https::listen;
use crate::id::Principal;
use crate::id::Target;
use crate::registration::Ownership;
use crate::resource::GrantFence;
use crate::tls::CertFingerprint;

/// How soon a host that waits for a change looks whether one came, when the source
/// cannot say when it changes.
const CHANGE_POLL: Duration = Duration::from_millis(2);

/// How late a host that waits for a change looks again at the latest: it looks less
/// and less often while nothing comes.
const CHANGE_POLL_LATEST: Duration = Duration::from_millis(50);

/// About how many bytes one answer with changes takes on the channel at most, as
/// `ChangeBatch::wire_bytes` says of its batches, and one batch at least. What follows
/// is read by asking again from where the answer ends.
const ANSWER_BYTES: usize = 16 << 20;

/// How long a connected caller has to send the head of a request. A caller that sends
/// nothing does not hold its connection for good.
const HEADER_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the writing of an answer may go on without the connection taking any of
/// it. A caller that asks for a large answer and then reads none of it does not hold
/// its connection for good.
const STALLED: Duration = Duration::from_secs(30);

/// How many callers a host serves at the same time at most. One more is closed at
/// once: each holds a task and buffers. A caller that follows the dataset keeps about
/// one connection to its host busy, and keeps one idle for its next request.
const MAX_CALLERS: usize = 256;

/// What a host serves: the dataset it holds a name of, to the callers it trusts.
pub(crate) struct DataService {
    dataset: DatasetId,
    placement: Placement,
    /// What commits the changes here, and what it keeps of them.
    source: Arc<dyn DatasetSource>,
    /// The activation this host is.
    target: Target,
    /// The grants the hosted names are held under.
    fences: Vec<GrantFence>,
    /// The gate of the session that holds the name. It closes once the name is lost.
    ownership: Ownership,
    allowed: Allowed,
    principals: BTreeMap<CertFingerprint, Principal>,
    /// The view of the host, which reads and changes go through.
    view: std::sync::Weak<Dataset>,
    pinned: Mutex<Pinned>,
    /// The requests this host received, by what they were for.
    received: Arc<TrafficCounters>,
}

impl DataService {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        dataset: DatasetId,
        placement: Placement,
        source: Arc<dyn DatasetSource>,
        target: Target,
        fences: Vec<GrantFence>,
        ownership: Ownership,
        allowed: Allowed,
        principals: BTreeMap<CertFingerprint, Principal>,
        view: std::sync::Weak<Dataset>,
        received: Arc<TrafficCounters>,
    ) -> Self {
        Self {
            dataset,
            placement,
            source,
            target,
            fences,
            ownership,
            allowed,
            principals,
            view,
            pinned: Mutex::default(),
            received,
        }
    }

    /// Serve until `shutdown` turns to `true`, is dropped, or the listener fails.
    ///
    /// The connections belong to the serving: when it ends, every connection still
    /// open is closed.
    pub(crate) async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        tls: TlsAcceptor,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        let served = listen(
            listener,
            tls,
            shutdown,
            Some(MAX_CALLERS),
            move |connection: Connection, peer: SocketAddr| {
                let service = Arc::clone(&self);
                async move {
                    let (stream, certificate) = connection.into_parts();
                    let principal = service
                        .principals
                        .get(&CertFingerprint::of(&certificate))
                        .cloned();
                    let answer = service_fn(move |request| {
                        reply::answer(Arc::clone(&service), principal.clone(), request)
                    });
                    // What is written to the caller fails once it goes on too long
                    // without the caller taking any of it.
                    let stream = TokioIo::new(Writing::new(stream, STALLED));
                    if let Err(error) = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(HEADER_TIMEOUT)
                        .serve_connection(stream, answer)
                        .await
                    {
                        tracing::debug!(%peer, %error, "a data connection ended with an error");
                    }
                }
            },
        )
        .await;
        if let Err(error) = &served {
            tracing::error!(%error, "the data service of a host stopped listening");
        }
        served
    }

    /// Do what a request asks, as far as the caller may.
    pub(super) async fn handle(
        &self,
        principal: Option<Principal>,
        request: DataRequest,
    ) -> DataReply {
        if let Some(refusal) = self.admit(principal.as_ref(), &request) {
            return DataReply::Refused(refusal);
        }
        self.received.count(Purpose::of(&request));
        match request {
            DataRequest::Read { keys, .. } => {
                let Some(view) = self.view.upgrade() else {
                    return DataReply::Refused(Refusal::Failed("the host is stopping".to_owned()));
                };
                let mut values = Vec::with_capacity(keys.len());
                let mut bytes = 0;
                for key in &keys {
                    // The request was admitted for the shards this host owns: the keys
                    // are read here, not sent on to whoever holds them, this host
                    // included.
                    match view.get_here(key).await {
                        Ok(value) => {
                            // The values together have to fit in one answer. A request
                            // that asks for more than the channel carries is not answered
                            // with an answer that cannot be taken. What says how long a
                            // value is takes five bytes, at most, and nothing is one.
                            bytes += value.as_ref().map_or(1, |value: &Bytes| value.len() + 5);
                            if bytes > ANSWER_BYTES {
                                return DataReply::Refused(Refusal::TooLarge);
                            }
                            values.push(value);
                        }
                        Err(error) => {
                            return DataReply::Refused(Refusal::from_cache(error));
                        }
                    }
                }
                DataReply::Values(values)
            }
            DataRequest::Write { request, .. } => self.write(request).await,
            DataRequest::Snapshot {
                snapshot, after, ..
            } => {
                // A request that was admitted has a principal behind it.
                let caller = principal
                    .as_ref()
                    .expect("an admitted request comes from a principal");
                self.snapshot_page(caller, snapshot, after).await
            }
            DataRequest::Changes { after, wait_ms, .. } => self.changes(after, wait_ms).await,
            DataRequest::Head { .. } => match self.source.head().await {
                Ok(head) => DataReply::Head(head),
                Err(error) => DataReply::Refused(Refusal::from_source(error)),
            },
            // The caller let go of its snapshot before the last page: the host holds
            // it for the caller no longer.
            DataRequest::Release { snapshot, .. } => {
                let let_go = self.let_go(snapshot);
                self.release(let_go.into_iter().collect()).await;
                DataReply::Released
            }
        }
    }

    /// Commit a change through the view of the host, which takes it in.
    async fn write(&self, request: ChangeRequest) -> DataReply {
        let Some(view) = self.view.upgrade() else {
            return DataReply::Refused(Refusal::Failed("the host is stopping".to_owned()));
        };
        // The name is held when the change is taken in, not only when the request came
        // in.
        if self.ownership.admit().is_err() {
            return DataReply::Refused(Refusal::NotHeld);
        }
        match view.commit_here(request).await {
            Ok(receipt) => DataReply::Written(receipt),
            Err(error) => DataReply::Refused(Refusal::from_cache(error)),
        }
    }

    /// The changes after `after`, waiting for one to come for up to `wait_ms`.
    async fn changes(&self, after: DataCursor, wait_ms: u64) -> DataReply {
        // Every caller that follows the dataset gives the host a moment to let go of
        // the snapshots that nobody reads any more.
        let idle = self.pinned().evict_idle(Instant::now());
        self.release(idle).await;
        let deadline = Instant::now() + Duration::from_millis(wait_ms.min(LONG_POLL_MS));
        // Taken before the first look, so that a change committed after it is not
        // missed by the wait.
        let mut committed = self.source.changes_committed();
        // Where the source is now is seen first: only a change after it wakes the wait.
        if let Some(committed) = committed.as_mut() {
            committed.borrow_and_update();
        }
        let mut ask_again = CHANGE_POLL;
        loop {
            match self.source.changes_after(after).await {
                Ok(batches) if !batches.is_empty() => {
                    // The name is held when the changes go out, not only when the
                    // request came in.
                    if self.ownership.admit().is_err() {
                        return DataReply::Refused(Refusal::NotHeld);
                    }
                    return DataReply::Batches(carried(batches, ANSWER_BYTES));
                }
                Ok(_) => {}
                Err(error) => return DataReply::Refused(Refusal::from_source(error)),
            }
            let now = Instant::now();
            if now >= deadline {
                return DataReply::Batches(Vec::new());
            }
            let mut cannot_say = false;
            match committed.as_mut() {
                // The source says when it changes: the wait is woken then.
                Some(source) => {
                    let changed = tokio::select! {
                        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => Ok(()),
                        changed = source.changed() => changed,
                    };
                    cannot_say = changed.is_err();
                }
                // The source cannot say: it is asked again, less and less often.
                None => {
                    tokio::time::sleep((deadline - now).min(ask_again)).await;
                    ask_again = (ask_again * 2).min(CHANGE_POLL_LATEST);
                }
            }
            // The source stopped being able to say.
            if cannot_say {
                committed = None;
                ask_again = CHANGE_POLL;
            }
        }
    }

    /// Whether the caller may have a request of `purpose` done at all, and the refusal
    /// when it may not.
    ///
    /// That is known before anything of the request is read, so it comes first: a
    /// caller that may not do what its request is for has no body read.
    pub(super) fn welcomes(
        &self,
        principal: Option<&Principal>,
        purpose: Purpose,
    ) -> Option<Refusal> {
        // A caller whose certificate stands behind no principal may do nothing, however
        // it got a connection.
        let Some(principal) = principal else {
            return Some(Refusal::NotPermitted);
        };
        let may = if purpose == Purpose::Write {
            self.allowed.may_write(principal)
        } else {
            self.allowed.may_read(principal)
        };
        if !may {
            return Some(Refusal::NotPermitted);
        }
        // A host that lost the name does not serve the dataset any more, and reads no
        // body of a request to it either.
        if self.ownership.admit().is_err() {
            return Some(Refusal::NotHeld);
        }
        None
    }

    /// Whether the caller may have this request done, and the refusal when it may not.
    ///
    /// Who the caller is and what it may do come first: a caller that may do nothing
    /// with the dataset learns nothing about the host.
    pub(super) fn admit(
        &self,
        principal: Option<&Principal>,
        request: &DataRequest,
    ) -> Option<Refusal> {
        // A caller whose certificate stands behind no principal may do nothing, however
        // it got a connection.
        let Some(principal) = principal else {
            return Some(Refusal::NotPermitted);
        };
        let may = if request.changes() {
            self.allowed.may_write(principal)
        } else {
            self.allowed.may_read(principal)
        };
        if !may {
            return Some(Refusal::NotPermitted);
        }
        if request.dataset() != &self.dataset {
            return Some(Refusal::OtherDataset(request.dataset().clone()));
        }
        // The caller resolved this host as it is now, or it has to resolve again.
        let holder = request.holder();
        if holder.target != self.target {
            return Some(Refusal::StaleTarget);
        }
        if !self.fences.contains(&holder.fence) {
            return Some(Refusal::StaleFence);
        }
        // A host that lost the name does not serve the dataset any more.
        if self.ownership.admit().is_err() {
            return Some(Refusal::NotHeld);
        }
        let keys = request.keys();
        // A request about more keys than a host takes in at once is not taken apart.
        if keys.len() > MAX_KEYS {
            return Some(Refusal::TooManyKeys);
        }
        if let Placement::Shards { count, .. } = &self.placement {
            let layout = ShardLayout::new(*count);
            if let Some(shard) = keys
                .iter()
                .map(|key| layout.shard_of(key))
                .find(|shard| !self.placement.covers(*shard))
            {
                return Some(Refusal::NotOwned(shard));
            }
        }
        None
    }

    pub(super) fn pinned(&self) -> std::sync::MutexGuard<'_, Pinned> {
        self.pinned.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
