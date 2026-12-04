//! A dataset, or a shard of one, as a process reaches it where another process hosts
//! it.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use reqwest::Client as HttpClient;

use crate::cache::AttachError;
use crate::cache::CacheError;
use crate::cache::ChangeBatch;
use crate::cache::ChangeRequest;
use crate::cache::DataCursor;
use crate::cache::DatasetId;
use crate::cache::DatasetSource;
use crate::cache::Encoding;
use crate::cache::KeyLoader;
use crate::cache::Snapshot;
use crate::cache::SourceError;
use crate::cache::WriteReceipt;
use crate::cache::channel::DATA_PROTOCOL;
use crate::cache::channel::DATA_SLOT;
use crate::cache::channel::MAX_KEYS;
use crate::cache::channel::broken::Broken;
use crate::cache::channel::data_address::DataAddress;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_request::DataRequest;
use crate::cache::channel::data_request::LONG_POLL_MS;
use crate::cache::channel::expected::Expected;
use crate::cache::channel::holder::Holder;
use crate::cache::channel::link::Link;
use crate::cache::channel::refusal::Refusal;
use crate::cache::channel::remote_snapshot::RemoteSnapshot;
use crate::cache::channel::remote_snapshot::source_error;
use crate::cache::channel::remote_snapshot::unexpected;
use crate::cache::purpose::Purpose;
use crate::cache::traffic_counters::TrafficCounters;
use crate::client::DirectoryClient;
use crate::resource::ResourceName;
use crate::tls::PinnedTls;

/// How long a connection to a host stays open that no request uses. A host serves as
/// many connections at once as it takes, and one that waits for a next request holds
/// one of them: it is not kept for longer than a request is soon expected.
const IDLE_CONNECTION: Duration = Duration::from_secs(5);

/// What another process hosts of a dataset, reached over the data channel.
///
/// The holder is resolved through the directory when it is first needed, and again
/// whenever the one resolved stops being the holder. Every request names the holder
/// the caller resolved, so a host that was replaced says so instead of answering for
/// the dataset.
pub(crate) struct RemoteDataset {
    dataset: DatasetId,
    encoding: Encoding,
    expected: Expected,
    /// The name whose holder serves what this stands for.
    resource: ResourceName,
    directory: DirectoryClient,
    http: HttpClient,
    traffic: Arc<TrafficCounters>,
    /// The host as it was resolved last, until it is replaced or stops answering.
    resolved: Mutex<Option<Arc<Link>>>,
}

impl RemoteDataset {
    pub(crate) fn new(
        dataset: DatasetId,
        encoding: Encoding,
        expected: Expected,
        resource: ResourceName,
        directory: DirectoryClient,
        tls: &PinnedTls,
        traffic: Arc<TrafficCounters>,
    ) -> Result<Self, AttachError> {
        let config = tls
            .client_config()
            .map_err(|error| AttachError::Channel(error.to_string()))?;
        let http = HttpClient::builder()
            .use_preconfigured_tls(config)
            .no_proxy()
            // Where a host is, the directory says. A host that sends a request on
            // elsewhere is not followed.
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(IDLE_CONNECTION)
            .build()
            .map_err(|error| AttachError::Channel(error.to_string()))?;
        Ok(Self {
            dataset,
            encoding,
            expected,
            resource,
            directory,
            http,
            traffic,
            resolved: Mutex::new(None),
        })
    }

    /// Forget the host as it was resolved: the next request resolves it again.
    pub(crate) fn forget(&self) {
        *self.lock() = None;
    }

    /// Read several keys where the dataset is hosted.
    async fn read(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>, CacheError> {
        let asked = keys.len();
        // A host takes no request about more keys than one carries. It is not sent,
        // and said as too large, which sending again does not help.
        if asked > MAX_KEYS {
            return Err(CacheError::TooLarge);
        }
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.to_vec()).collect();
        let reply = self
            .call(Purpose::Read, move |dataset, holder| DataRequest::Read {
                dataset: dataset.clone(),
                keys: keys.clone(),
                holder: holder.clone(),
            })
            .await?;
        match reply {
            DataReply::Values(values) if values.len() == asked => Ok(values),
            // A host that answers with another number of values than keys asked for
            // does not say which key each is for.
            DataReply::Values(_) => Err(CacheError::Unavailable(
                "the host answered with another number of values than keys asked for".to_owned(),
            )),
            DataReply::Refused(Refusal::Miss) => Err(CacheError::Miss),
            DataReply::Refused(Refusal::NotLoaded) => Err(CacheError::NotLoaded),
            DataReply::Refused(Refusal::Interrupted(reason)) => {
                Err(CacheError::Interrupted(reason))
            }
            DataReply::Refused(Refusal::Capacity) => Err(CacheError::Capacity),
            DataReply::Refused(refusal) => Err(source_error(refusal).into()),
            other => Err(unexpected(&other).into()),
        }
    }

    pub(crate) async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, CacheError> {
        // The read validates that exactly one value was returned.
        Ok(self.read(&[key]).await?.pop().flatten())
    }

    pub(crate) async fn write(&self, request: ChangeRequest) -> Result<WriteReceipt, CacheError> {
        match self.submit(request.clone()).await {
            Ok(receipt) => Ok(receipt),
            Err(SourceError::Indeterminate(reason)) => {
                Err(CacheError::Indeterminate { request, reason })
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The host, resolved through the directory when it is not known yet.
    async fn link(&self) -> Result<Arc<Link>, SourceError> {
        if let Some(link) = self.resolved() {
            return Ok(link);
        }
        let link = Arc::new(self.resolve().await?);
        *self.lock() = Some(Arc::clone(&link));
        Ok(link)
    }

    /// Resolve the holder of the name, and check that it serves what this is for.
    async fn resolve(&self) -> Result<Link, SourceError> {
        let member = self
            .directory
            .whereis(&self.resource)
            .await
            .map_err(|error| SourceError::Unavailable(error.to_string()))?
            .ok_or_else(|| {
                SourceError::Unavailable(format!("{} has no ready holder", self.resource))
            })?;
        let endpoint = member
            .endpoints
            .iter()
            .find(|endpoint| endpoint.slot.as_str() == DATA_SLOT)
            .ok_or_else(|| {
                SourceError::Unavailable(format!(
                    "the holder of {} publishes no data endpoint",
                    self.resource
                ))
            })?;
        if endpoint.description.protocol.as_str() != DATA_PROTOCOL {
            return Err(SourceError::Unavailable(format!(
                "the data slot of {} speaks another protocol",
                self.resource
            )));
        }
        let address = DataAddress::parse(endpoint.description.address.as_str())?;
        if address.dataset != self.dataset
            || address.encoding != self.encoding
            || !address.placement.serves(&self.expected)
        {
            return Err(SourceError::Unavailable(format!(
                "the holder of {} serves the dataset under another placement, encoding or identity",
                self.resource
            )));
        }
        Ok(Link::new(
            self.dataset.clone(),
            Holder {
                target: endpoint.target,
                fence: member.fence,
            },
            address.service,
            self.http.clone(),
            Arc::clone(&self.traffic),
        ))
    }

    /// Send a request to the host, resolving it again once if it was replaced or
    /// cannot be reached.
    async fn call(
        &self,
        purpose: Purpose,
        request: impl Fn(&DatasetId, &Holder) -> DataRequest,
    ) -> Result<DataReply, SourceError> {
        // The last refusal of a host that is not the holder the caller resolved. It
        // says why, when resolving the name again does not lead to one that is.
        let mut last_refusal = None;
        for attempt in 0..2 {
            let link = self.link().await?;
            match link.send(purpose, &request).await {
                Ok(DataReply::Refused(refusal)) if replaced(&refusal) => {
                    tracing::debug!(service = %link.service(), ?refusal, "the host is not the holder the caller resolved; the name is resolved again");
                    self.forget();
                    last_refusal = Some(refusal);
                }
                Ok(reply) => return Ok(reply),
                // Not sent: the host is as good as it was, and asking it again would
                // only come to the same.
                Err(Broken::TooLarge) => return Err(SourceError::TooLarge),
                Err(Broken::Transport(reason)) if purpose == Purpose::Write => {
                    // A request that may have committed stays tied to its identity.
                    // A replacement host may have a different source history.
                    self.forget();
                    return Err(SourceError::Indeterminate(reason));
                }
                Err(Broken::Transport(reason) | Broken::Unreachable(reason)) => {
                    tracing::debug!(service = %link.service(), %reason, "the host could not be reached; the name is resolved again");
                    self.forget();
                    if attempt == 1 {
                        return Err(SourceError::Unavailable(reason));
                    }
                }
            }
        }
        Err(source_error(last_refusal.expect("a host refused twice")))
    }

    fn resolved(&self) -> Option<Arc<Link>> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Arc<Link>>> {
        self.resolved.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether the host said that it is not the holder the caller resolved.
fn replaced(refusal: &Refusal) -> bool {
    matches!(
        refusal,
        Refusal::StaleTarget | Refusal::StaleFence | Refusal::NotHeld
    )
}

impl KeyLoader for RemoteDataset {
    fn load<'a>(&'a self, key: &'a [u8]) -> BoxFuture<'a, Result<Option<Bytes>, SourceError>> {
        Box::pin(async move {
            self.get(key).await.map_err(|error| match error {
                CacheError::NotPermitted => SourceError::NotPermitted,
                CacheError::TooLarge => SourceError::TooLarge,
                other => SourceError::Unavailable(other.to_string()),
            })
        })
    }
}

impl DatasetSource for RemoteDataset {
    fn submit(&self, request: ChangeRequest) -> BoxFuture<'_, Result<WriteReceipt, SourceError>> {
        Box::pin(async move {
            // A request the data channel could not carry is not sent, wherever it is
            // made: it is said as that, and not as a failure of the host.
            if request.larger_than_carried() {
                return Err(SourceError::TooLarge);
            }
            let reply = self
                .call(Purpose::Write, move |dataset, holder| DataRequest::Write {
                    dataset: dataset.clone(),
                    request: request.clone(),
                    holder: holder.clone(),
                })
                .await?;
            match reply {
                DataReply::Written(receipt) => Ok(receipt),
                DataReply::Refused(Refusal::Interrupted(reason)) => Err(SourceError::Unavailable(
                    format!("the host's view is interrupted: {reason:?}"),
                )),
                DataReply::Refused(refusal) => Err(source_error(refusal)),
                other => Err(SourceError::Indeterminate(unexpected(&other).to_string())),
            }
        })
    }

    fn open_snapshot(&self) -> BoxFuture<'_, Result<Box<dyn Snapshot>, SourceError>> {
        Box::pin(async move {
            let link = self.link().await?;
            match RemoteSnapshot::open(link).await {
                Ok(snapshot) => Ok(Box::new(snapshot) as Box<dyn Snapshot>),
                // The host serves as many snapshots as it can: it is as good as it
                // was, and is not resolved again for that.
                Err(SourceError::Busy) => Err(SourceError::Busy),
                Err(error) => {
                    // The pages of a snapshot go to the host as it was resolved. One
                    // that cannot be reached, or that is not the holder any more, is
                    // forgotten here: the next attempt resolves the name again.
                    self.forget();
                    Err(error)
                }
            }
        })
    }

    fn changes_after(
        &self,
        cursor: DataCursor,
    ) -> BoxFuture<'_, Result<Vec<ChangeBatch>, SourceError>> {
        Box::pin(async move {
            // The host holds the request until something changes, so that a view that
            // is current hears of the next change as soon as it is committed.
            let reply = self
                .call(Purpose::Sync, move |dataset, holder| DataRequest::Changes {
                    dataset: dataset.clone(),
                    after: cursor,
                    wait_ms: LONG_POLL_MS,
                    holder: holder.clone(),
                })
                .await?;
            match reply {
                DataReply::Batches(batches) => Ok(batches),
                DataReply::Refused(refusal) => Err(source_error(refusal)),
                other => Err(unexpected(&other)),
            }
        })
    }

    fn head(&self) -> BoxFuture<'_, Result<DataCursor, SourceError>> {
        Box::pin(async move {
            let reply = self
                .call(Purpose::Sync, |dataset, holder| DataRequest::Head {
                    dataset: dataset.clone(),
                    holder: holder.clone(),
                })
                .await?;
            match reply {
                DataReply::Head(head) => Ok(head),
                DataReply::Refused(refusal) => Err(source_error(refusal)),
                other => Err(unexpected(&other)),
            }
        })
    }
}
