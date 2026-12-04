use std::io;
use std::sync::Arc;

use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cache::ShardId;
use crate::cache::channel::Placement;
use crate::cache::hosting::HostingPermit;
use crate::cache::hosting::Published;
use crate::cache::traffic_counters::TrafficCounters;

/// What a process runs to host a dataset, or some shards of one.
///
/// The data service belongs to it: when the host goes, the service stops and every
/// connection still open is closed.
#[derive(Debug)]
pub(crate) struct Hosted {
    /// What the host serves.
    placement: Placement,
    stop: watch::Sender<bool>,
    serving: JoinHandle<io::Result<()>>,
    /// The requests this host received, by what they were for.
    received: Arc<TrafficCounters>,
    publication: Published,
    runtime: Handle,
    _permit: HostingPermit,
}

impl Hosted {
    pub(crate) fn new(
        placement: Placement,
        stop: watch::Sender<bool>,
        serving: JoinHandle<io::Result<()>>,
        received: Arc<TrafficCounters>,
        publication: Published,
        permit: HostingPermit,
    ) -> Self {
        Self {
            placement,
            stop,
            serving,
            received,
            publication,
            runtime: Handle::current(),
            _permit: permit,
        }
    }

    /// Whether the host owns the shard.
    pub(crate) fn covers(&self, shard: ShardId) -> bool {
        self.placement.covers(shard)
    }

    /// The counters of the requests this host received.
    pub(crate) fn received(&self) -> &Arc<TrafficCounters> {
        &self.received
    }

    pub(crate) fn stopped(&self) -> bool {
        *self.stop.borrow() || self.serving.is_finished()
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        let _ = self.stop.send_replace(true);
        self.serving.abort();
        let publication = self.publication.clone();
        self.runtime
            .spawn(async move { publication.withdraw().await });
    }
}
