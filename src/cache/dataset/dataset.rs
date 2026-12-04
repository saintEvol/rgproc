use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use crate::cache::CacheError;
use crate::cache::CacheMode;
use crate::cache::CachePhase;
use crate::cache::DatasetSource;
use crate::cache::DatasetSpec;
use crate::cache::channel::RemoteDataset;
use crate::cache::cluster::Cluster;
use crate::cache::host::Host;
use crate::cache::hosted::Hosted;
use crate::cache::shard_layout::ShardLayout;
use crate::cache::single_flight::SingleFlight;
use crate::cache::table::LocalTable;
use crate::cache::tasks::Tasks;
use crate::cache::traffic_counters::TrafficCounters;
use crate::cache::view::View;
use crate::resource::ResourceName;

/// The dataset as this process takes part in it.
pub(crate) struct Dataset {
    pub(super) spec: DatasetSpec,
    /// The view of the dataset in this process.
    pub(super) table: Arc<LocalTable>,
    pub(super) view: View,
    pub(super) traffic: Arc<TrafficCounters>,
    pub(super) cluster: Option<Arc<Cluster>>,
    /// How the keys of a sharded dataset are placed.
    pub(super) layout: Option<ShardLayout>,
    /// What commits the changes here, when this process hosts part of the dataset.
    pub(super) host: Option<Arc<Host>>,
    /// The data service of this process, once it hosts.
    pub(super) hosted: OnceLock<Hosted>,
    /// The parts other processes host, by the name that holds them.
    pub(super) remotes: Mutex<HashMap<ResourceName, Arc<RemoteDataset>>>,
    pub(super) fills: SingleFlight,
    /// Lets one caller at a time bring the view back when it lost touch with what
    /// commits its changes.
    pub(super) recovering: tokio::sync::Mutex<()>,
    pub(super) tasks: Tasks,
}

impl Dataset {
    /// A dataset that lives in this process alone.
    pub(crate) fn hosted(spec: DatasetSpec, host: Arc<Host>) -> Self {
        Self::shared(spec, Some(host), None, None)
    }

    /// A dataset of a cluster, as this process takes part in it.
    ///
    /// `host` is what commits the changes here, when the process hosts part of the
    /// dataset. `layout` is how a sharded dataset is placed.
    pub(crate) fn shared(
        spec: DatasetSpec,
        host: Option<Arc<Host>>,
        cluster: Option<Arc<Cluster>>,
        layout: Option<ShardLayout>,
    ) -> Self {
        let capacity = spec.capacity;
        Self {
            table: Arc::new(LocalTable::new(capacity)),
            view: View::new(CachePhase::CatchingUp),
            traffic: Arc::default(),
            cluster,
            layout,
            host,
            hosted: OnceLock::new(),
            remotes: Mutex::new(HashMap::new()),
            fills: SingleFlight::default(),
            recovering: tokio::sync::Mutex::new(()),
            tasks: Tasks::default(),
            spec,
        }
    }

    pub(crate) fn spec(&self) -> &DatasetSpec {
        &self.spec
    }

    pub(crate) fn table(&self) -> &LocalTable {
        &self.table
    }

    pub(crate) fn view(&self) -> &View {
        &self.view
    }

    pub(crate) fn tasks(&self) -> &Tasks {
        &self.tasks
    }

    /// Whether this process commits the changes of the dataset itself, so that its
    /// view takes every one of them in as it is committed.
    pub(crate) fn commits_here(&self) -> bool {
        self.host.is_some()
    }

    /// What commits the changes here, of a process that hosts part of the dataset.
    pub(crate) fn committer(&self) -> Arc<dyn DatasetSource> {
        Arc::clone(
            &self
                .host
                .as_ref()
                .expect("a process that hosts commits through its source")
                .source,
        )
    }

    /// Say that this process hosts the dataset through `hosted`.
    pub(crate) fn publish(&self, hosted: Hosted) {
        self.hosted
            .set(hosted)
            .expect("a dataset is hosted once in a process");
    }

    /// What the view of a replicated dataset follows: what commits the changes here,
    /// or where another process commits them.
    pub(crate) fn followed(&self) -> Option<Arc<dyn DatasetSource>> {
        if let Some(host) = &self.host {
            return Some(Arc::clone(&host.source));
        }
        if self.spec.mode != CacheMode::Replicated {
            return None;
        }
        self.source_remote()
            .ok()
            .map(|remote| remote as Arc<dyn DatasetSource>)
    }

    /// Make sure the way to the holder of the dataset can be set up.
    pub(crate) fn reach_source(&self) -> Result<(), CacheError> {
        if self.host.is_none() && self.spec.mode == CacheMode::Replicated {
            self.source_remote()?;
        }
        Ok(())
    }
}
