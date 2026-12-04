//! Opening a dataset: what a process holds of it decides how it takes part in it.

use std::sync::Arc;

use crate::cache::AttachError;
use crate::cache::CacheMode;
use crate::cache::CachePhase;
use crate::cache::DatasetSource;
use crate::cache::DatasetSpec;
use crate::cache::MemorySource;
use crate::cache::ShardLayout;
use crate::cache::Source;
use crate::cache::channel::Placement;
use crate::cache::cluster::Cluster;
use crate::cache::dataset::Dataset;
use crate::cache::fill::Fill;
use crate::cache::host::Host;
use crate::cache::hosting;
use crate::cache::replica;

/// Open the dataset for this process.
pub(crate) async fn open(
    cluster: Option<&Arc<Cluster>>,
    spec: &DatasetSpec,
    source: Option<Source>,
) -> Result<Arc<Dataset>, AttachError> {
    match spec.mode {
        CacheMode::Local => local(spec, source).await,
        CacheMode::Sharded => {
            let cluster = cluster.ok_or(AttachError::NoDirectory)?;
            sharded(cluster, spec, source).await
        }
        CacheMode::Replicated => {
            let cluster = cluster.ok_or(AttachError::NoDirectory)?;
            replicated(cluster, spec, source).await
        }
    }
}

/// A dataset that lives in this process alone.
async fn local(spec: &DatasetSpec, source: Option<Source>) -> Result<Arc<Dataset>, AttachError> {
    // Nothing behind the dataset: this process is its source.
    let (source, fill): (Arc<dyn DatasetSource>, Fill) = match source {
        None => (Arc::new(MemorySource::for_cache(spec.capacity)), Fill::None),
        Some(source) => parts(source, spec.capacity),
    };
    let dataset = Arc::new(Dataset::hosted(
        spec.clone(),
        Arc::new(Host {
            source,
            fill,
            ownership: None,
        }),
    ));
    dataset.load().await.map_err(AttachError::Load)?;
    Ok(dataset)
}

/// A dataset whose shards are owned by the holders of their names.
async fn sharded(
    cluster: &Arc<Cluster>,
    spec: &DatasetSpec,
    source: Option<Source>,
) -> Result<Arc<Dataset>, AttachError> {
    let count = spec
        .shards
        .expect("a sharded dataset says how many shards it has");
    let owned = cluster.owned_shards(&spec.dataset, count);
    if owned.is_empty() {
        // This process owns no shard. Every key is read and changed where its shard
        // is owned, and there is nothing here to commit through.
        if source.is_some() {
            return Err(AttachError::NothingToHost);
        }
        let dataset = Arc::new(Dataset::shared(
            spec.clone(),
            None,
            Some(Arc::clone(cluster)),
            Some(ShardLayout::new(count)),
        ));
        dataset.view().set(CachePhase::Ready);
        return Ok(dataset);
    }
    let (source, fill) = parts(source.ok_or(AttachError::NoSource)?, spec.capacity);
    let dataset = Arc::new(Dataset::shared(
        spec.clone(),
        Some(Arc::new(Host {
            source,
            fill,
            ownership: Some(
                cluster
                    .holding(&spec.dataset.shard_name(owned[0]))?
                    .ownership(),
            ),
        })),
        Some(Arc::clone(cluster)),
        Some(ShardLayout::new(count)),
    ));
    dataset.load().await.map_err(AttachError::Load)?;
    let names: Vec<_> = owned
        .iter()
        .map(|shard| spec.dataset.shard_name(*shard))
        .collect();
    let hosted = hosting::start(
        &dataset,
        Placement::Shards { count, owned },
        &names,
        cluster,
    )
    .await?;
    dataset.publish(hosted);
    Ok(dataset)
}

/// A dataset of which every process of the cluster holds every key.
async fn replicated(
    cluster: &Arc<Cluster>,
    spec: &DatasetSpec,
    source: Option<Source>,
) -> Result<Arc<Dataset>, AttachError> {
    let source_name = spec.dataset.source_name();
    if !cluster.holds(&source_name) {
        // This process commits through the holder of the source name, and keeps a
        // full view of what it commits.
        if source.is_some() {
            return Err(AttachError::NothingToHost);
        }
        let dataset = Arc::new(Dataset::shared(
            spec.clone(),
            None,
            Some(Arc::clone(cluster)),
            None,
        ));
        dataset
            .reach_source()
            .map_err(|error| AttachError::Channel(error.to_string()))?;
        replica::spawn(&dataset);
        return Ok(dataset);
    }
    // Every process of a replicated dataset holds every key, the host included: a
    // key its view lacks is one the dataset lacks, whatever is behind the dataset.
    // Nothing is filled from there on a read.
    let (source, _) = parts(source.ok_or(AttachError::NoSource)?, spec.capacity);
    let dataset = Arc::new(Dataset::shared(
        spec.clone(),
        Some(Arc::new(Host {
            source,
            fill: Fill::None,
            ownership: Some(cluster.holding(&source_name)?.ownership()),
        })),
        Some(Arc::clone(cluster)),
        None,
    ));
    // Every process of a replicated dataset holds every key, the host included.
    dataset.load_whole().await.map_err(AttachError::Load)?;
    let hosted = hosting::start(
        &dataset,
        Placement::Dataset,
        std::slice::from_ref(&source_name),
        cluster,
    )
    .await?;
    dataset.publish(hosted);
    replica::spawn(&dataset);
    Ok(dataset)
}

/// What commits the changes of the dataset here, and what fills a key the view lacks
/// when the view is one process's own.
fn parts(source: Source, capacity: usize) -> (Arc<dyn DatasetSource>, Fill) {
    match source {
        Source::Memory(memory) => (memory, Fill::None),
        Source::OnDemand(loader) => (
            Arc::new(MemorySource::for_cache(capacity)),
            Fill::Loader(loader),
        ),
        Source::Adapter(adapter) => (adapter, Fill::Store),
    }
}
