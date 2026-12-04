use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use tokio::sync::Mutex as Turnstile;

use crate::cache::AttachError;
use crate::cache::Cluster;
use crate::cache::DatasetCache;
use crate::cache::DatasetId;
use crate::cache::DatasetSpec;
use crate::cache::Source;
use crate::cache::dataset::Dataset;
use crate::validation_error::ValidationError;

/// What an application process takes part in datasets through. There is one per
/// process.
///
/// Every caller that attaches the same dataset with the same specification shares the
/// one view of it that the process holds. Tasks that keep a dataset current belong to
/// it here, and end with the runtime.
#[derive(Default)]
pub struct CacheRuntime {
    cluster: Option<Arc<Cluster>>,
    datasets: Mutex<HashMap<DatasetId, Arc<Dataset>>>,
    /// The opening of a dataset that is under way, one at a time for each dataset.
    opening: Mutex<HashMap<DatasetId, Arc<Turnstile<()>>>>,
}

impl CacheRuntime {
    /// A runtime for datasets that live in this process alone.
    pub fn new() -> Self {
        Self::default()
    }

    /// A runtime for datasets this process shares with other processes through a
    /// directory.
    pub fn in_cluster(cluster: Cluster) -> Self {
        Self {
            cluster: Some(Arc::new(cluster)),
            datasets: Mutex::new(HashMap::new()),
            opening: Mutex::new(HashMap::new()),
        }
    }

    /// Attach this process to a dataset.
    ///
    /// `source` is what commits the changes when this process hosts the dataset, or
    /// part of it, and `None` when it hosts nothing of it. Attaching the same dataset
    /// with the same specification again gives a handle to the view that exists.
    pub async fn attach(
        &self,
        spec: DatasetSpec,
        source: Option<Source>,
    ) -> Result<DatasetCache, AttachError> {
        spec.check()?;
        if spec.capacity == 0 {
            return Err(AttachError::Invalid(ValidationError::new(
                "dataset capacity",
                "is zero",
            )));
        }
        if let Some(dataset) = self.attached(&spec)? {
            return Ok(dataset);
        }
        // One task opens a dataset at a time. Another that attaches the same dataset
        // meanwhile waits for that one and shares what it opened: opened twice, a
        // dataset this process hosts would get a second data service.
        let opening = {
            let mut openings = self.lock_opening();
            Arc::clone(openings.entry(spec.dataset.clone()).or_default())
        };
        let _turn = opening.lock().await;
        // The dataset may have been attached meanwhile, by the one that had the turn.
        // Then this caller opens nothing, and its part in the opening is over: the way
        // in is forgotten unless another task still waits for it. A caller that opens
        // keeps it: it is what the next one waits for.
        match self.attached(&spec) {
            // The view that was opened is this caller's too.
            Ok(Some(dataset)) => {
                self.forget_opening(&spec.dataset, &opening);
                return Ok(dataset);
            }
            // Attached under another specification: it is not opened here either.
            Err(error) => {
                self.forget_opening(&spec.dataset, &opening);
                return Err(error);
            }
            Ok(None) => {}
        }
        let opened = crate::cache::opening::open(self.cluster.as_ref(), &spec, source).await;
        // The opening is over. It is forgotten unless another task still waits for it.
        // The dataset is put with the openings held: a caller that finds no dataset
        // finds no free way to open one either, so none is opened twice.
        let mut openings = self.lock_opening();
        let dataset = match opened {
            Ok(dataset) => {
                self.lock()
                    .insert(spec.dataset.clone(), Arc::clone(&dataset));
                dataset
            }
            Err(error) => {
                self.forget_opening_in(&mut openings, &spec.dataset, &opening);
                return Err(error);
            }
        };
        self.forget_opening_in(&mut openings, &spec.dataset, &opening);
        Ok(DatasetCache::of(dataset))
    }

    /// The opening of a dataset is over: its way in is forgotten unless another task
    /// still waits for it.
    fn forget_opening(&self, dataset: &DatasetId, opening: &Arc<Turnstile<()>>) {
        let mut openings = self.lock_opening();
        self.forget_opening_in(&mut openings, dataset, opening);
    }

    fn forget_opening_in(
        &self,
        openings: &mut HashMap<DatasetId, Arc<Turnstile<()>>>,
        dataset: &DatasetId,
        opening: &Arc<Turnstile<()>>,
    ) {
        // The map and this caller hold it: no one waits.
        if Arc::strong_count(opening) == 2 {
            openings.remove(dataset);
        }
    }

    /// How many datasets this process is attached to.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn attached(&self, spec: &DatasetSpec) -> Result<Option<DatasetCache>, AttachError> {
        let dataset = self.lock().get(&spec.dataset).cloned();
        match dataset {
            Some(dataset) if dataset.spec() == spec => Ok(Some(DatasetCache::of(dataset))),
            Some(_) => Err(AttachError::AlreadyAttached(spec.dataset.clone())),
            None => Ok(None),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<DatasetId, Arc<Dataset>>> {
        self.datasets.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_opening(&self) -> std::sync::MutexGuard<'_, HashMap<DatasetId, Arc<Turnstile<()>>>> {
        self.opening.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::cache::AttachError;
    use crate::cache::DatasetId;
    use crate::cache::DatasetSource;
    use crate::cache::DatasetSpec;
    use crate::cache::Encoding;
    use crate::cache::MemorySource;
    use crate::cache::dataset::Dataset;
    use crate::cache::fill::Fill;
    use crate::cache::host::Host;

    use super::CacheRuntime;

    /// A local dataset that lives in memory, with room for `capacity` bytes.
    fn spec(dataset: &DatasetId, capacity: usize) -> DatasetSpec {
        DatasetSpec::local(dataset.clone(), Encoding::parse("text").unwrap(), capacity)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_way_into_an_opening_is_forgotten_once_nobody_waits_for_it() {
        let runtime = Arc::new(CacheRuntime::new());
        let dataset = DatasetId::new("example", "prices").unwrap();
        // An opening of the dataset is under way, and holds the turn.
        let way = {
            let mut openings = runtime.lock_opening();
            Arc::clone(openings.entry(dataset.clone()).or_default())
        };
        let turn = way.clone().lock_owned().await;

        // Another caller attaches the same dataset under another specification. It
        // takes the way in, and waits for the turn.
        let waiting = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let dataset = dataset.clone();
            async move { runtime.attach(spec(&dataset, 2), None).await }
        });
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while Arc::strong_count(&way) < 4 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the other caller takes the way in"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }

        // The opening ends with the dataset attached under its own specification, and
        // the one that opened lets go of the way in. The waiting caller is refused,
        // and keeps no way in: nothing waits for it any more.
        let source: Arc<dyn DatasetSource> = Arc::new(MemorySource::new());
        let opened = Arc::new(Dataset::hosted(
            spec(&dataset, 1),
            Arc::new(Host {
                source,
                fill: Fill::None,
                ownership: None,
            }),
        ));
        runtime.lock().insert(dataset, opened);
        drop(way);
        drop(turn);
        let refused = waiting.await.unwrap();
        assert!(
            matches!(refused, Err(AttachError::AlreadyAttached(_))),
            "{refused:?}"
        );
        assert!(runtime.lock_opening().is_empty());
        assert_eq!(runtime.len(), 1);
    }
}
