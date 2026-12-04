//! The processes a test shares a dataset between, on one directory cluster.

use std::time::Duration;
use std::time::Instant;

use rgproc::cache::CacheRuntime;
use rgproc::cache::Cluster;
use rgproc::cache::DatasetId;
use rgproc::client::ClientError;
use rgproc::client::DirectoryClient;
use rgproc::id::BootId;
use rgproc::registration::Registration;
use rgproc::resource::Claim;
use rgproc::resource::ResourceName;
use rgproc::server::state_machine::Rejection;

use crate::support::CacheProcess;
use crate::support::Cluster as Directory;
use crate::support::Mode;
use crate::support::Who;
use crate::support::cache::way::Way;
use crate::support::free_port;

/// The lease window of the directory: an owner that is cut off loses its name within
/// a few seconds.
///
/// The holders are processes that do real work, and a loaded machine gives them little
/// processor time: a holder that does not get to renew in time loses its name, as one
/// that is cut off does. The window leaves room for that.
pub(crate) const WINDOW: Duration = Duration::from_secs(5);

/// The processes of a test, and the directory they share.
pub(crate) struct Processes {
    pub(crate) directory: Directory,
}

impl Processes {
    /// A directory of three voters, with no process yet.
    pub(crate) async fn start() -> Self {
        Self {
            directory: Directory::start(3, WINDOW, Mode::Embedded).await,
        }
    }

    /// The dataset `name` of the namespace `namespace`.
    pub(crate) fn dataset(&self, namespace: &str, name: &str) -> DatasetId {
        DatasetId::new(namespace, name).expect("the dataset is named")
    }

    /// How a process reaches the directory like any other: every voter, and a port of
    /// its own.
    pub(crate) fn any_way(&self) -> Way {
        Way {
            seeds: self
                .directory
                .voters
                .iter()
                .map(|voter| voter.client_addr().to_owned())
                .collect(),
            listen: format!("127.0.0.1:{}", free_port()),
        }
    }

    /// How a process that is cut off from the directory later reaches it: through the
    /// proxy alone.
    pub(crate) fn through(&self, proxy: &str) -> Way {
        Way {
            seeds: vec![proxy.to_owned()],
            listen: format!("127.0.0.1:{}", free_port()),
        }
    }

    /// Start a process that holds nothing of any dataset.
    pub(crate) async fn onlooker(&self, who: Who) -> CacheProcess {
        // A process that holds no name opens no session.
        let cluster = Cluster::new(
            self.directory.client(who),
            None,
            self.directory.principals().channel(who),
            self.directory.principals().known(),
        )
        .listen(self.any_way().listen);
        CacheProcess::onlooker(CacheRuntime::in_cluster(cluster))
    }

    /// Start a process that holds `names`. Attaching the dataset publishes them.
    pub(crate) async fn process(&self, who: Who, names: &[ResourceName]) -> CacheProcess {
        self.launch(who, names, self.any_way()).await
    }

    /// Start a process that holds `names`, reaching the directory
    /// as `way` says.
    pub(crate) async fn launch(&self, who: Who, names: &[ResourceName], way: Way) -> CacheProcess {
        let seeds: Vec<String> = way.seeds;
        assert!(
            !seeds.is_empty(),
            "a process reaches the directory through at least one seed"
        );
        assert!(
            !names.is_empty(),
            "a process that holds no name opens no session"
        );
        let directory = self.directory.client_with_seeds(who, seeds);
        let registration = directory
            .register(BootId::mint(), names.iter().map(Claim::exclusive))
            .await
            .expect("the names are claimed");
        self.bind(who, registration, directory, &way.listen)
    }

    /// Start a process that takes `names` over from whoever holds them, waiting for
    /// the names to be released.
    pub(crate) async fn take_over(
        &self,
        who: Who,
        names: &[ResourceName],
        way: Way,
    ) -> CacheProcess {
        let deadline = Instant::now() + Duration::from_secs(20);
        let directory = self.directory.client_with_seeds(who, way.seeds);
        loop {
            match directory
                .register(BootId::mint(), names.iter().map(Claim::exclusive))
                .await
            {
                Ok(registration) => {
                    return self.bind(who, registration, directory, &way.listen);
                }
                // The holder did not let go yet: that is not a failure of the claim.
                Err(ClientError::Rejected(Rejection::NameInUse { .. })) => {
                    assert!(Instant::now() < deadline, "the names are never released");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("the claim fails for another reason: {error}"),
            }
        }
    }

    /// Bind a session that holds its names to the directory, as a cache process that
    /// serves the data channel on `listen`.
    fn bind(
        &self,
        who: Who,
        registration: Registration,
        directory: DirectoryClient,
        listen: &str,
    ) -> CacheProcess {
        let cluster = Cluster::new(
            directory,
            Some(registration.clone()),
            self.directory.principals().channel(who),
            self.directory.principals().known(),
        )
        .listen(listen.to_owned());
        CacheProcess::holder(CacheRuntime::in_cluster(cluster), registration)
    }
}
