use crate::cache::AttachError;
use crate::cache::DatasetId;
use crate::cache::ShardCount;
use crate::cache::ShardId;
use crate::client::DirectoryClient;
use crate::id::Principal;
use crate::registration::Registration;
use crate::resource::ResourceName;
use crate::tls::CertFingerprint;
use crate::tls::PinnedTls;

/// The directory a process reaches the datasets it shares with other processes through.
///
/// A process that hosts part of a dataset passes the registration that holds the names
/// it hosts under. Every request on the data channel is authenticated by the
/// certificate it presents, and `principals` says which principal stands behind each
/// certificate the process trusts.
#[derive(Clone)]
pub struct Cluster {
    directory: DirectoryClient,
    registration: Option<Registration>,
    tls: PinnedTls,
    principals: Vec<(CertFingerprint, Principal)>,
    listen: String,
}

impl Cluster {
    /// Reach shared datasets through `directory`.
    ///
    /// `registration` is the session that holds the names this process hosts datasets
    /// under, when it holds any. `tls` is the identity of this process on the data
    /// channel, and the certificates it trusts there.
    pub fn new(
        directory: DirectoryClient,
        registration: Option<Registration>,
        tls: PinnedTls,
        principals: impl IntoIterator<Item = (CertFingerprint, Principal)>,
    ) -> Self {
        Self {
            directory,
            registration,
            tls,
            principals: principals.into_iter().collect(),
            listen: "127.0.0.1:0".to_owned(),
        }
    }

    /// Where the data service of this process listens, as `host:port`.
    ///
    /// Every dataset this process hosts has a data service of its own, and each listens
    /// here: with a port of its own in the address, only one dataset can be hosted. The
    /// default takes a free port of the loopback interface for each, which reaches the
    /// other processes of the same machine.
    ///
    /// The address is published in the directory for the other processes to connect to.
    /// One that stands for every interface, as `0.0.0.0` or `::`, names none they can
    /// connect to: hosting a dataset is then refused, and the interface has to be
    /// named.
    pub fn listen(mut self, listen: impl Into<String>) -> Self {
        self.listen = listen.into();
        self
    }

    pub(crate) fn directory(&self) -> &DirectoryClient {
        &self.directory
    }

    pub(crate) fn tls(&self) -> &PinnedTls {
        &self.tls
    }

    pub(crate) fn listen_address(&self) -> &str {
        &self.listen
    }

    pub(crate) fn principals(&self) -> &[(CertFingerprint, Principal)] {
        &self.principals
    }

    /// The registration that holds `name`, with the grant it is held under.
    pub(crate) fn holding(&self, name: &ResourceName) -> Result<&Registration, AttachError> {
        let registration = self
            .registration
            .as_ref()
            .filter(|registration| registration.grant(name).is_ok())
            .ok_or(AttachError::NothingToHost)?;
        Ok(registration)
    }

    /// The shards of the dataset that this process holds the names of.
    pub(crate) fn owned_shards(&self, dataset: &DatasetId, count: ShardCount) -> Vec<ShardId> {
        let Some(registration) = &self.registration else {
            return Vec::new();
        };
        let mut owned: Vec<_> = registration
            .holds()
            .iter()
            .filter_map(|hold| dataset.shard_of(&hold.name))
            .filter(|shard| shard.get() < count.get())
            .collect();
        owned.sort();
        owned.dedup();
        owned
    }

    /// Whether this process holds `name`.
    pub(crate) fn holds(&self, name: &ResourceName) -> bool {
        self.registration
            .as_ref()
            .is_some_and(|registration| registration.grant(name).is_ok())
    }
}
