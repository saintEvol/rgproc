//! Registering the names a process hosts, and attaching its dataset the way its
//! placement says.

use std::path::Path;

use rgproc::cache::Allowed;
use rgproc::cache::AttachError;
use rgproc::cache::CacheMode;
use rgproc::cache::CacheRuntime;
use rgproc::cache::Cluster;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::MemorySource;
use rgproc::cache::ShardId;
use rgproc::cache::Source;
use rgproc::client::ClientError;
use rgproc::client::DirectoryClient;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::resource::Claim;
use rgproc::tls::PinnedTls;
use rgproc::tls::TlsIdentity;
use rgproc::tls::TlsTrust;

use super::node_config::NodeConfig;
use super::parts::Parts;
use super::process::Process;

/// How a process commits when nothing is behind the dataset.
fn memory() -> Source {
    Source::Memory(std::sync::Arc::new(MemorySource::new()))
}

/// Register the names the process hosts, and attach the dataset as its placement says.
pub(crate) async fn attach(config: &NodeConfig) -> Result<Process, String> {
    let dataset = config.dataset()?;
    let boot = BootId::mint();
    let Some(cluster_id) = config.cluster_id else {
        return attach_alone(config, dataset, boot).await;
    };
    if config.principals.is_empty() {
        return Err(
            "a process that shares a dataset lists the principals behind the certificates it trusts"
                .to_owned(),
        );
    }
    let tls = config
        .tls
        .as_ref()
        .ok_or("a process that reaches a directory has an identity")?;
    let identity = || {
        TlsIdentity::from_pem(&read(&tls.certificate)?, &read(&tls.private_key)?)
            .map_err(|error| error.to_string())
    };
    let trusted = config
        .trusted
        .as_ref()
        .ok_or("the certificates of the directory are trusted through a file")?;
    let trust = TlsTrust::from_pem(&read(trusted)?).map_err(|error| error.to_string())?;
    let directory = DirectoryClient::connect(
        cluster_id,
        config.seeds.clone(),
        PinnedTls::new(identity()?, trust),
    )
    .map_err(|error| error.to_string())?;

    let claims: Vec<Claim> = config.claims.iter().map(Claim::exclusive).collect();
    let registration = if claims.is_empty() {
        None
    } else {
        let registration = directory
            .register(boot, claims)
            .await
            .map_err(|error: ClientError| error.to_string())?;
        Some(registration)
    };

    // On the data channel the process is known by the same certificate, and trusts
    // the certificates of every principal.
    let known: Vec<_> = config
        .principals
        .iter()
        .map(|entry| (entry.fingerprint, entry.principal.clone()))
        .collect();
    let trust = TlsTrust::of(known.iter().map(|(fingerprint, _)| *fingerprint));
    let cluster = Cluster::new(
        directory,
        registration.clone(),
        PinnedTls::new(identity()?, trust),
        known,
    )
    .listen(config.listen.clone());
    let parts = Parts {
        dataset,
        boot,
        registration,
    };
    attach_with(CacheRuntime::in_cluster(cluster), config, parts).await
}

/// A process without a directory holds its dataset alone.
async fn attach_alone(
    config: &NodeConfig,
    dataset: DatasetId,
    boot: BootId,
) -> Result<Process, String> {
    if config.mode != CacheMode::Local {
        return Err("a sharded or replicated dataset is shared through a directory".to_owned());
    }
    let parts = Parts {
        dataset,
        boot,
        registration: None,
    };
    attach_with(CacheRuntime::new(), config, parts).await
}

/// Attach the dataset the way its placement says.
async fn attach_with(
    runtime: CacheRuntime,
    config: &NodeConfig,
    parts: Parts,
) -> Result<Process, String> {
    let dataset = parts.dataset;
    let known: Vec<Principal> = config
        .principals
        .iter()
        .map(|entry| entry.principal.clone())
        .collect();
    let allowed = Allowed {
        readers: known.iter().cloned().collect(),
        writers: known.into_iter().collect(),
    };
    let (spec, source, owned) = match config.mode {
        CacheMode::Local => (
            DatasetSpec::local(dataset.clone(), config.encoding.clone(), config.capacity),
            Some(memory()),
            Vec::new(),
        ),
        CacheMode::Sharded => {
            let count = config
                .shards
                .ok_or("a sharded dataset says how many shards it has")?;
            let mut owned: Vec<ShardId> = config
                .claims
                .iter()
                .filter_map(|name| dataset.shard_of(name))
                .filter(|shard| shard.get() < count.get())
                .collect();
            owned.sort();
            owned.dedup();
            // The process commits through a source of its own for the shards it owns.
            let source = if owned.is_empty() {
                None
            } else {
                Some(memory())
            };
            (
                DatasetSpec::sharded(
                    dataset.clone(),
                    config.encoding.clone(),
                    config.capacity,
                    count,
                    allowed,
                ),
                source,
                owned,
            )
        }
        CacheMode::Replicated => {
            // The process that holds the source name commits through a source.
            let hosting = config
                .claims
                .iter()
                .any(|name| *name == dataset.source_name());
            (
                DatasetSpec::replicated(
                    dataset.clone(),
                    config.encoding.clone(),
                    config.capacity,
                    allowed,
                ),
                if hosting { Some(memory()) } else { None },
                Vec::new(),
            )
        }
    };
    let cache = runtime
        .attach(spec, source)
        .await
        .map_err(|error: AttachError| error.to_string())?;
    // The handle keeps the dataset, and so its tasks, alive: the runtime itself is
    // not needed for that.
    Ok(Process {
        cache,
        registration: parts.registration,
        boot: parts.boot,
        mode: config.mode,
        owned,
    })
}

/// Read a file that holds PEM text.
fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path)
        .map_err(|error| format!("{} cannot be read: {error}", path.display()))
}
