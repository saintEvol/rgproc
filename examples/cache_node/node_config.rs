use std::path::Path;
use std::path::PathBuf;

use rgproc::cache::CacheMode;
use rgproc::cache::DatasetId;
use rgproc::cache::Encoding;
use rgproc::id::ClusterId;
use rgproc::id::Principal;
use rgproc::resource::ResourceName;

use super::identity_files::IdentityFiles;
use super::principal_entry::PrincipalEntry;

/// The configuration of one process, as a TOML file.
///
/// A process without a `cluster_id` holds its dataset alone. One with it reaches a
/// directory, and holds the names in `claims`: the source name of a replicated
/// dataset, or the shard names of a sharded one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    pub dataset: String,
    #[serde(default = "local")]
    pub mode: CacheMode,
    #[serde(default = "default_encoding")]
    pub encoding: Encoding,
    #[serde(default = "default_capacity")]
    pub capacity: usize,
    /// How many shards the dataset has. A sharded dataset says it.
    pub shards: Option<rgproc::cache::ShardCount>,
    pub cluster_id: Option<ClusterId>,
    #[serde(default)]
    pub seeds: Vec<String>,
    #[serde(default)]
    pub claims: Vec<ResourceName>,
    #[serde(default)]
    pub principal: Option<Principal>,
    pub tls: Option<IdentityFiles>,
    /// The PEM certificates of the directory nodes this process trusts.
    #[serde(default)]
    pub trusted: Option<PathBuf>,
    /// Every principal that may read or change the dataset, behind its certificate.
    #[serde(default)]
    pub principals: Vec<PrincipalEntry>,
    /// Where the data service of this process listens.
    #[serde(default = "default_listen")]
    pub listen: String,
}

impl NodeConfig {
    /// Read the configuration from a TOML file. Relative paths are relative to the
    /// directory of the file.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("{} cannot be read: {error}", path.display()))?;
        let mut config: Self = toml::from_str(&text)
            .map_err(|error| format!("the configuration is not valid: {error}"))?;
        let base = path.parent().unwrap_or(Path::new("."));
        let resolve = |file: PathBuf| {
            if file.is_absolute() {
                file
            } else {
                base.join(file)
            }
        };
        if let Some(tls) = &mut config.tls {
            tls.certificate = resolve(tls.certificate.clone());
            tls.private_key = resolve(tls.private_key.clone());
        }
        config.trusted = config.trusted.map(resolve);
        Ok(config)
    }

    /// The dataset the process takes part in, from `namespace/name`.
    pub fn dataset(&self) -> Result<DatasetId, String> {
        let (namespace, name) = self
            .dataset
            .split_once('/')
            .ok_or_else(|| format!("the dataset is `namespace/name`, not {:?}", self.dataset))?;
        DatasetId::new(namespace, name).map_err(|error| error.to_string())
    }
}

fn default_encoding() -> Encoding {
    Encoding::parse("text").expect("the encoding name is valid")
}

fn local() -> CacheMode {
    CacheMode::Local
}

fn default_capacity() -> usize {
    64 << 20
}

fn default_listen() -> String {
    "127.0.0.1:0".to_owned()
}
