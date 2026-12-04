use std::path::Path;
use std::path::PathBuf;

use rgproc::cache::CacheMode;
use rgproc::cache::DatasetId;
use rgproc::resource::ResourceName;

use crate::support::Cluster as Directory;
use crate::support::Who;

/// The files one example process starts from, and the TOML file that names them.
pub(crate) struct NodeFiles {
    /// Where every file of the process is.
    pub(crate) directory: PathBuf,
}

impl NodeFiles {
    /// A directory for the files of processes that hold their datasets alone.
    pub(crate) fn alone(directory: &Path) -> Self {
        std::fs::create_dir_all(directory).unwrap();
        Self {
            directory: directory.to_path_buf(),
        }
    }

    /// Write the files of the processes of a directory cluster: the certificates of
    /// the principals and of the voters.
    pub(crate) fn with_cluster(directory: &Path, cluster: &Directory) -> Self {
        let files = Self::alone(directory);
        cluster.principals().write_pem(directory);
        let voters = cluster.write_voters_pem();
        if voters.parent() != Some(directory) {
            std::fs::copy(&voters, directory.join("voters.pem")).unwrap();
        }
        files
    }

    /// The TOML file of a process that holds its dataset alone.
    pub(crate) fn local(&self, dataset: &DatasetId, capacity: usize) -> PathBuf {
        let text = format!("dataset = \"{dataset}\"\nmode = \"local\"\ncapacity = {capacity}\n");
        self.write_config("local", text)
    }

    /// The TOML file of a process of the cluster, acting as `who` and holding `claims`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn in_cluster(
        &self,
        cluster: &Directory,
        who: Who,
        dataset: &DatasetId,
        mode: CacheMode,
        capacity: usize,
        shards: Option<rgproc::cache::ShardCount>,
        claims: &[ResourceName],
        listen: &str,
    ) -> PathBuf {
        let seeds: Vec<String> = cluster
            .voters
            .iter()
            .map(|voter| format!("\"{}\"", voter.client_addr()))
            .collect();
        let claims: Vec<String> = claims.iter().map(|claim| format!("\"{claim}\"")).collect();
        let principals: Vec<String> = cluster
            .principals()
            .known()
            .iter()
            .map(|(fingerprint, principal)| {
                format!("{{ fingerprint = \"{fingerprint}\", principal = \"{principal}\" }}")
            })
            .collect();
        let shards = shards.map_or_else(String::new, |count| format!("shards = {count}\n"));
        let text = format!(
            "dataset = \"{dataset}\"\n\
             mode = \"{}\"\n\
             capacity = {capacity}\n\
             {shards}\
             cluster_id = \"{}\"\n\
             seeds = [{}]\n\
             claims = [{}]\n\
             principals = [{}]\n\
             listen = \"{listen}\"\n\
             trusted = \"voters.pem\"\n\
             [tls]\n\
             certificate = \"{}.crt.pem\"\n\
             private_key = \"{}.key.pem\"\n",
            mode_name(mode),
            cluster.id,
            seeds.join(", "),
            claims.join(", "),
            principals.join(", "),
            who.name(),
            who.name(),
        );
        self.write_config(who.name(), text)
    }

    fn write_config(&self, who: &str, text: String) -> PathBuf {
        let path = self.directory.join(format!("{who}.toml"));
        std::fs::write(&path, text).unwrap();
        path
    }
}

/// The name of a mode in the configuration of a process.
fn mode_name(mode: CacheMode) -> &'static str {
    match mode {
        CacheMode::Local => "local",
        CacheMode::Sharded => "sharded",
        CacheMode::Replicated => "replicated",
    }
}
