//! Fixtures shared by the integration tests.

#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod await_condition;
#[cfg(feature = "server")]
mod blackhole_policy;
#[cfg(feature = "server")]
mod bootstrap_config;
#[cfg(feature = "cache")]
mod cache;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
mod caller_process;
#[cfg(feature = "server")]
mod cluster;
mod directory_fixture;
#[cfg(any(feature = "kameo-remote", feature = "cache"))]
#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod example_binary;
#[cfg(feature = "server")]
mod free_port;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
mod kameo;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
mod kameo_pair;
#[cfg(feature = "server")]
mod management;
#[cfg(feature = "server")]
mod mode;
#[cfg(feature = "server")]
mod principals;
#[cfg(feature = "server")]
mod registration;
#[cfg(feature = "server")]
mod reply_blackhole;
#[cfg(feature = "server")]
mod running;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
mod service_process;
#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod signal;
#[cfg_attr(not(feature = "server"), allow(dead_code))]
mod test_identity;
mod test_ids;
#[cfg(feature = "server")]
mod tls_records;
#[cfg(feature = "server")]
mod voter;
#[cfg(feature = "server")]
mod voters;
#[cfg(feature = "server")]
mod who;

#[cfg(feature = "server")]
pub(crate) use await_condition::await_condition;
#[cfg(feature = "server")]
pub(crate) use bootstrap_config::write as write_bootstrap_config;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::CacheProcess;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::CountingSource;
#[cfg(feature = "cache")]
pub(crate) use cache::Fault;
#[cfg(feature = "cache")]
pub(crate) use cache::GatedLoader;
#[cfg(feature = "cache")]
pub(crate) use cache::MapLoader;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::Node;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::NodeFiles;
#[cfg(feature = "cache")]
pub(crate) use cache::PersistentSource;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::Processes;
#[cfg(feature = "cache")]
pub(crate) use cache::Replaying;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::ResidentWatch;
#[cfg(feature = "cache")]
pub(crate) use cache::SlowKeyStore;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::SlowStore;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::Way;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::command;
#[cfg(all(feature = "cache", feature = "server"))]
pub(crate) use cache::report;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use caller_process::CallerProcess;
#[cfg(feature = "server")]
pub(crate) use cluster::Cluster;
pub(crate) use directory_fixture::DirectoryFixture;
pub(crate) use directory_fixture::changed_names;
#[cfg(all(feature = "server", any(feature = "kameo-remote", feature = "cache")))]
pub(crate) use free_port::free_port;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use kameo::Mistyped;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use kameo::Published;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use kameo::PublishedActor;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use kameo::published;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use kameo_pair::Pair;
#[cfg(feature = "server")]
pub(crate) use management::gprocd;
#[cfg(feature = "server")]
pub(crate) use management::stderr;
#[cfg(feature = "server")]
pub(crate) use management::stdout;
#[cfg(feature = "server")]
pub(crate) use mode::Mode;
#[cfg(feature = "server")]
pub(crate) use registration::register_ready;
#[cfg(feature = "server")]
pub(crate) use reply_blackhole::ReplyBlackhole;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
pub(crate) use service_process::ServiceProcess;
#[cfg(feature = "server")]
pub(crate) use test_identity::TestIdentity;
pub(crate) use test_ids::TestIds;
pub(crate) use test_ids::name;
#[cfg(feature = "server")]
pub(crate) use test_ids::node_ids;
#[cfg(feature = "server")]
pub(crate) use voters::applied_of;
#[cfg(feature = "server")]
pub(crate) use voters::await_applied;
#[cfg(feature = "server")]
pub(crate) use voters::await_voters;
#[cfg(feature = "server")]
pub(crate) use who::Who;
