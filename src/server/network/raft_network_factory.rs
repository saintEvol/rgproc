//! Creating the inner-network connection to one voter.

use std::time::Duration;

use reqwest::Client as HttpClient;

use crate::id::NodeId;
use crate::server::network::NetworkError;
use crate::server::network::peer::Peer;
use crate::server::network::raft_network::RaftNetwork;
use crate::server::raft_types::TypeConfig;
use crate::tls::PinnedTls;

/// Creates one [`RaftNetwork`] per target voter.
///
/// The peers come from the committed membership, never from a business name lookup: a
/// cluster forms without the directory being available.
#[derive(Clone, Debug)]
pub(crate) struct RaftNetworkFactory {
    http: HttpClient,
}

impl RaftNetworkFactory {
    /// A factory that presents the identity of `tls` and trusts the voters it lists.
    ///
    /// No connection to a voter takes longer than `idle` to make. How long a request
    /// waits for its answer is each request's own: a call gives its own limit, and no
    /// limit is set here that a streaming one would have to live with.
    pub(crate) fn new(tls: &PinnedTls, idle: Duration) -> Result<Self, NetworkError> {
        let config = tls.client_config()?;
        let http = HttpClient::builder()
            .use_preconfigured_tls(config)
            .connect_timeout(idle)
            .no_proxy()
            // A voter answers itself: where a redirect would lead is no voter.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| NetworkError::HttpClient(error.to_string()))?;
        Ok(Self { http })
    }
}

impl openraft::network::RaftNetworkFactory<TypeConfig> for RaftNetworkFactory {
    type Network = RaftNetwork;

    async fn new_client(&mut self, _target: NodeId, node: &Peer) -> Self::Network {
        RaftNetwork {
            raft_base: format!("https://{}", node.raft_addr),
            http: self.http.clone(),
        }
    }
}
