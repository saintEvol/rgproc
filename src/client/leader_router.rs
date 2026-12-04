use std::sync::Mutex;
use std::sync::PoisonError;

use crate::client::route::Route;
use crate::host_port::is_host_port;
use crate::protocol::LeaderHint;

/// Chooses the node for the next attempt: the leader a node named, or the next seed.
///
/// A request follows a leader hint when a node gives one, and moves to another seed
/// when the attempt failed or no leader is known.
#[derive(Debug)]
pub(crate) struct LeaderRouter {
    seeds: Vec<String>,
    route: Mutex<Route>,
}

impl LeaderRouter {
    pub(crate) fn new(seeds: Vec<String>) -> Self {
        Self {
            seeds,
            route: Mutex::new(Route::default()),
        }
    }

    /// How many seeds the router can fall back to.
    pub(crate) fn seed_count(&self) -> usize {
        self.seeds.len()
    }

    /// The address to send the next request to.
    pub(crate) fn target(&self) -> String {
        self.next_hop().0
    }

    /// The address to send the next request to, and whether it is a leader a node named
    /// rather than a seed. Both are read at once: the route may change under the caller.
    pub(crate) fn next_hop(&self) -> (String, bool) {
        let route = self.lock();
        match &route.leader {
            Some(leader) => (leader.client_addr.clone(), true),
            None => (self.seeds[route.cursor % self.seeds.len()].clone(), false),
        }
    }

    /// Send later requests to the leader a node named, or to another seed when it names
    /// none.
    ///
    /// A hint is an address a node hands out, and it goes into a URL as it is. One that
    /// is not a bare `host:port` names no node: it is no hint, and the next seed is asked.
    pub(crate) fn follow(&self, leader: Option<LeaderHint>) {
        let mut route = self.lock();
        match leader {
            Some(leader) if is_host_port(&leader.client_addr) => route.leader = Some(leader),
            Some(malformed) => {
                tracing::debug!(
                    target: "rgproc::client",
                    address = %malformed.client_addr,
                    "a node named a leader by an address that names no node"
                );
                self.rotate_locked(&mut route);
            }
            None => self.rotate_locked(&mut route),
        }
    }

    /// Send later requests to another seed: the current target did not work out.
    pub(crate) fn rotate(&self) {
        let mut route = self.lock();
        self.rotate_locked(&mut route);
    }

    fn rotate_locked(&self, route: &mut Route) {
        route.leader = None;
        route.cursor = (route.cursor + 1) % self.seeds.len();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Route> {
        // A panic of a caller that held the lock leaves plain data behind.
        self.route.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use crate::client::LeaderRouter;
    use crate::id::NodeId;
    use crate::protocol::LeaderHint;

    fn hint(address: &str) -> LeaderHint {
        LeaderHint {
            node_id: NodeId::new(7),
            client_addr: address.to_owned(),
        }
    }

    #[test]
    fn a_leader_is_followed_only_by_an_address_that_names_a_node() {
        let router = LeaderRouter::new(vec!["one:1".into(), "two:2".into()]);

        // A hint that names a node takes precedence over the seeds.
        router.follow(Some(hint("leader:3")));
        assert_eq!(router.target(), "leader:3");

        // One that would put anything but a host and a port into the request is no hint:
        // the next seed is asked, and nothing of it is kept.
        router.follow(Some(hint("leader:3/elsewhere")));
        assert_eq!(router.target(), "two:2");
        router.follow(Some(hint("leader:3")));
        assert_eq!(router.target(), "leader:3");
        router.follow(Some(hint("leader:3?x")));
        assert_eq!(router.target(), "one:1");
    }
}
