//! Registering as a test needs it most of the time.

use rgproc::id::BootId;
use rgproc::registration::Registration;
use rgproc::resource::Claim;
use rgproc::resource::Offer;
use rgproc::resource::ResourceName;

use crate::support::Cluster;
use crate::support::Who;

/// Claim an exclusive name as `who` and report it ready, with no endpoint.
pub(crate) async fn register_ready(
    cluster: &Cluster,
    who: Who,
    name: &ResourceName,
) -> Registration {
    let registration = cluster
        .client(who)
        .register(BootId::mint(), [Claim::exclusive(name)])
        .await
        .expect("the name is claimed");
    registration
        .ready([Offer::resource(name)])
        .await
        .expect("the name is reported ready");
    registration
}
