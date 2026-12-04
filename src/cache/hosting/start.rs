//! Serving a dataset from this process, and publishing where it is served.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

use crate::cache::AttachError;
use crate::cache::DatasetId;
use crate::cache::Encoding;
use crate::cache::channel::DATA_PROTOCOL;
use crate::cache::channel::DATA_SLOT;
use crate::cache::channel::DataAddress;
use crate::cache::channel::DataService;
use crate::cache::channel::Placement;
use crate::cache::cluster::Cluster;
use crate::cache::dataset::Dataset;
use crate::cache::hosted::Hosted;
use crate::cache::hosting::HostingPermit;
use crate::cache::hosting::published::Published;
use crate::cache::traffic_counters::TrafficCounters;
use crate::endpoint::EndpointAddress;
use crate::endpoint::EndpointDescription;
use crate::endpoint::EndpointProtocol;
use crate::endpoint::EndpointSlot;
use crate::endpoint::EndpointSpec;
use crate::id::EndpointId;
use crate::id::Principal;
use crate::id::Target;
use crate::registration::NotHeld;
use crate::resource::GrantFence;
use crate::resource::ResourceName;
use crate::tls::CertFingerprint;
use crate::validation_error::ValidationError;

/// Serve `placement` of a dataset from what commits its changes at `dataset`, and
/// publish the data service in the `data` slot of every name in `names`, which the
/// process holds.
pub(crate) async fn start(
    dataset: &Arc<Dataset>,
    placement: Placement,
    names: &[ResourceName],
    cluster: &Cluster,
) -> Result<Hosted, AttachError> {
    let Some(first) = names.first() else {
        return Err(AttachError::NothingToHost);
    };
    let registration = cluster.holding(first)?;
    let permit = HostingPermit::acquire(
        cluster.directory().cluster(),
        registration.session(),
        &dataset.spec().dataset,
    )
    .ok_or_else(|| AttachError::AlreadyAttached(dataset.spec().dataset.clone()))?;
    // The process holds every name the endpoint is published under.
    let fences = names
        .iter()
        .map(|name| Ok(registration.grant(name)?.clone()))
        .collect::<Result<Vec<GrantFence>, NotHeld>>()
        .map_err(|_| AttachError::NothingToHost)?;

    let listener = TcpListener::bind(cluster.listen_address())
        .await
        .map_err(|error| AttachError::Channel(error.to_string()))?;
    let service = listener
        .local_addr()
        .map_err(|error| AttachError::Channel(error.to_string()))?;
    // Where the data service listens is published for the other processes to reach it.
    // An address that stands for every interface names none they can connect to.
    if service.ip().is_unspecified() {
        return Err(AttachError::Invalid(ValidationError::new(
            "listen address",
            format!("is {service}, which names no one interface the other processes reach"),
        )));
    }
    let target = Target::new(registration.boot(), EndpointId::mint());
    let received = Arc::<TrafficCounters>::default();
    let principals: BTreeMap<CertFingerprint, Principal> =
        cluster.principals().iter().cloned().collect();
    let data_service = Arc::new(DataService::new(
        dataset.spec().dataset.clone(),
        placement.clone(),
        dataset.committer(),
        target,
        fences,
        registration.ownership(),
        dataset.spec().allowed.clone(),
        principals,
        Arc::downgrade(dataset),
        Arc::clone(&received),
    ));
    let tls = TlsAcceptor::from(Arc::new(
        cluster
            .tls()
            .server_config()
            .map_err(|error| AttachError::Channel(error.to_string()))?,
    ));
    let endpoint = endpoint(
        &dataset.spec().dataset,
        &dataset.spec().encoding,
        placement.clone(),
        service,
        target,
    )?;
    tracing::info!(%target, %service, "the data service of a host is listening");
    let (stop, stopped) = watch::channel(false);
    let published = Published::new(registration.clone(), names.to_vec(), endpoint);
    let serving = tokio::spawn({
        let published = published.clone();
        let stop = stop.clone();
        async move {
            let result = data_service.serve(listener, tls, stopped).await;
            stop.send_replace(true);
            published.withdraw().await;
            result
        }
    });
    // The guard also covers cancellation while the directory's answer is in flight.
    let hosted = Hosted::new(
        placement,
        stop,
        serving,
        received,
        published.clone(),
        permit,
    );
    published
        .publish(cluster.directory(), &dataset.spec().dataset)
        .await?;
    if hosted.stopped() {
        return Err(AttachError::Channel(
            "the listener stopped during publication".to_owned(),
        ));
    }
    Ok(hosted)
}

/// The endpoint the directory holds for the data service.
fn endpoint(
    dataset: &DatasetId,
    encoding: &Encoding,
    placement: Placement,
    service: SocketAddr,
    target: Target,
) -> Result<EndpointSpec, AttachError> {
    let address = DataAddress {
        dataset: dataset.clone(),
        encoding: encoding.clone(),
        placement,
        service: service.to_string(),
    };
    let text = address
        .text()
        .map_err(|error| AttachError::Channel(error.to_string()))?;
    let protocol = EndpointProtocol::parse(DATA_PROTOCOL).expect("the protocol name is valid");
    let address = EndpointAddress::parse(&text).map_err(AttachError::Invalid)?;
    Ok(EndpointSpec::new(
        EndpointSlot::parse(DATA_SLOT).expect("the slot name is valid"),
        target,
        EndpointDescription::new(protocol, address),
    ))
}
