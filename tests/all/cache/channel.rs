//! The data channel of a host: who is answered before anything of a request is read,
//! and where a host may serve at all.

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use futures::StreamExt;
use rgproc::cache::Allowed;
use rgproc::cache::AttachError;
use rgproc::cache::DatasetCache;
use rgproc::cache::DatasetId;
use rgproc::cache::DatasetSpec;
use rgproc::cache::Encoding;
use rgproc::cache::MemorySource;
use rgproc::cache::Source;
use rgproc::id::Principal;
use rgproc::resource::ResourceName;

use crate::support::CacheProcess;
use crate::support::Processes;
use crate::support::Way;
use crate::support::Who;
use crate::support::await_condition;

/// How much the host keeps for the dataset.
const CAPACITY: usize = 1 << 20;

/// How long the directory gets to say what is published.
const SOON: Duration = Duration::from_secs(10);

/// A replicated dataset every process may read, and only `writers` may change.
fn spec(dataset: &DatasetId, writers: &[Who]) -> DatasetSpec {
    let principal = |who: &Who| Principal::parse(who.name()).expect("the names are valid");
    DatasetSpec::replicated(
        dataset.clone(),
        Encoding::parse("text").unwrap(),
        CAPACITY,
        Allowed {
            readers: Who::all().iter().map(principal).collect(),
            writers: writers.iter().map(principal).collect(),
        },
    )
}

/// The process holds the name of the dataset, and hosts it through a source in memory.
/// Both are given back: a host that the test does not hold lets go of the name.
async fn hosting(processes: &Processes, dataset: &DatasetId) -> (CacheProcess, DatasetCache) {
    let host = processes
        .process(Who::Admin, std::slice::from_ref(&dataset.source_name()))
        .await;
    let at_host = host
        .runtime
        .attach(
            spec(dataset, &[Who::Admin]),
            Some(Source::Memory(Arc::new(MemorySource::new()))),
        )
        .await
        .expect("the dataset is hosted");
    at_host
        .wait_ready(Instant::now() + Duration::from_secs(10))
        .await
        .expect("the host has its view");
    // The name is seen ready, with the data service in it, from the outside.
    await_condition("the data service is published", SOON, || async {
        processes
            .directory
            .client(Who::Observer)
            .whereis(&dataset.source_name())
            .await
            .is_ok_and(|member| {
                member.is_some_and(|member| {
                    member
                        .endpoints
                        .iter()
                        .any(|endpoint| endpoint.slot.as_str() == "data")
                })
            })
    })
    .await;
    (host, at_host)
}

/// Send the head of a change to the data service of the holder of `name`, as `who`,
/// and one byte of its body. Nothing of the rest of the body follows.
///
/// A client that asks the directory anew may reach a voter that did not hear of the name
/// yet: the holder is asked for until the directory says it.
async fn change_without_body(
    processes: &Processes,
    who: Who,
    name: &ResourceName,
) -> reqwest::Response {
    let deadline = Instant::now() + SOON;
    let member = loop {
        let held = processes.directory.client(who).whereis(name).await;
        if let Ok(Some(member)) = held {
            break member;
        }
        assert!(Instant::now() < deadline, "the name has a ready holder");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let endpoint = member
        .endpoints
        .iter()
        .find(|endpoint| endpoint.slot.as_str() == "data")
        .expect("the holder publishes its data service");
    let address: serde_json::Value =
        serde_json::from_str(endpoint.description.address.as_str()).unwrap();
    let service = address["service"].as_str().unwrap();
    let tls = processes.directory.principals().channel(who);
    let http = reqwest::Client::builder()
        .use_preconfigured_tls(tls.client_config().unwrap())
        .no_proxy()
        .build()
        .unwrap();
    // One byte is sent, so that the head of the request is. Then nothing follows.
    let body =
        futures::stream::once(async { Ok::<Bytes, std::io::Error>(Bytes::from_static(&[0x81])) })
            .chain(futures::stream::pending());
    http.post(format!("https://{service}/v1/data/write"))
        .header(reqwest::header::CONTENT_TYPE, "application/msgpack")
        .body(reqwest::Body::wrap_stream(body))
        .send()
        .await
        .expect("the request is sent")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_that_may_not_change_the_dataset_has_no_change_read() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let name = dataset.source_name();
    let (_host, _at_host) = hosting(&processes, &dataset).await;

    // A caller that may read the dataset, and not change it, sends the head of a
    // change. Who may do what is known before anything of the change is: the host
    // answers at once, and does not read a body of sixteen megabytes for a caller
    // that may not send one.
    let answered = tokio::time::timeout(
        Duration::from_secs(5),
        change_without_body(&processes, Who::Observer, &name),
    )
    .await;
    let response =
        answered.expect("the host does not wait for the body of a change it may not take");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let body = response.bytes().await.unwrap();
    assert!(
        body.windows(b"not_permitted".len())
            .any(|said| said == b"not_permitted"),
        "the host said: {:?}",
        String::from_utf8_lossy(&body)
    );

    // One that may change has its change waited for: nothing of it is known before
    // its body is read.
    let waited = tokio::time::timeout(
        Duration::from_secs(2),
        change_without_body(&processes, Who::Admin, &name),
    )
    .await;
    assert!(
        waited.is_err(),
        "the host waits for the body of a change it may take"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_data_service_that_listens_on_every_interface_is_not_published() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    // The address is published for the other processes to connect to. One that stands
    // for every interface names none they can connect to.
    let host = processes
        .launch(
            Who::Admin,
            std::slice::from_ref(&dataset.source_name()),
            Way {
                seeds: processes.any_way().seeds,
                listen: "0.0.0.0:0".to_owned(),
            },
        )
        .await;
    let refused = host
        .runtime
        .attach(
            spec(&dataset, &[Who::Admin]),
            Some(Source::Memory(Arc::new(MemorySource::new()))),
        )
        .await
        .expect_err("hosting on an address that names every interface is refused");
    let AttachError::Invalid(refused) = refused else {
        panic!("it is refused as an invalid specification: {refused}")
    };
    assert_eq!(refused.kind(), "listen address");
    // Nothing of the dataset is left hosted.
    assert!(host.runtime.is_empty());
}
