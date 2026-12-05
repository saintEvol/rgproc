//! The two example processes against a live directory. The service holds its name
//! from one peer and publishes its actors behind it; the caller looks the name up from
//! another peer and another process start, and asks the actor directly, under the one
//! message contract both are built from.

use std::time::Duration;

use rgproc::id::Target;
use rgproc::server::state_machine::Located;
use serde_json::Value;
use serde_json::json;

use crate::support::CallerProcess;
use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Pair;
use crate::support::ServiceProcess;
use crate::support::Who;
use crate::support::await_condition;
use crate::support::free_port;

/// The slot the service publishes its gateway in.
const RPC: &str = "rpc";
/// The slot the service publishes the manager of the gateway in.
const CONTROL: &str = "control";

/// The lease window of the cluster the example processes register with.
const WINDOW: Duration = Duration::from_secs(10);

/// A cluster, the files of both example processes, and the service process.
async fn serving() -> (Cluster, Pair, ServiceProcess) {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let pair = Pair::prepare(&cluster);
    let service = ServiceProcess::start(&pair).await;
    (cluster, pair, service)
}

/// The service as the directory holds it, once it published its gateway and its manager.
async fn published(cluster: &Cluster, pair: &Pair) -> Located {
    let observer = cluster.client(Who::Observer);
    await_condition(
        "the service publishes its gateway and its manager",
        Duration::from_secs(10),
        || async {
            matches!(
                observer.whereis(&pair.resource).await,
                Ok(Some(member)) if member.endpoints.len() == 2
            )
        },
    )
    .await;
    observer
        .whereis(&pair.resource)
        .await
        .expect("the lookup is answered")
        .expect("the service is ready")
}

/// The activation a member holds in `slot`.
fn endpoint(member: &Located, slot: &str) -> Target {
    member
        .endpoints
        .iter()
        .find(|endpoint| endpoint.slot.as_str() == slot)
        .unwrap_or_else(|| panic!("the member holds the {slot} slot: {:?}", member.endpoints))
        .target
}

/// Read that the manager published `target`.
async fn activated(service: &mut ServiceProcess, target: Target) {
    assert_eq!(
        service.next().await,
        json!({"event": "activated", "target": target}),
        "the manager reports the activation it published"
    );
}

/// Run the caller and return the outcome of the call it made.
async fn called(pair: &Pair, arguments: &[&str]) -> Value {
    let report = CallerProcess::run(pair, arguments).await;
    assert_eq!(
        report["result"], "called",
        "the caller calls the service: {report}"
    );
    report["outcome"].clone()
}

/// Call the service with `text`, and return how the call ended.
async fn call(pair: &Pair, text: &str) -> Value {
    called(pair, &["--call", text]).await
}

/// Call the service with `text`, naming the activation `target` instead of the one the
/// lookup returned.
async fn call_target(pair: &Pair, text: &str, target: Target) -> Value {
    called(
        pair,
        &["--call", text, "--target", &target.endpoint.to_string()],
    )
    .await
}

/// Run the caller and return what the manager of the service answered.
async fn controlled(pair: &Pair, arguments: &[&str]) -> Value {
    let report = CallerProcess::run(pair, arguments).await;
    assert_eq!(
        report["result"], "controlled",
        "the manager answers the request: {report}"
    );
    report["reply"].clone()
}

/// Assert that a call was admitted and finished with `output`.
fn done(outcome: &Value, output: &str) {
    assert_eq!(
        outcome["reply"],
        json!({"done": {"request_id": outcome["request_id"], "output": output}}),
        "the call is admitted and finishes: {outcome}"
    );
    assert_eq!(outcome["lost"], Value::Null);
    assert_eq!(
        outcome["afterwards"],
        json!({"answered": {"done": {"output": output}}})
    );
}

/// Assert that a call was refused before any side effect: the handler said no, and
/// nothing remembers its id.
fn without_effect(outcome: &Value) {
    assert!(
        outcome["reply"]["refused"].is_object(),
        "the handler refuses the call: {outcome}"
    );
    assert_eq!(
        outcome["afterwards"],
        json!({"answered": "unknown"}),
        "nothing remembers the refused call: {outcome}"
    );
}

#[tokio::test]
async fn the_caller_reaches_the_service_from_another_peer_and_another_boot_and_asks_it_directly() {
    let (cluster, pair, mut service) = serving().await;
    let member = published(&cluster, &pair).await;

    // The name is held by the start of the service process. Its gateway and its
    // manager are published as two endpoints of it.
    assert_eq!(service.start["boot"], json!(member.boot));
    assert_eq!(service.start["session"], json!(member.session));
    let gateway = endpoint(&member, RPC);
    assert_eq!(gateway.boot, member.boot);
    assert_ne!(endpoint(&member, CONTROL), gateway);
    activated(&mut service, gateway).await;

    // The caller is another process: another peer and another process start.
    let outcome = call(&pair, "hello").await;
    let report = CallerProcess::run(&pair, &["--call", "hello"]).await;
    assert_ne!(report["caller"]["peer"], service.start["peer"]);
    assert_ne!(report["caller"]["boot"], json!(member.boot));

    // The ask went to the actor directly, over Kameo, and its handler answered.
    done(&outcome, "hello");

    // Another start of the caller process is another boot under the same peer key, and
    // the service still knows the first call by its id.
    let id = outcome["request_id"].as_str().expect("a call has an id");
    let again = CallerProcess::run(&pair, &["--query", id]).await;
    assert_eq!(again["result"], "queried", "{again}");
    assert_eq!(again["caller"]["peer"], report["caller"]["peer"]);
    assert_ne!(again["caller"]["boot"], report["caller"]["boot"]);
    assert_eq!(again["reply"], json!({"done": {"output": "hello"}}));
}

#[tokio::test]
async fn replacing_only_the_gateway_keeps_the_grant_and_leaves_the_old_target_without_effect() {
    let (cluster, pair, mut service) = serving().await;
    let before = published(&cluster, &pair).await;
    let old = endpoint(&before, RPC);
    activated(&mut service, old).await;

    // The manager answers once the replacement is published, and names it.
    let reply = controlled(&pair, &["--replace-gateway"]).await;
    let new: Target = serde_json::from_value(reply["published"].clone())
        .expect("an activation is published when the manager answers");
    assert_ne!(new, old);
    assert_eq!(new.boot, old.boot);
    assert_eq!(reply["late_exits_refused"], 0);

    // The manager went one thing at a time: it published the new activation, and then
    // refused the exit of the old one, which arrived once its endpoint was gone.
    activated(&mut service, new).await;
    assert_eq!(
        service.next().await,
        json!({"event": "late_exit_refused", "endpoint": old.endpoint})
    );

    // The directory holds the new activation under the same grant. The manager, which
    // was not replaced, is as it was.
    let after = published(&cluster, &pair).await;
    assert_eq!(after.fence, before.fence);
    assert_eq!(after.boot, before.boot);
    assert_eq!(endpoint(&after, RPC), new);
    assert_eq!(endpoint(&after, CONTROL), endpoint(&before, CONTROL));

    // The new target is callable.
    done(&call(&pair, "again").await, "again");

    // The old target produces no business effect.
    without_effect(&call_target(&pair, "stale", old).await);

    // A late report of the old exit cannot withdraw the new endpoint either.
    let exited = old.endpoint.to_string();
    let late = controlled(&pair, &["--report-exit", &exited]).await;
    assert_eq!(
        late,
        json!({
            "published": new,
            "late_exits_refused": 2,
            "lookup": Value::Null,
        })
    );
    assert_eq!(endpoint(&published(&cluster, &pair).await, RPC), new);
}

#[tokio::test]
async fn a_crashed_gateway_comes_back_under_supervision_with_the_same_grant() {
    let (cluster, pair, mut service) = serving().await;
    let before = published(&cluster, &pair).await;
    let old = endpoint(&before, RPC);
    activated(&mut service, old).await;

    controlled(&pair, &["--crash-gateway"]).await;

    // The supervisor restarted the gateway: a new activation of the same process
    // start. The exit of the crashed instance and the start of the new one arrive in
    // either order, and both end with the directory holding the new one.
    let events = (service.next().await, service.next().await);
    let (new, exit) = match (&events.0, &events.1) {
        (line, other) | (other, line) if line["event"] == "activated" => (target_of(line), other),
        _ => panic!("the restarted gateway is published: {events:?}"),
    };
    assert_ne!(new, old);
    assert_eq!(new.boot, old.boot);
    assert_eq!(exit["endpoint"], json!(old.endpoint));
    assert!(
        exit["event"] == "withdrawn" || exit["event"] == "late_exit_refused",
        "the exit of the crashed instance is reported: {exit}"
    );

    let after = published(&cluster, &pair).await;
    assert_eq!(after.fence, before.fence);
    assert_eq!(endpoint(&after, RPC), new);

    // The new target is callable, and the old one has no effect.
    done(&call(&pair, "after the crash").await, "after the crash");
    without_effect(&call_target(&pair, "stale", old).await);
}

#[tokio::test]
async fn a_restart_under_the_same_peer_key_is_a_new_boot_and_the_old_target_has_no_effect() {
    let (cluster, pair, mut service) = serving().await;
    let before = published(&cluster, &pair).await;
    let old = endpoint(&before, RPC);
    activated(&mut service, old).await;
    let first_start = service.start.clone();

    // The process stops as a deployment stops it, which releases the name at once.
    service.stop().await;
    let observer = cluster.client(Who::Observer);
    await_condition(
        "the stopped service releases the name",
        Duration::from_secs(5),
        || async { matches!(observer.whereis(&pair.resource).await, Ok(None)) },
    )
    .await;

    // It starts again from the same peer key: the same peer, another process start,
    // which is granted the name again, at a later position.
    let mut service = ServiceProcess::start(&pair).await;
    assert_eq!(service.start["peer"], first_start["peer"]);
    assert_ne!(service.start["boot"], first_start["boot"]);
    assert_ne!(service.start["session"], first_start["session"]);
    let after = published(&cluster, &pair).await;
    assert_eq!(json!(after.boot), service.start["boot"]);
    assert!(after.fence.index > before.fence.index);
    let new = endpoint(&after, RPC);
    assert_ne!(new, old);
    activated(&mut service, new).await;

    // The new target is callable. The old one has no effect.
    done(&call(&pair, "after the restart").await, "after the restart");
    without_effect(&call_target(&pair, "stale", old).await);
}

#[tokio::test]
async fn a_wrong_actor_type_an_unreachable_peer_and_a_lost_reply_are_told_apart() {
    let (cluster, pair, _service) = serving().await;
    published(&cluster, &pair).await;

    // The slot holds an actor of another type than the caller asks for. The failure
    // names both types, and nothing was called.
    let wrong_type = CallerProcess::run(&pair, &["--other-type"]).await;
    let mismatch = wrong_type["error"].clone();
    assert_eq!(wrong_type["result"], "failed", "{wrong_type}");
    assert_eq!(mismatch["kind"], "actor_type_mismatch");
    let message = mismatch["message"].as_str().expect("a message");
    assert!(
        message.contains("rgproc.example.service") && message.contains("rgproc.example.other"),
        "{mismatch}"
    );

    // A trusted peer at an address nobody listens on. The failure is one of dialling.
    let closed = format!("/ip4/127.0.0.1/tcp/{}", free_port());
    let not_dialled = CallerProcess::run(&pair, &["--dead-address", &closed]).await;
    let dial = not_dialled["error"].clone();
    assert_eq!(not_dialled["result"], "failed", "{not_dialled}");
    assert_eq!(dial["kind"], "dial");
    assert_ne!(dial, mismatch);

    // A call that was sent, whose reply did not arrive in time. What became of it is
    // what the request id answers: the handler ran it.
    let outcome = called(
        &pair,
        &["--record-then-wait", "2000", "--reply-timeout-ms", "300"],
    )
    .await;
    assert_eq!(outcome["reply"], Value::Null);
    assert_eq!(outcome["lost"], "timeout");
    assert_eq!(
        outcome["afterwards"],
        json!({"answered": {"done": {"output": "recorded and waited 2000 ms"}}})
    );

    // Another start of the caller asks about the same call, and hears the same.
    let id = outcome["request_id"].as_str().expect("a call has an id");
    let again = CallerProcess::run(&pair, &["--query", id]).await;
    assert_eq!(again["result"], "queried", "{again}");
    assert_eq!(
        again["reply"],
        json!({"done": {"output": "recorded and waited 2000 ms"}})
    );
}

/// A reply that takes longer than the request timeout of the swarm is lost for the
/// caller, however long it agreed to wait: the wire gave up on the request before
/// the handler answered. With a request timeout that covers the wait, the same call
/// is answered.
#[tokio::test]
async fn a_request_is_cut_off_at_the_request_timeout_of_the_swarm_whatever_the_caller_waits() {
    let (cluster, pair, _service) = serving().await;
    published(&cluster, &pair).await;

    // The caller agrees to wait six seconds for a reply the service has after 1500
    // milliseconds. The wire of the caller gives up on the request after half a
    // second: the reply is lost, and the handler ran the call all the same.
    let cut = called(
        &pair,
        &[
            "--record-then-wait",
            "1500",
            "--reply-timeout-ms",
            "6000",
            "--request-timeout-ms",
            "500",
        ],
    )
    .await;
    assert_eq!(cut["reply"], Value::Null, "{cut}");
    assert_eq!(cut["lost"], "network timeout", "{cut}");

    // The handler ran the call all the same. The caller that was cut off could not ask
    // about it either, as it gives up after half a second on that too; another start of
    // the caller, with the usual time, hears that the call finished.
    let id = cut["request_id"].as_str().expect("a call has an id");
    let again = CallerProcess::run(&pair, &["--query", id]).await;
    assert_eq!(again["result"], "queried", "{again}");
    assert_eq!(
        again["reply"],
        json!({"done": {"output": "recorded and waited 1500 ms"}})
    );

    // The same call, with a request timeout that covers the wait.
    done(
        &called(
            &pair,
            &[
                "--record-then-wait",
                "1500",
                "--reply-timeout-ms",
                "6000",
                "--request-timeout-ms",
                "6000",
            ],
        )
        .await,
        "recorded and waited 1500 ms",
    );
}

/// The activation an event of the manager names.
fn target_of(line: &Value) -> Target {
    serde_json::from_value(line["target"].clone()).expect("the event names a target")
}
