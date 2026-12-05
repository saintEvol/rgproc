//! The binding of a session to the key of its process start, as clients see it: what a
//! lookup says of the holder, and what another process of the same certificate cannot
//! do to the session.

use std::time::Duration;

use rgproc::holder::ActivationProof;
use rgproc::holder::ActivationRefused;
use rgproc::holder::BootKey;
use rgproc::holder::HolderChallenge;
use rgproc::holder::HolderProof;
use rgproc::holder::verify_activation;
use rgproc::id::BootId;
use rgproc::id::Principal;
use rgproc::resource::GrantFence;
use rgproc::resource::Offer;
use rgproc::server::state_machine::MemberPhase;

use crate::support::Cluster;
use crate::support::Mode;
use crate::support::Who;
use crate::support::name;
use crate::support::register_ready;

const WINDOW: Duration = Duration::from_secs(5);

fn writer() -> Principal {
    Principal::parse("writer").unwrap()
}

/// Send `body` to the first voter that does not forward the request, with no SDK in
/// between, and give the reply of the node. The paths are the ones of the protocol.
async fn posted(
    cluster: &Cluster,
    who: Who,
    path: &str,
    body: serde_json::Value,
) -> serde_json::Value {
    let tls = cluster.principals().tls(who, &cluster.node_trust);
    let http = reqwest::Client::builder()
        .use_preconfigured_tls(tls.client_config().expect("the identity is configured"))
        .no_proxy()
        .build()
        .expect("the client is built");
    for voter in &cluster.voters {
        let reply = http
            .post(format!("https://{}{path}", voter.client_addr()))
            .json(&body)
            .send()
            .await
            .expect("the voter answers");
        let reply: serde_json::Value = reply.json().await.expect("the reply is JSON");
        if reply["outcome"] != "forward" {
            return reply;
        }
    }
    panic!("no voter took the request");
}

#[tokio::test]
async fn a_lookup_returns_the_principal_and_the_key_the_session_is_bound_to() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;

    // An exclusive lookup names the principal, the start, the session and the key.
    let found = cluster
        .client(Who::Observer)
        .whereis(&archive)
        .await
        .unwrap()
        .expect("the holder is ready");
    assert_eq!(found.principal, writer());
    assert_eq!(found.session, holder.session());
    assert_eq!(found.boot, holder.boot());
    assert_eq!(found.holder, Some(holder.holder_key()));
    assert_eq!(found.phase, MemberPhase::Ready);

    // So does an inspection.
    let view = cluster
        .client(Who::Observer)
        .inspect_name(&archive)
        .await
        .unwrap();
    let member = &view.view.names[0].members[0];
    assert_eq!(member.principal, writer());
    assert_eq!(member.holder, Some(holder.holder_key()));
}

#[tokio::test]
async fn another_process_of_the_same_certificate_cannot_bind_renew_command_or_close_the_session() {
    let cluster = Cluster::start(3, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let boot = holder.boot();
    let session = holder.session();
    let impostor = BootKey::generate();
    let refused = |rejection: &str| serde_json::json!({ "rejected": rejection });

    // The process knows the start id, and offers a key of its own for the session: the
    // binding is made once, and stays.
    let opened = posted(
        &cluster,
        Who::Writer,
        "/v1/sessions",
        serde_json::json!({
            "cluster": cluster.id,
            "boot": boot,
            "holder": impostor.public(),
        }),
    )
    .await;
    assert_eq!(opened["outcome"], "answered");
    assert_eq!(opened["value"], refused("holder_mismatch"));

    // An Open that names no key at all is refused before anything enters the log.
    let keyless = posted(
        &cluster,
        Who::Writer,
        "/v1/sessions",
        serde_json::json!({ "cluster": cluster.id, "boot": BootId::mint() }),
    )
    .await;
    assert_eq!(keyless["outcome"], "refused");
    assert_eq!(keyless["reason"], "malformed");

    // A renew and a close without a proof: both refused for good, in the log.
    let renewed = posted(
        &cluster,
        Who::Writer,
        "/v1/session-commands",
        serde_json::json!({
            "kind": "renew",
            "cluster": cluster.id,
            "session": session,
            "round": 1,
        }),
    )
    .await;
    assert_eq!(renewed["outcome"], "answered");
    assert_eq!(renewed["value"], refused("proof_invalid"));
    let closed = posted(
        &cluster,
        Who::Writer,
        "/v1/session-commands",
        serde_json::json!({
            "kind": "command",
            "cluster": cluster.id,
            "session": session,
            "seq": 3,
            "body": "close",
        }),
    )
    .await;
    assert_eq!(closed["outcome"], "answered");
    assert_eq!(closed["value"], refused("proof_invalid"));

    // The session is as it was: the holder is routed, and bound to its own key.
    let observer = cluster.client(Who::Observer);
    let found = observer.whereis(&archive).await.unwrap().unwrap();
    assert_eq!(found.session, session);
    assert_eq!(found.holder, Some(holder.holder_key()));

    // The number the other process asked under is free: the holder sends under it.
    holder.suspend([archive.clone()]).await.unwrap();
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
    holder.ready([Offer::resource(&archive)]).await.unwrap();
    assert!(observer.whereis(&archive).await.unwrap().is_some());
    holder.close().await.unwrap();
    assert_eq!(observer.whereis(&archive).await.unwrap(), None);
}

#[tokio::test]
async fn an_activation_proof_is_checked_against_a_confirmed_view_of_the_holder() {
    let cluster = Cluster::start(1, WINDOW, Mode::Embedded).await;
    let archive = name("example.archive.writer");
    let holder = register_ready(&cluster, Who::Writer, &archive).await;
    let data = Principal::parse("data").unwrap();

    // The resource reads the holder, confirmed, and gives the holder a challenge for
    // the grant over the authenticated connection.
    let view = cluster
        .client(Who::Observer)
        .whereis_with_revision(&archive)
        .await
        .unwrap();
    let fence = view.value.as_ref().unwrap().fence.clone();
    let challenge = HolderChallenge::mint(data.clone(), fence.clone());
    let proof = holder.prove_activation(&challenge).unwrap();

    // The proof shows the holder the view names, called for by its own principal.
    verify_activation(&view, &challenge, &proof, &writer()).unwrap();

    // Sent again for another activation: it answers a challenge that is no longer
    // outstanding.
    let next = HolderChallenge::mint(data.clone(), fence.clone());
    assert_eq!(
        verify_activation(&view, &next, &proof, &writer()),
        Err(ActivationRefused::AnotherChallenge)
    );

    // Another legitimate principal presenting it.
    assert_eq!(
        verify_activation(&view, &challenge, &proof, &data),
        Err(ActivationRefused::AnotherPrincipal)
    );

    // An earlier start of the same deployment: the proof speaks of another session or
    // start than the view does.
    let mut old = proof.clone();
    old.boot = BootId::mint();
    assert_eq!(
        verify_activation(&view, &challenge, &old, &writer()),
        Err(ActivationRefused::AnotherBoot)
    );

    // A stale view: the challenge is for a grant the view does not name.
    let other_grant = HolderChallenge::mint(
        data.clone(),
        GrantFence::new(cluster.id, archive.clone(), fence.index + 1),
    );
    let mut stale = proof.clone();
    stale.challenge = other_grant.clone();
    assert_eq!(
        verify_activation(&view, &other_grant, &stale, &writer()),
        Err(ActivationRefused::StaleView)
    );
    let mut nobody = view.clone();
    nobody.value = None;
    assert_eq!(
        verify_activation(&nobody, &challenge, &proof, &writer()),
        Err(ActivationRefused::StaleView)
    );

    // A holder that is draining, and a session the directory holds no key for.
    let mut draining = view.clone();
    draining.value.as_mut().unwrap().phase = MemberPhase::Draining;
    assert_eq!(
        verify_activation(&draining, &challenge, &proof, &writer()),
        Err(ActivationRefused::Draining)
    );
    let mut unbound = view.clone();
    unbound.value.as_mut().unwrap().holder = None;
    assert_eq!(
        verify_activation(&unbound, &challenge, &proof, &writer()),
        Err(ActivationRefused::Unbound)
    );

    // A proof another key made.
    let mut bytes = *proof.proof.as_bytes();
    bytes[0] ^= 1;
    let forged = ActivationProof {
        challenge: challenge.clone(),
        session: proof.session,
        boot: proof.boot,
        proof: HolderProof::from_bytes(bytes),
    };
    assert_eq!(
        verify_activation(&view, &challenge, &forged, &writer()),
        Err(ActivationRefused::InvalidSignature)
    );

    // The holder signs for a grant it holds only.
    let elsewhere = HolderChallenge::mint(
        data,
        GrantFence::new(cluster.id, name("example.trading"), fence.index),
    );
    assert_eq!(
        holder.prove_activation(&elsewhere),
        Err(rgproc::registration::NotHeld {
            name: name("example.trading")
        })
    );
}
