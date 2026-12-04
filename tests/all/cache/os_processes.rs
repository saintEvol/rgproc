//! The example processes, as independent OS processes on one machine.

use std::time::Duration;
use std::time::Instant;

use rgproc::cache::CacheMode;
use rgproc::cache::DatasetId;
use rgproc::cache::ShardCount;
use rgproc::cache::ShardId;
use rgproc::cache::ShardLayout;
use rgproc::resource::ResourceName;
use serde_json::Value;
use serde_json::json;

use crate::support::Node;
use crate::support::NodeFiles;
use crate::support::Processes;
use crate::support::ResidentWatch;
use crate::support::Who;
use crate::support::command;
use crate::support::report;

/// How much a process keeps for a dataset.
const CAPACITY: usize = 256 << 20;

/// How many keys the full replicas hold.
const KEYS: u64 = 100_000;

/// The bytes of every value of a full replica.
const VALUE_BYTES: usize = 100;

/// Ask where the view of a process is, and what it sent and received.
async fn status(node: &mut Node) -> Value {
    node.ask(command::status()).await["ok"].clone()
}

/// Ask for every key and value of the view of a process.
async fn dump(node: &mut Node) -> Value {
    node.ask(command::dump()).await["ok"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_dataset_of_one_os_process_is_not_seen_by_another() {
    let directory = tempfile::tempdir().unwrap();
    let files = NodeFiles::alone(directory.path());
    let dataset = DatasetId::new("example", "prices").unwrap();
    // Two processes from one configuration: what each holds is its own.
    let config = files.local(&dataset, 1 << 20);
    let mut a = Node::spawn(&config);
    let mut b = Node::spawn(&config);
    let serving_a = a.serving().await;
    let serving_b = b.serving().await;
    assert_ne!(serving_a["pid"], serving_b["pid"]);
    assert_ne!(serving_a["boot"], serving_b["boot"]);
    assert_eq!(serving_a["mode"], "local");

    // The first puts a key, changes it, and puts and removes another.
    let first = a.ask(command::put("k1", "v1")).await;
    assert_eq!(first["ok"]["commit"], "cache");
    let changed = a.ask(command::put("k1", "v2")).await;
    a.ask(command::put("k2", "kept briefly")).await;
    let removed = a.ask(command::delete("k2")).await;
    assert_ne!(first["ok"]["cursor"], changed["ok"]["cursor"]);
    assert_ne!(changed["ok"]["cursor"], removed["ok"]["cursor"]);

    // The second sees none of it: not the puts, not the change, not the removal.
    assert_eq!(report::text(&b.ask(command::get("k1")).await), None);
    assert_eq!(report::text(&b.ask(command::get("k2")).await), None);
    let held = dump(&mut b).await;
    assert_eq!(held["entries"], json!([]));
    // Its cursor is where a dataset that was never changed into is.
    assert!(held["cursor"].as_str().unwrap().ends_with("/0"));

    // The first sees its own.
    assert_eq!(report::text(&a.ask(command::get("k1")).await), Some("v2"));
    assert_eq!(report::text(&a.ask(command::get("k2")).await), None);

    // What the second puts stays in the second.
    b.ask(command::put("k1", "from b")).await;
    assert_eq!(
        report::text(&b.ask(command::get("k1")).await),
        Some("from b")
    );
    assert_eq!(report::text(&a.ask(command::get("k1")).await), Some("v2"));

    a.stop().await;
    b.stop().await;
}

/// Start a process that holds a full replica, and wait until it holds every key.
///
/// It gives the process, what it said when it was attached and when its view became
/// ready, and the most memory it occupied from the moment it started until then.
async fn replica(config: &std::path::Path) -> (Node, Value, Value, u64) {
    let mut node = Node::spawn(config);
    let memory = ResidentWatch::start(node.pid());
    let serving = node.serving().await;
    let ready = node.ask(command::wait_ready()).await;
    (node, serving, ready, memory.peak())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_os_processes_each_hold_every_key_and_value() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let directory = tempfile::tempdir().unwrap();
    let files = NodeFiles::with_cluster(directory.path(), &processes.directory);
    let source_name = dataset.source_name();
    let of_host = files.in_cluster(
        &processes.directory,
        Who::Admin,
        &dataset,
        CacheMode::Replicated,
        CAPACITY,
        None,
        std::slice::from_ref(&source_name),
        "127.0.0.1:0",
    );
    let of_replica = |who: &Who| {
        files.in_cluster(
            &processes.directory,
            *who,
            &dataset,
            CacheMode::Replicated,
            CAPACITY,
            None,
            &[],
            "127.0.0.1:0",
        )
    };

    // The process that holds the source name fills the dataset.
    let mut host = Node::spawn(&of_host);
    let serving_host = host.serving().await;
    assert_eq!(serving_host["mode"], "replicated");
    assert!(serving_host["session"].is_string());
    report::measure("process", serving_host.clone());
    // What a process of the dataset occupies before it holds anything.
    let empty = host.resident_bytes();
    // Its memory is watched from now on: filling the dataset and serving the loads of
    // the replicas are both part of what holding the dataset costs.
    let host_memory = ResidentWatch::start(host.pid());
    let loaded = host.ask(command::load(KEYS, VALUE_BYTES)).await;
    assert_eq!(loaded["ok"]["keys"], KEYS);
    let filled = report::cursor_of(&loaded).to_owned();
    let after_load = host.resident_bytes();

    // Two more processes join, one after the other. Each loads every key into its own
    // memory before its view is ready.
    let (mut second, serving_second, ready_second, peak_second) =
        replica(&of_replica(&Who::Observer)).await;
    let after_first_replica = host.resident_bytes();
    report::measure("process", serving_second.clone());
    let (mut third, serving_third, ready_third, peak_third) =
        replica(&of_replica(&Who::Worker)).await;
    let after_second_replica = host.resident_bytes();
    report::measure("process", serving_third.clone());
    for (serving, ready) in [
        (&serving_second, &ready_second),
        (&serving_third, &ready_third),
    ] {
        assert_eq!(serving["mode"], "replicated");
        assert!(serving["session"].is_null(), "a replica holds no name");
        assert_ne!(serving["boot"], serving_host["boot"]);
        assert_ne!(serving["pid"], serving_host["pid"]);
        assert_eq!(ready["ok"]["phase"], "ready");
        // How long loading every key took: from the moment the process was attached
        // to the moment its view became ready, both said by the process itself.
        let became_ready = ready["ok"]["ready_at_micros"]
            .as_u64()
            .expect("a ready view says when it became ready");
        report::measure(
            "catch_up",
            json!({
                "keys": KEYS,
                "value_bytes_each": VALUE_BYTES,
                "micros": became_ready - serving["at_micros"].as_u64().unwrap(),
                "attach_micros": serving["attach_micros"],
                "cursor": ready["ok"]["applied"],
            }),
        );
    }
    report::measure(
        "memory",
        json!({
            "keys": KEYS,
            "value_bytes_each": VALUE_BYTES,
            "decoded_bytes": status(&mut second).await["bytes"],
            "host": {
                "pid": host.pid(),
                "empty": empty,
                "peak": host_memory.peak(),
                "after_load": after_load,
                "after_first_replica_loaded": after_first_replica,
                "after_second_replica_loaded": after_second_replica,
            },
            "second": {"pid": second.pid(), "peak": peak_second, "ready": second.resident_bytes()},
            "third": {"pid": third.pid(), "peak": peak_third, "ready": third.resident_bytes()},
        }),
    );

    // Every process holds every key and value, at the cursor the dataset was filled to.
    let at_host = dump(&mut host).await;
    let at_second = dump(&mut second).await;
    let at_third = dump(&mut third).await;
    assert_eq!(at_host["entries"].as_array().unwrap().len(), KEYS as usize);
    assert_eq!(at_second["entries"], at_host["entries"]);
    assert_eq!(at_third["entries"], at_host["entries"]);
    for at in [&at_host, &at_second, &at_third] {
        assert_eq!(at["cursor"], filled.as_str());
    }

    // A change from any of them reaches all of them, once each waited for it.
    let added = second.ask(command::put("from-second", "yes")).await;
    let removed = third.ask(command::delete("key-0000042")).await;
    for node in [&mut host, &mut second, &mut third] {
        let waited = node
            .ask(command::wait_applied(report::cursor_of(&removed)))
            .await;
        assert_eq!(waited["ok"]["phase"], "ready");
        assert_eq!(
            report::text(&node.ask(command::get("from-second")).await),
            Some("yes")
        );
        assert_eq!(
            report::text(&node.ask(command::get("key-0000042")).await),
            None
        );
    }
    let after_second = dump(&mut second).await;
    assert_eq!(after_second["entries"], dump(&mut host).await["entries"]);
    assert_eq!(after_second["entries"], dump(&mut third).await["entries"]);
    assert_eq!(
        after_second["entries"].as_array().unwrap().len(),
        KEYS as usize
    );
    let _ = added;

    // Reads of a ready view send nothing. Every process reads keys it holds and keys
    // that are known to be missing, and not one of them leaves the process.
    for (name, node) in [
        ("host", &mut host),
        ("second", &mut second),
        ("third", &mut third),
    ] {
        let before = status(node).await;
        let hit = node.ask(command::measure_reads("key-0000007", 2000)).await;
        let miss = node.ask(command::measure_reads("no-such-key", 2000)).await;
        assert_eq!(hit["ok"]["found"], true);
        assert_eq!(miss["ok"]["found"], false);
        for read in [&hit, &miss] {
            assert_eq!(
                read["ok"]["sent"]["read"], 0,
                "{name}: a read sends nothing"
            );
            assert_eq!(
                read["ok"]["sent"]["write"], 0,
                "{name}: a read changes nothing"
            );
        }
        let after = status(node).await;
        assert_eq!(after["traffic"]["read"], before["traffic"]["read"]);
        assert_eq!(after["traffic"]["write"], before["traffic"]["write"]);
        assert_eq!(after["received"]["calls"], before["received"]["calls"]);
        report::measure(
            "local_read_hit",
            json!({"process": name, "latency": hit["ok"]["latency"]}),
        );
        report::measure(
            "local_read_miss",
            json!({"process": name, "latency": miss["ok"]["latency"]}),
        );
    }
    // The holder of the source was asked for no read the whole time.
    assert_eq!(status(&mut host).await["received"]["read"], 0);

    // How long a change takes from being sent by one process to being applied by
    // another, both said by the processes themselves: the way to the test in between
    // is not counted.
    let mut delays = Vec::new();
    for at in 0..100u32 {
        let sent = second
            .ask(command::put(&format!("propagated-{at}"), "x"))
            .await;
        let applied = third
            .ask(command::wait_applied(report::cursor_of(&sent)))
            .await;
        assert_eq!(applied["ok"]["phase"], "ready");
        assert_eq!(applied["ok"]["applied"], report::cursor_of(&sent));
        delays.push(
            applied["ok"]["applied_at_micros"]
                .as_u64()
                .expect("an applied view says when it got there")
                - report::begun_at(&sent),
        );
    }
    delays.sort_unstable();
    report::measure("propagation", report::tail(&delays));

    // A process that starts over holds nothing of the process it was: it loads every
    // key again, with every change made in the meantime.
    third.stop().await;
    let (mut again, serving_again, ready_again, _) = replica(&of_replica(&Who::Worker)).await;
    report::measure("process", serving_again.clone());
    assert_eq!(ready_again["ok"]["phase"], "ready");
    assert_ne!(serving_again["boot"], serving_third["boot"]);
    assert_eq!(
        ready_again["ok"]["applied"],
        status(&mut host).await["applied"]
    );
    let reloaded = dump(&mut again).await;
    assert_eq!(reloaded["entries"], dump(&mut host).await["entries"]);
    assert_eq!(
        reloaded["entries"].as_array().unwrap().len(),
        KEYS as usize + 1 + 100 - 1
    );
    assert_eq!(
        report::text(&again.ask(command::get("propagated-99")).await),
        Some("x")
    );
    assert_eq!(
        report::text(&again.ask(command::get("key-0000042")).await),
        None
    );

    host.stop().await;
    second.stop().await;
    again.stop().await;
}

/// Start a process that takes the names of the dataset over from whoever holds them,
/// and wait for them to be released.
async fn take_over(config: &std::path::Path) -> (Node, Value) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut node = Node::spawn(config);
        match node.started().await {
            Ok(serving) => return (node, serving),
            Err(refused) => {
                assert!(
                    refused.contains("NameInUse"),
                    "the names are taken over, not refused for another reason: {refused}"
                );
                assert!(Instant::now() < deadline, "the names are never released");
                drop(node);
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// A key of each shard of the dataset, in the order of the shards.
fn a_key_per_shard(shards: ShardCount) -> Vec<String> {
    let layout = ShardLayout::new(shards);
    (0..shards.get())
        .map(|shard| {
            (0..)
                .map(|at| format!("key-{at}"))
                .find(|key| layout.shard_of(key.as_bytes()).get() == shard)
                .expect("some key lands in every shard")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shards_are_owned_by_one_os_process_and_read_by_another_until_the_owner_is_killed() {
    let processes = Processes::start().await;
    let dataset = processes.dataset("example", "prices");
    let directory = tempfile::tempdir().unwrap();
    let files = NodeFiles::with_cluster(directory.path(), &processes.directory);
    let shards = ShardCount::new(4);
    let names: Vec<ResourceName> = (0..shards.get())
        .map(|shard| dataset.shard_name(ShardId::new(shard)))
        .collect();
    // The owner serves the data channel on an address the next owner takes over with
    // the names.
    let listen = processes.any_way().listen;
    let of_owner = |who: &Who| {
        files.in_cluster(
            &processes.directory,
            *who,
            &dataset,
            CacheMode::Sharded,
            CAPACITY,
            Some(shards),
            &names,
            &listen,
        )
    };
    let of_none = files.in_cluster(
        &processes.directory,
        Who::Observer,
        &dataset,
        CacheMode::Sharded,
        CAPACITY,
        Some(shards),
        &[],
        &listen,
    );

    let mut owner = Node::spawn(&of_owner(&Who::Admin));
    let serving = owner.serving().await;
    assert_eq!(serving["owned_shards"], json!([0, 1, 2, 3]));
    report::measure("process", serving.clone());
    let mut other = Node::spawn(&of_none);
    let serving = other.serving().await;
    assert_eq!(serving["owned_shards"], json!([]));
    report::measure("process", serving.clone());

    // The owner sets a key of every shard. The other process reads each of them
    // where its shard is owned.
    let keys = a_key_per_shard(shards);
    for key in &keys {
        owner.ask(command::put(key, "kept")).await;
    }
    for key in &keys {
        assert_eq!(
            report::text(&other.ask(command::get(key)).await),
            Some("kept")
        );
    }
    let read = status(&mut other).await;
    assert_eq!(read["traffic"]["read"], 4, "every read went to the owner");
    assert_eq!(read["traffic"]["write"], 0);
    // It changes a key there too, and the owner sees it.
    other
        .ask(command::put(&keys[1], "changed by the other"))
        .await;
    assert_eq!(
        report::text(&owner.ask(command::get(&keys[1])).await),
        Some("changed by the other")
    );

    // What a read of a shard owned by another process costs.
    let remote = other.ask(command::measure_reads(&keys[2], 2000)).await;
    assert_eq!(remote["ok"]["sent"]["read"], 2000);
    report::measure("remote_shard_read", remote["ok"]["latency"].clone());
    // The same read in the owner itself sends nothing.
    let local = owner.ask(command::measure_reads(&keys[2], 2000)).await;
    assert_eq!(local["ok"]["sent"]["read"], 0);
    report::measure("owner_local_read", local["ok"]["latency"].clone());
    let sent = status(&mut other).await["traffic"].clone();

    // The owner is killed. The directory takes its names back once their leases ran
    // out, and the next owner takes them over, on the address the other process knows.
    owner.crash().await;
    let (mut next, serving) = take_over(&of_owner(&Who::Writer)).await;
    assert_eq!(serving["owned_shards"], json!([0, 1, 2, 3]));
    report::measure("process", serving.clone());
    let written = other
        .ask(command::put(&keys[0], "after the takeover"))
        .await;
    assert_eq!(written["ok"]["commit"], "cache");
    // The other process still meant the first owner. The next one refused that
    // activation, the names were resolved again, and the request was taken: two
    // were sent, one was taken.
    let after = status(&mut other).await["traffic"].clone();
    assert_eq!(after["write"], sent["write"].as_u64().unwrap() + 2);
    assert_eq!(status(&mut next).await["received"]["write"], 1);
    assert_eq!(
        report::text(&next.ask(command::get(&keys[0])).await),
        Some("after the takeover")
    );
    // What the first owner held in memory went with it.
    assert_eq!(report::text(&next.ask(command::get(&keys[1])).await), None);

    other.stop().await;
    next.stop().await;
}
