# Upstream code from OpenRaft

Source: <https://github.com/databendlabs/openraft> at commit
`5ded220b5cebc1aef353845dfef28056490159e2`, licensed `MIT OR Apache-2.0`. Both license
texts are kept next to this file.

The runtime crate is pinned separately to OpenRaft `0.10.2` from crates.io. Its
release commit `949610b8add14d9509fcdfa52089da21144272d4` contains the evaluated
commit and the three required fixes. The provenance below applies to the
sources imported from the evaluated commit.

## Kept as upstream wrote it

`src/server/storage/dir_transfer.rs` and `src/server/storage/dir_transfer/` come from
`examples/dir-transfer/src`. The entry file only lost its documentation examples. In the
other files, only the path of the sibling imports changed (`crate::frame` became
`crate::server::storage::dir_transfer::frame`); their code and tests are otherwise as
upstream wrote them. They transfer a checkpoint directory
as an ordered stream of frames with per-file checksums.

## Followed in organization, rewritten for the directory

`src/server/storage/rocks_log_store.rs` follows `examples/log-rocks/src/lib.rs`: the
`meta` and `logs` column families, big-endian log indexes as keys, the vote flushed before
it returns, and the WAL flush that runs on a blocking thread before the flush callback.

`src/server/storage/active_db.rs`, `generation_dir.rs`, `rocks_snapshot_data.rs` and
`generation_files.rs` follow `examples/sm-rocks/src/state_machine/active_db.rs` and
`examples/sm-rocks/src/snapshot/rocks_snapshot_data.rs`: every database is a generation
directory under the state-machine directory, and the `CURRENT` file names the active one.
A snapshot is a RocksDB checkpoint, and installing one switches `CURRENT` instead of
rewriting keys.

`src/server/network/snapshot_stream.rs` follows
`examples/raft-kv-rocksdb/src/network/snapshot_stream.rs`: length-prefixed MessagePack
messages, first the vote with the snapshot metadata, then every frame.
