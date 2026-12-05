//! A checkpoint that travelled as a snapshot installs as the current generation, and
//! stays current when the node opens its directory again. What the state machine keeps
//! for its sessions travels with it: a node restored from a snapshot answers a resent
//! command with the reply it stored.

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::stream;
    use openraft::EntryPayload;
    use openraft::RaftSnapshotBuilder;
    use openraft::RaftTypeConfig;
    use openraft::storage::RaftStateMachine;
    use openraft::type_config::TypeConfigExt;
    use openraft::vote::RaftLeaderIdExt;
    use tempfile::TempDir;

    use crate::holder::BootKey;
    use crate::id::BootId;
    use crate::id::ClusterId;
    use crate::id::CommandSeq;
    use crate::id::NodeId;
    use crate::id::Principal;
    use crate::id::Revision;
    use crate::id::SessionId;
    use crate::resource::Claim;
    use crate::resource::ResourceName;
    use crate::server::raft_types::Entry;
    use crate::server::raft_types::LogId;
    use crate::server::raft_types::TypeConfig;
    use crate::server::state_machine::Command;
    use crate::server::state_machine::DirectoryState;
    use crate::server::state_machine::LeasePolicy;
    use crate::server::state_machine::SessionCommand;
    use crate::server::storage::DirectoryStateMachine;
    use crate::server::storage::FaultPlan;
    use crate::server::storage::RocksSnapshotData;
    use crate::server::storage::dir_transfer::DirFrame;
    use crate::server::storage::dir_transfer::DirFrameProducer;
    use crate::server::storage::dir_transfer::DirWriter;
    use crate::server::storage::dir_transfer::FrameSink;
    use crate::server::storage::dir_transfer::FrameSource;
    use crate::server::storage::dir_transfer::recv_dir;
    use crate::server::storage::dir_transfer::send_dir;

    /// An in-memory transport: sent frames queue up and are received in order.
    #[derive(Default)]
    struct QueueTransport {
        frames: VecDeque<DirFrame>,
    }

    impl FrameSink for QueueTransport {
        async fn send_frame(&mut self, frame: DirFrame) -> io::Result<()> {
            self.frames.push_back(frame);
            Ok(())
        }
    }

    impl FrameSource for QueueTransport {
        async fn recv_frame(&mut self) -> io::Result<DirFrame> {
            self.frames
                .pop_front()
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "transport closed"))
        }
    }

    fn leader_id(index: u64) -> LogId {
        let leader_id = <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(1, NodeId::new(1));
        LogId::new(leader_id, index)
    }

    /// Apply the entry of `command` at `index`, as the leader of the first term wrote it.
    async fn apply_at(store: &mut DirectoryStateMachine, index: u64, command: Command) {
        let entry = Entry {
            log_id: leader_id(index),
            payload: EntryPayload::Normal(command),
        };
        store
            .apply(stream::iter([Ok((entry, None))]))
            .await
            .unwrap();
    }

    /// The `AcquireAll` of `session` for the archive name, under the identity it was
    /// first sent with and with the proof of the key the session is bound to.
    fn claim(session: SessionId, key: &BootKey) -> Command {
        let body = SessionCommand::AcquireAll {
            claims: vec![Claim::exclusive(
                &ResourceName::parse("example.archive.writer").unwrap(),
            )],
        };
        Command::Session {
            session,
            principal: Principal::parse("writer").unwrap(),
            seq: CommandSeq::FIRST,
            proof: Some(key.sign_command(session, CommandSeq::FIRST, &body)),
            body: SessionCommand::AcquireAll {
                claims: vec![Claim::exclusive(
                    &ResourceName::parse("example.archive.writer").unwrap(),
                )],
            },
        }
    }

    /// Capture a checkpoint of `source` and carry it into a store that opens at `base`.
    async fn carry(source: &mut DirectoryStateMachine, base: &Path, cluster: ClusterId) {
        let snapshot = source
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let mut transport = QueueTransport::default();
        send_dir(
            DirFrameProducer::new(snapshot.snapshot.db_path(), 4096).unwrap(),
            &mut transport,
        )
        .await
        .unwrap();
        let mut follower =
            DirectoryStateMachine::open(base, cluster, Arc::new(FaultPlan::none())).unwrap();
        let received = RocksSnapshotData::new_empty(base).unwrap();
        recv_dir(
            &mut transport,
            DirWriter::new(received.db_path().to_path_buf()),
        )
        .await
        .unwrap();
        follower
            .install_snapshot(&snapshot.meta, received)
            .await
            .unwrap();
    }

    #[test]
    fn a_received_checkpoint_installs_as_the_current_generation() {
        TypeConfig::run(async {
            let dir = TempDir::new().unwrap();
            let cluster = ClusterId::mint();
            let fault = Arc::new(FaultPlan::none());

            // One node applied an entry and captured a checkpoint of it.
            let mut leader =
                DirectoryStateMachine::open(dir.path().join("leader"), cluster, Arc::clone(&fault))
                    .unwrap();
            let log_id = leader_id(7);
            let entry = Entry {
                log_id,
                payload: EntryPayload::Blank,
            };
            leader
                .apply(stream::iter([Ok((entry, None))]))
                .await
                .unwrap();
            let snapshot = leader
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .unwrap();
            assert_eq!(snapshot.meta.last_log_id, Some(log_id));

            // Another node receives that checkpoint as a snapshot and installs it.
            let mut transport = QueueTransport::default();
            send_dir(
                DirFrameProducer::new(snapshot.snapshot.db_path(), 4096).unwrap(),
                &mut transport,
            )
            .await
            .unwrap();
            let base = dir.path().join("follower");
            let mut follower =
                DirectoryStateMachine::open(&base, cluster, Arc::clone(&fault)).unwrap();
            let received = RocksSnapshotData::new_empty(&base).unwrap();
            recv_dir(
                &mut transport,
                DirWriter::new(received.db_path().to_path_buf()),
            )
            .await
            .unwrap();
            follower
                .install_snapshot(&snapshot.meta, received)
                .await
                .unwrap();
            assert_eq!(follower.applied_state().await.unwrap().0, Some(log_id));

            // The installed generation is the one a restart opens.
            drop(follower);
            let mut reopened = DirectoryStateMachine::open(&base, cluster, fault).unwrap();
            assert_eq!(reopened.applied_state().await.unwrap().0, Some(log_id));
        });
    }

    #[test]
    fn a_node_restored_from_a_snapshot_answers_a_resent_command_with_the_stored_reply() {
        TypeConfig::run(async {
            let dir = TempDir::new().unwrap();
            let cluster = ClusterId::mint();
            let archive = ResourceName::parse("example.archive.writer").unwrap();
            let key = BootKey::from_seed([5; 32]);

            // A leader configured the cluster, opened a session bound to a key, and granted it the name.
            let mut leader = DirectoryStateMachine::open(
                dir.path().join("leader"),
                cluster,
                Arc::new(FaultPlan::none()),
            )
            .unwrap();
            apply_at(
                &mut leader,
                1,
                Command::ConfigureCluster {
                    cluster,
                    lease: LeasePolicy::new(Duration::from_secs(15)).unwrap(),
                },
            )
            .await;
            apply_at(
                &mut leader,
                2,
                Command::Open {
                    principal: Principal::parse("writer").unwrap(),
                    boot: BootId::mint(),
                    holder: Some(key.public()),
                },
            )
            .await;
            let session = leader
                .state()
                .sessions()
                .next()
                .expect("the session is open")
                .session;
            apply_at(&mut leader, 3, claim(session, &key)).await;
            // The grant and the reply to keep for a resend are part of the state.
            let stored = leader.state().session_record(&session).unwrap().clone();
            let granted = leader.state().inspect(&archive);
            assert_eq!(granted.as_ref().unwrap().members.len(), 1);

            // The checkpoint of that leader reached another node, which then opens its
            // directory again, as after a restart.
            let base = dir.path().join("follower");
            carry(&mut leader, &base, cluster).await;
            let mut restarted =
                DirectoryStateMachine::open(&base, cluster, Arc::new(FaultPlan::none())).unwrap();
            let state: &DirectoryState = restarted.state();
            assert_eq!(state.session_record(&session), Some(&stored));
            assert_eq!(state.inspect(&archive), granted);
            // What the checkpoint says of who is behind the holder is what the leader
            // said: the member is bound to the key of its session.
            assert_eq!(
                granted.as_ref().unwrap().members[0].holder,
                Some(key.public())
            );

            // The command comes again under its original identity, with its proof. The
            // session keeps the record of its first application and the name keeps its
            // one member.
            apply_at(&mut restarted, 4, claim(session, &key)).await;
            let state: &DirectoryState = restarted.state();
            assert_eq!(state.session_record(&session), Some(&stored));
            assert_eq!(state.inspect(&archive), granted);
            assert_eq!(state.revision(), Some(Revision::new(4)));

            // Without the proof of the holder the restored session takes nothing: the
            // binding travelled with the checkpoint.
            apply_at(
                &mut restarted,
                5,
                Command::Session {
                    session,
                    principal: Principal::parse("writer").unwrap(),
                    seq: CommandSeq::FIRST.next(),
                    proof: None,
                    body: SessionCommand::Close,
                },
            )
            .await;
            assert_eq!(
                restarted.state().session_record(&session),
                Some(&stored),
                "a command without the proof of the holder changes nothing"
            );
        });
    }
}
