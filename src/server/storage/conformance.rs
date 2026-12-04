//! The log store and the state machine store against the storage suite OpenRaft ships.
//!
//! The suite drives both stores exactly as the Raft core does, through the traits, so a
//! change that breaks the engine contract fails here before it reaches a cluster.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use openraft::StorageError;
    use openraft::testing::log::StoreBuilder;
    use openraft::testing::log::Suite;
    use openraft::type_config::TypeConfigExt;
    use tempfile::TempDir;

    use crate::id::ClusterId;
    use crate::server::raft_types::TypeConfig;
    use crate::server::storage::DirectoryStateMachine;
    use crate::server::storage::FaultPlan;
    use crate::server::storage::RocksLogStore;

    struct RocksBuilder;

    impl StoreBuilder<TypeConfig, RocksLogStore, DirectoryStateMachine, TempDir> for RocksBuilder {
        async fn build(
            &self,
        ) -> Result<(TempDir, RocksLogStore, DirectoryStateMachine), StorageError<TypeConfig>>
        {
            let dir = TempDir::new()
                .map_err(|error| StorageError::read(TypeConfig::err_from_error(&error)))?;
            let fault = Arc::new(FaultPlan::none());
            let log = RocksLogStore::open(dir.path().join("log"), Arc::clone(&fault))
                .map_err(|error| StorageError::read(TypeConfig::err_from_error(&error)))?;
            let state_machine =
                DirectoryStateMachine::open(dir.path().join("sm"), ClusterId::mint(), fault)
                    .map_err(|error| StorageError::read(TypeConfig::err_from_error(&error)))?;
            Ok((dir, log, state_machine))
        }
    }

    #[test]
    fn the_rocks_stores_pass_the_openraft_storage_suite() {
        TypeConfig::run(async {
            Suite::test_all(RocksBuilder).await.unwrap();
        });
    }
}
