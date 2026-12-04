//! The persistent key of a peer: the same node keeps the same peer id across restarts.

use std::io::Write;
use std::path::Path;

use libp2p::identity::Keypair;

use super::peer_key_error::PeerKeyError;

/// Read the ed25519 key of this peer from `path`, creating the file when absent.
///
/// A deployment keeps the file: a process that restarts with the same key is the same
/// peer. Replacing a gateway actor does not replace the peer.
pub fn load_or_create(path: impl AsRef<Path>) -> Result<Keypair, PeerKeyError> {
    let path = path.as_ref();
    match std::fs::read(path) {
        Ok(bytes) => Keypair::from_protobuf_encoding(&bytes).map_err(|_| PeerKeyError::Invalid),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let key = Keypair::generate_ed25519();
            let bytes = key
                .to_protobuf_encoding()
                .map_err(|_| PeerKeyError::Invalid)?;
            if let Some(directory) = path.parent() {
                std::fs::create_dir_all(directory)?;
            }
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            Ok(key)
        }
        Err(error) => Err(error.into()),
    }
}
