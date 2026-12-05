use std::fmt;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use super::hex::hex;
use super::hex::unhex;

/// A proof made with the private key of a process start: an Ed25519 signature, 64 bytes
/// in lowercase hex on the wire.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct HolderProof([u8; 64]);

impl HolderProof {
    /// The proof that is `bytes`.
    pub const fn from_bytes(bytes: [u8; 64]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 64] {
        &self.0
    }
}

impl fmt::Debug for HolderProof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HolderProof({})", hex(&self.0))
    }
}

impl Serialize for HolderProof {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex(&self.0))
    }
}

impl<'de> Deserialize<'de> for HolderProof {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        unhex(&text)
            .map(Self)
            .ok_or_else(|| serde::de::Error::custom("a holder proof is 128 hex digits"))
    }
}
