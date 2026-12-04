use std::collections::BTreeMap;
use std::marker::PhantomData;

use bytes::Bytes;
use libp2p::PeerId;
use libp2p::identity::Keypair;
use libp2p::identity::PublicKey;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::id::Principal;
use crate::kameo_remote::MessageAuthenticationError;

/// A Kameo business message authenticated with a peer key.
///
/// Kameo's actor handler does not receive the transport peer identity. The signed
/// bytes authenticate the message to the application. Include the intended target,
/// grant and request ID in the payload, and use its remote message ID as the contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct SignedMessage<T> {
    key: Bytes,
    payload: Bytes,
    signature: Bytes,
    #[serde(skip)]
    message: PhantomData<fn() -> T>,
}

impl<T: Serialize> SignedMessage<T> {
    pub fn sign(
        key: &Keypair,
        contract: &str,
        message: &T,
    ) -> Result<Self, MessageAuthenticationError> {
        let payload = rmp_serde::to_vec_named(message)
            .map_err(|error| MessageAuthenticationError::Encode(error.to_string()))?;
        let signature = key
            .sign(&signature_input(contract, &payload))
            .map_err(|error| MessageAuthenticationError::Sign(error.to_string()))?;
        Ok(Self {
            key: key.public().encode_protobuf().into(),
            payload: payload.into(),
            signature: signature.into(),
            message: PhantomData,
        })
    }
}

/// Authenticate and decode a signed message. The principal comes from trusted
/// configuration for this handler, keyed by the peer that owns the signing key.
pub fn authorize<'a, T: DeserializeOwned>(
    callers: &'a BTreeMap<PeerId, Principal>,
    contract: &str,
    message: &SignedMessage<T>,
) -> Result<(&'a Principal, T), MessageAuthenticationError> {
    let key = PublicKey::try_decode_protobuf(&message.key)
        .map_err(|_| MessageAuthenticationError::InvalidKey)?;
    let peer = key.to_peer_id();
    let principal = callers
        .get(&peer)
        .ok_or(MessageAuthenticationError::Unauthorized { peer })?;
    if !key.verify(
        &signature_input(contract, &message.payload),
        &message.signature,
    ) {
        return Err(MessageAuthenticationError::InvalidSignature);
    }
    let payload = rmp_serde::from_slice(&message.payload)
        .map_err(|error| MessageAuthenticationError::Decode(error.to_string()))?;
    Ok((principal, payload))
}

fn signature_input(contract: &str, payload: &[u8]) -> Vec<u8> {
    let mut input = b"rgproc kameo signed message v1\0".to_vec();
    input.extend_from_slice(&(contract.len() as u64).to_be_bytes());
    input.extend_from_slice(contract.as_bytes());
    input.extend_from_slice(payload);
    input
}
