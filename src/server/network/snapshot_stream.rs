//! The length-prefixed MessagePack frames of one snapshot transfer.
//!
//! The first message is the vote with the snapshot metadata; every following message is
//! one frame of the checkpoint directory. It follows
//! `examples/raft-kv-rocksdb/src/network/snapshot_stream.rs` of OpenRaft.

use std::io;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use rmp_serde::decode::Error as DecodeError;
use rmp_serde::encode::Error as EncodeError;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::server::storage::dir_transfer::MAX_CHUNK_SIZE;

/// The largest message accepted: a chunk frame of [`MAX_CHUNK_SIZE`] bytes and its envelope.
pub(crate) const MAX_MESSAGE_SIZE: usize = MAX_CHUNK_SIZE + 1024;

/// Encode `message` as a big-endian `u32` byte count followed by its MessagePack bytes.
pub(crate) fn encode<T>(message: &T) -> io::Result<Bytes>
where
    T: Serialize,
{
    let payload = rmp_serde::to_vec(message).map_err(encode_err)?;
    let length = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "a message exceeds 4 GiB"))?;
    let mut buffer = BytesMut::with_capacity(4 + payload.len());
    buffer.put_u32(length);
    buffer.put_slice(&payload);
    Ok(buffer.freeze())
}

/// Read the length prefix of the next message.
pub(crate) fn decode_length(raw: [u8; 4]) -> io::Result<usize> {
    let length = u32::from_be_bytes(raw) as usize;
    if length > MAX_MESSAGE_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a message of {length} bytes exceeds {MAX_MESSAGE_SIZE}"),
        ));
    }
    Ok(length)
}

/// Decode one message from its MessagePack bytes.
pub(crate) fn decode<T>(payload: &[u8]) -> io::Result<T>
where
    T: DeserializeOwned,
{
    rmp_serde::from_slice(payload).map_err(decode_err)
}

fn encode_err(error: EncodeError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

fn decode_err(error: DecodeError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}
