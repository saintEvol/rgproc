//! Reading the messages of one transfer from a request body.

use std::io;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use futures::TryStreamExt;
use http_body_util::BodyDataStream;
use hyper::body::Incoming;
use serde::de::DeserializeOwned;
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;

use super::snapshot_stream::decode;
use super::snapshot_stream::decode_length;
use crate::server::storage::dir_transfer::DirFrame;
use crate::server::storage::dir_transfer::FrameSource;

/// Reads the length-prefixed messages of one transfer from the request body.
pub(crate) struct BodySource {
    reader: StreamReader<futures::stream::BoxStream<'static, io::Result<Bytes>>, Bytes>,
    /// How long the sender may go on without sending anything.
    idle: Duration,
}

impl BodySource {
    /// Read the transfer of `body`, giving up once nothing came for `idle`.
    ///
    /// A leader that died half way may leave the connection open, with nothing ever
    /// coming again. The transfer is not waited on for good then: it fails, the
    /// generation it wrote into is removed, and a later attempt starts from nothing.
    pub(crate) fn new(body: Incoming, idle: Duration) -> Self {
        let data = BodyDataStream::new(body).map_err(io::Error::other);
        Self {
            reader: StreamReader::new(data.boxed()),
            idle,
        }
    }

    /// Read exactly `into`, or fail once the sender was silent for too long.
    ///
    /// The silence is measured between two reads, not over the whole message: a frame
    /// of a megabyte is given the time to arrive in pieces, on a slow line too.
    async fn take(&mut self, into: &mut [u8]) -> io::Result<()> {
        let mut taken = 0;
        while taken < into.len() {
            let read = tokio::time::timeout(self.idle, self.reader.read(&mut into[taken..]))
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "nothing of the snapshot arrived for longer than a voter waits for one",
                    )
                })
                .and_then(|read| read)?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the snapshot ended in the middle of a message",
                ));
            }
            taken += read;
        }
        Ok(())
    }

    /// Read the next message. A body that ends first fails with `UnexpectedEof`.
    pub(crate) async fn recv<T>(&mut self) -> io::Result<T>
    where
        T: DeserializeOwned,
    {
        let mut raw = [0u8; 4];
        self.take(&mut raw).await?;
        let mut payload = vec![0u8; decode_length(raw)?];
        self.take(&mut payload).await?;
        decode(&payload)
    }
}

impl FrameSource for BodySource {
    async fn recv_frame(&mut self) -> io::Result<DirFrame> {
        self.recv().await
    }
}
