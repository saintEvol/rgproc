//! A stream whose writing fails once it goes on too long without the other side
//! taking anything of it.

use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::time::Sleep;

/// What is written to an `AsyncWrite` by a caller that keeps taking it, and no longer
/// than that.
///
/// A write or a flush that gets nothing through for `stalled` fails with `TimedOut`.
/// A write or a flush that gets through starts the time over. A caller that asks for
/// a large answer and then reads none of it does not hold its connection for good.
pub(crate) struct Writing<W> {
    inner: W,
    stalled: Duration,
    /// Waits for the end of the writing that is under way. Begun when the inner stream
    /// takes nothing, and dropped when it takes something.
    waiting: Option<Pin<Box<Sleep>>>,
}

impl<W> Writing<W> {
    pub(crate) fn new(inner: W, stalled: Duration) -> Self {
        Self {
            inner,
            stalled,
            waiting: None,
        }
    }
}

impl<W: AsyncRead + Unpin> AsyncRead for Writing<W> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Writing<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write(cx, buf) {
            Poll::Pending => this.stalling(cx),
            Poll::Ready(written) => Poll::Ready(this.took(written)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_flush(cx) {
            Poll::Pending => match this.stalling(cx) {
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Ready(Ok(_)) => Poll::Ready(Ok(())),
                Poll::Pending => Poll::Pending,
            },
            Poll::Ready(flushed) => Poll::Ready(this.took(flushed)),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

impl<W> Writing<W> {
    /// The inner stream takes nothing: it is waited for until the time a writing may
    /// stall, and then the writing fails.
    fn stalling(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        let waiting = self
            .waiting
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(self.stalled)));
        match waiting.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "nothing of what is written is taken for too long",
            ))),
            Poll::Pending => Poll::Pending,
        }
    }

    /// The inner stream answered: whatever it says starts the time over.
    fn took<T>(&mut self, outcome: io::Result<T>) -> io::Result<T> {
        self.waiting = None;
        outcome
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::time::Duration;

    use futures::future::poll_fn;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWrite;
    use tokio::io::AsyncWriteExt;
    use tokio::io::duplex;

    use super::Writing;

    #[tokio::test(start_paused = true)]
    async fn a_writing_that_is_taken_by_nobody_fails_once_it_stalls() {
        // A pipe that holds sixteen bytes, and a reader that never reads.
        let (mut writer, _reader) = duplex(16);
        let mut writing = Writing::new(&mut writer, Duration::from_millis(20));
        let begun = tokio::time::Instant::now();

        // The first bytes go in. What does not fit is not taken, and fails.
        let written = poll_fn(|cx| Pin::new(&mut writing).poll_write(cx, &[b'a'; 64])).await;
        assert_eq!(written.unwrap(), 16);
        let stalled = poll_fn(|cx| Pin::new(&mut writing).poll_write(cx, &[b'a'; 64])).await;
        let error = stalled.expect_err("nobody takes what is written");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(begun.elapsed() >= Duration::from_millis(20));
    }

    #[tokio::test(start_paused = true)]
    async fn a_writing_that_is_kept_being_taken_goes_on() {
        // A pipe that holds sixteen bytes, and a reader that reads it all the time:
        // every write waits for the reader, and none of them stalls for good.
        let (writer, mut reader) = duplex(16);
        let mut writing = Writing::new(writer, Duration::from_millis(200));
        let answer = vec![b'a'; 1 << 20];
        let (written, read) = tokio::join!(
            async {
                let mut done = 0;
                while done < answer.len() {
                    let at = poll_fn(|cx| Pin::new(&mut writing).poll_write(cx, &answer[done..]))
                        .await
                        .expect("the reader takes everything");
                    done += at;
                }
                poll_fn(|cx| Pin::new(&mut writing).poll_flush(cx))
                    .await
                    .unwrap();
                writing.shutdown().await.unwrap();
                done
            },
            async {
                let mut taken = Vec::new();
                reader.read_to_end(&mut taken).await.unwrap();
                taken.len()
            },
        );
        assert_eq!(written, answer.len());
        assert_eq!(read, answer.len());
    }
}
