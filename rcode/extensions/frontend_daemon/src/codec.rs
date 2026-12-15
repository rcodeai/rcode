//! Bounded newline-delimited frame reader.
//!
//! The frame limit is enforced while bytes are still buffered, before any JSON
//! deserialization and without ever growing the frame past `max_frame_bytes`
//! (`DMN-EXC-03`, `DMN-ACC-02`).

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, ReadBuf};

/// Records the epoch of bytes read by a surrounding `BufReader`.
pub(crate) struct EpochReader<R, F> {
    inner: R,
    epoch: Option<u64>,
    capture_epoch: F,
}

impl<R, F> EpochReader<R, F> {
    pub(crate) fn new(inner: R, capture_epoch: F) -> Self {
        Self { inner, epoch: None, capture_epoch }
    }

    fn buffered_epoch(&self) -> Option<u64> {
        self.epoch
    }
}

impl<R, F> AsyncRead for EpochReader<R, F>
where
    R: AsyncRead + Unpin,
    F: Fn() -> Option<u64> + Send + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        let filled = buffer.filled().len();
        let result = Pin::new(&mut this.inner).poll_read(cx, buffer);
        if matches!(&result, Poll::Ready(Ok(()))) && buffer.filled().len() > filled {
            this.epoch = (this.capture_epoch)();
        }
        result
    }
}

pub(crate) enum FrameRead {
    /// One complete line without the trailing newline / carriage return.
    Line(Vec<u8>),
    /// A line exceeded the configured bound; it was discarded up to and including its newline.
    Oversized,
    /// Clean end of stream with no partial frame pending.
    Eof,
}

/// Reads one frame with the epoch captured when its first byte was read into the buffer.
pub(crate) async fn read_frame_with_epoch<R, F>(
    reader: &mut tokio::io::BufReader<EpochReader<R, F>>,
    max_frame_bytes: usize,
) -> io::Result<(FrameRead, Option<u64>)>
where
    R: AsyncRead + Unpin,
    F: Fn() -> Option<u64> + Send + Unpin,
{
    read_frame_inner(reader, max_frame_bytes, |reader| reader.get_ref().buffered_epoch()).await
}

async fn read_frame_inner<R, E>(
    reader: &mut R,
    max_frame_bytes: usize,
    mut epoch_for_buffer: E,
) -> io::Result<(FrameRead, Option<u64>)>
where
    R: AsyncBufRead + Unpin,
    E: FnMut(&R) -> Option<u64>,
{
    let mut frame = Vec::new();
    let mut frame_started = false;
    let mut frame_epoch = None;
    loop {
        let (newline, buffered) = {
            let buffer = reader.fill_buf().await?;
            (buffer.iter().position(|byte| *byte == b'\n'), buffer.len())
        };
        if buffered == 0 {
            if frame.is_empty() {
                return Ok((FrameRead::Eof, frame_epoch));
            }
            strip_carriage_return(&mut frame);
            return Ok((FrameRead::Line(frame), frame_epoch));
        }
        if !frame_started {
            frame_epoch = epoch_for_buffer(reader);
            frame_started = true;
        }
        let content_len = newline.unwrap_or(buffered);
        if frame.len() + content_len > max_frame_bytes {
            match newline {
                Some(position) => reader.consume(position + 1),
                None => {
                    reader.consume(buffered);
                    discard_until_newline(reader).await?;
                }
            }
            return Ok((FrameRead::Oversized, frame_epoch));
        }
        {
            // The buffer is unchanged since the first `fill_buf`, so this copies exactly the
            // bytes that fit inside the frame bound.
            let buffer = reader.fill_buf().await?;
            frame.extend_from_slice(&buffer[..content_len]);
        }
        match newline {
            Some(position) => {
                reader.consume(position + 1);
                strip_carriage_return(&mut frame);
                return Ok((FrameRead::Line(frame), frame_epoch));
            }
            None => reader.consume(buffered),
        }
    }
}

async fn discard_until_newline<R>(reader: &mut R) -> io::Result<()>
where
    R: AsyncBufRead + Unpin,
{
    loop {
        let (newline, buffered) = {
            let buffer = reader.fill_buf().await?;
            (buffer.iter().position(|byte| *byte == b'\n'), buffer.len())
        };
        if buffered == 0 {
            return Ok(());
        }
        match newline {
            Some(position) => {
                reader.consume(position + 1);
                return Ok(());
            }
            None => reader.consume(buffered),
        }
    }
}

fn strip_carriage_return(frame: &mut Vec<u8>) {
    if frame.last() == Some(&b'\r') {
        frame.pop();
    }
}

#[cfg(test)]
mod tests {
    use super::{read_frame_with_epoch, EpochReader, FrameRead};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn prefetched_frames_keep_the_epoch_of_their_first_read() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"preview\nconfirm\n").await.expect("prefill reader");
        let epoch = Arc::new(AtomicU64::new(1));
        let capture_epoch = Arc::clone(&epoch);
        let mut reader = BufReader::new(EpochReader::new(reader, move || {
            Some(capture_epoch.load(Ordering::SeqCst))
        }));

        let (first, first_epoch) = read_frame_with_epoch(&mut reader, 64).await.expect("first frame");
        assert!(matches!(&first, FrameRead::Line(line) if line.as_slice() == b"preview"));
        assert_eq!(first_epoch, Some(1));

        epoch.store(2, Ordering::SeqCst);
        let (second, second_epoch) = read_frame_with_epoch(&mut reader, 64).await.expect("second frame");
        assert!(matches!(&second, FrameRead::Line(line) if line.as_slice() == b"confirm"));
        assert_eq!(second_epoch, Some(1));

        let mut pending = Box::pin(read_frame_with_epoch(&mut reader, 64));
        tokio::select! {
            biased;
            _ = &mut pending => panic!("reader completed without another frame"),
            _ = tokio::task::yield_now() => {}
        }
        epoch.store(3, Ordering::SeqCst);
        writer.write_all(b"later\n").await.expect("provide later frame");
        let (later, later_epoch) = pending.await.expect("later frame");
        assert!(matches!(&later, FrameRead::Line(line) if line.as_slice() == b"later"));
        assert_eq!(later_epoch, Some(3));
    }
}
