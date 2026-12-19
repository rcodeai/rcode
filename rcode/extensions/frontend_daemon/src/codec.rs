//! Bounded newline-delimited frame reader.
//!
//! The frame limit is enforced while bytes are still buffered, before any JSON
//! deserialization and without ever growing the frame past `max_frame_bytes`
//! (`DMN-EXC-03`, `DMN-ACC-02`).

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

const FRAME_READ_BUFFER_BYTES: usize = 8 * 1024;

pub(crate) struct FrameReader<R> {
    inner: R,
    buffer: [u8; FRAME_READ_BUFFER_BYTES],
    start: usize,
    end: usize,
    buffer_generation: Option<u64>,
    frame: Vec<u8>,
    frame_generation: Option<Option<u64>>,
    oversized: bool,
}

impl<R> FrameReader<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            inner,
            buffer: [0; FRAME_READ_BUFFER_BYTES],
            start: 0,
            end: 0,
            buffer_generation: None,
            frame: Vec::new(),
            frame_generation: None,
            oversized: false,
        }
    }
}

pub(crate) enum FrameRead {
    /// One complete line without the trailing newline / carriage return and its first-byte generation.
    Line { line: Vec<u8>, generation: Option<u64> },
    /// A line exceeded the configured bound; it was discarded up to and including its newline.
    Oversized,
    /// Clean end of stream with no partial frame pending.
    Eof,
}

/// Reads one bounded newline-delimited frame while retaining partial input across cancelled polls.
pub(crate) async fn read_frame<R>(
    reader: &mut FrameReader<R>,
    max_frame_bytes: usize,
    mut capture_generation: impl FnMut() -> Option<u64>,
) -> io::Result<FrameRead>
where
    R: AsyncRead + Unpin,
{
    loop {
        if reader.start == reader.end && !read_more(reader, &mut capture_generation).await? {
            if reader.oversized {
                return Ok(take_oversized(reader));
            }
            if reader.frame_generation.is_none() {
                return Ok(FrameRead::Eof);
            }
            return Ok(take_line(reader));
        }

        if reader.frame_generation.is_none() {
            reader.frame_generation = Some(reader.buffer_generation);
        }
        let available = &reader.buffer[reader.start..reader.end];
        let newline = available.iter().position(|byte| *byte == b'\n');
        if reader.oversized {
            match newline {
                Some(position) => {
                    reader.start += position + 1;
                    return Ok(take_oversized(reader));
                }
                None => reader.start = reader.end,
            }
            continue;
        }

        let content_len = newline.unwrap_or(available.len());
        if reader
            .frame
            .len()
            .checked_add(content_len)
            .map_or(true, |length| length > max_frame_bytes)
        {
            reader.frame.clear();
            reader.oversized = true;
            match newline {
                Some(position) => {
                    reader.start += position + 1;
                    return Ok(take_oversized(reader));
                }
                None => reader.start = reader.end,
            }
            continue;
        }

        reader.frame.extend_from_slice(&available[..content_len]);
        match newline {
            Some(position) => {
                reader.start += position + 1;
                return Ok(take_line(reader));
            }
            None => reader.start = reader.end,
        }
    }
}

async fn read_more<R>(
    reader: &mut FrameReader<R>,
    capture_generation: &mut impl FnMut() -> Option<u64>,
) -> io::Result<bool>
where
    R: AsyncRead + Unpin,
{
    let (inner, buffer) = (&mut reader.inner, &mut reader.buffer);
    let count = inner.read(buffer).await?;
    reader.start = 0;
    reader.end = count;
    if count == 0 {
        return Ok(false);
    }
    reader.buffer_generation = capture_generation();
    Ok(true)
}

fn take_line<R>(reader: &mut FrameReader<R>) -> FrameRead {
    strip_carriage_return(&mut reader.frame);
    FrameRead::Line {
        line: std::mem::take(&mut reader.frame),
        generation: reader.frame_generation.take().flatten(),
    }
}

fn take_oversized<R>(reader: &mut FrameReader<R>) -> FrameRead {
    reader.frame.clear();
    reader.frame_generation = None;
    reader.oversized = false;
    FrameRead::Oversized
}

fn strip_carriage_return(frame: &mut Vec<u8>) {
    if frame.last() == Some(&b'\r') {
        frame.pop();
    }
}


#[cfg(test)]
mod tests {
    use super::{read_frame, FrameRead, FrameReader};
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn oversized_frame_is_discarded_before_the_next_frame() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"12345\nok\r\n").await.expect("write frames");
        writer.shutdown().await.expect("close input");
        let mut reader = FrameReader::new(reader);

        assert!(matches!(
            read_frame(&mut reader, 4, || None).await.expect("read oversized frame"),
            FrameRead::Oversized
        ));
        assert!(matches!(
            read_frame(&mut reader, 4, || None).await.expect("read next frame"),
            FrameRead::Line { line, .. } if line.as_slice() == b"ok"
        ));
        assert!(matches!(
            read_frame(&mut reader, 4, || None).await.expect("read EOF"),
            FrameRead::Eof
        ));
    }
}

