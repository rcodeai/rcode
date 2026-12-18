//! Bounded newline-delimited frame reader.
//!
//! The frame limit is enforced while bytes are still buffered, before any JSON
//! deserialization and without ever growing the frame past `max_frame_bytes`
//! (`DMN-EXC-03`, `DMN-ACC-02`).

use std::io;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};


pub(crate) enum FrameRead {
    /// One complete line without the trailing newline / carriage return.
    Line(Vec<u8>),
    /// A line exceeded the configured bound; it was discarded up to and including its newline.
    Oversized,
    /// Clean end of stream with no partial frame pending.
    Eof,
}

/// Reads one bounded newline-delimited frame.
pub(crate) async fn read_frame(
    reader: &mut (impl AsyncBufRead + Unpin),
    max_frame_bytes: usize,
) -> io::Result<FrameRead> {
    let mut frame = Vec::new();
    loop {
        let (newline, buffered) = {
            let buffer = reader.fill_buf().await?;
            (buffer.iter().position(|byte| *byte == b'\n'), buffer.len())
        };
        if buffered == 0 {
            if frame.is_empty() {
                return Ok(FrameRead::Eof);
            }
            strip_carriage_return(&mut frame);
            return Ok(FrameRead::Line(frame));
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
            return Ok(FrameRead::Oversized);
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
                return Ok(FrameRead::Line(frame));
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
    use super::{read_frame, FrameRead};
    use tokio::io::{AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn oversized_frame_is_discarded_before_the_next_frame() {
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"12345\nok\r\n").await.expect("write frames");
        writer.shutdown().await.expect("close input");
        let mut reader = BufReader::new(reader);

        assert!(matches!(
            read_frame(&mut reader, 4).await.expect("read oversized frame"),
            FrameRead::Oversized
        ));
        assert!(matches!(
            read_frame(&mut reader, 4).await.expect("read next frame"),
            FrameRead::Line(line) if line.as_slice() == b"ok"
        ));
        assert!(matches!(
            read_frame(&mut reader, 4).await.expect("read EOF"),
            FrameRead::Eof
        ));
    }
}
