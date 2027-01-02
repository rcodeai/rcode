// Spec: CTX-API-06, CTX-ACC-05
use std::io::{self, Cursor, Seek, SeekFrom, Write};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use image::{imageops::FilterType, DynamicImage, ImageFormat, ImageReader, Limits};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{ImageAttachment, ImageInput};

const MAX_IMAGES: usize = 32;
const MAX_INPUT: usize = 32 * 1024 * 1024;
const MAX_PIXELS: u64 = 64_000_000;
const MAX_IMAGE: usize = 4 * 1024 * 1024;
const MAX_TOTAL: usize = 8 * 1024 * 1024;

fn invalid(message: &str) -> CoreError {
    CoreError::Config(format!("image normalization: {message}"))
}

fn limit(resource: &str, limit: usize) -> CoreError {
    CoreError::LimitExceeded { resource: resource.to_owned(), limit }
}

// Reject animation before decoding: the image decoders otherwise expose only a first frame.
fn reject_animation(bytes: &[u8], format: ImageFormat) -> CoreResult<()> {
    match format {
        ImageFormat::Png => {
            let mut pos = 8usize;
            while let Some(header) = bytes.get(pos..pos.saturating_add(8)) {
                let size = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
                if &header[4..8] == b"acTL" {
                    return Err(invalid("animated PNG images are not supported"));
                }
                pos = pos.checked_add(12).and_then(|n| n.checked_add(size))
                    .ok_or_else(|| invalid("invalid PNG chunk length"))?;
                if pos > bytes.len() { return Err(invalid("invalid PNG chunk length")); }
                if &header[4..8] == b"IEND" { break; }
            }
        }
        ImageFormat::WebP => {
            let mut pos = 12usize;
            while let Some(header) = bytes.get(pos..pos.saturating_add(8)) {
                let size = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
                if &header[..4] == b"ANIM" || &header[..4] == b"ANMF"
                    || (&header[..4] == b"VP8X" && bytes.get(pos + 8).is_some_and(|b| b & 2 != 0)) {
                    return Err(invalid("animated WebP images are not supported"));
                }
                pos = pos.checked_add(8).and_then(|n| n.checked_add(size))
                    .and_then(|n| n.checked_add(size & 1))
                    .ok_or_else(|| invalid("invalid WebP chunk length"))?;
                if pos > bytes.len() { return Err(invalid("invalid WebP chunk length")); }
            }
        }
        ImageFormat::Jpeg => {
            // MPF identifies multi-picture JPEG, which a single-image decoder would flatten.
            let mut pos = 2usize;
            while bytes.get(pos) == Some(&0xff) {
                while bytes.get(pos) == Some(&0xff) { pos += 1; }
                let Some(&marker) = bytes.get(pos) else { break };
                pos += 1;
                if marker == 0xda || marker == 0xd9 { break; }
                if marker == 0x01 || (0xd0..=0xd7).contains(&marker) { continue; }
                let Some(length) = bytes.get(pos..pos + 2) else { break };
                let length = u16::from_be_bytes([length[0], length[1]]) as usize;
                if length < 2 || pos + length > bytes.len() { break; }
                if marker == 0xe2 && bytes.get(pos + 2..pos + 6) == Some(b"MPF\0") {
                    return Err(invalid("multi-picture JPEG images are not supported"));
                }
                pos += length;
            }
        }
        ImageFormat::Gif => reject_animated_gif(bytes)?,
        ImageFormat::Tiff => reject_multipage_tiff(bytes)?,
        ImageFormat::Bmp | ImageFormat::Ico | ImageFormat::Pnm | ImageFormat::Qoi => {}
        _ => unreachable!(),
    }
    Ok(())
}

fn reject_animated_gif(bytes: &[u8]) -> CoreResult<()> {
    if bytes.len() < 13 || (!bytes.starts_with(b"GIF87a") && !bytes.starts_with(b"GIF89a")) {
        return Err(invalid("invalid GIF header"));
    }
    let mut pos = 13usize;
    let packed = bytes[10];
    if packed & 0x80 != 0 {
        let gct_len = 3usize << ((packed & 0x07) + 1);
        pos = pos.checked_add(gct_len).ok_or_else(|| invalid("invalid GIF color table"))?;
        if pos > bytes.len() {
            return Err(invalid("invalid GIF color table"));
        }
    }
    let mut frames = 0usize;
    while let Some(&introducer) = bytes.get(pos) {
        pos += 1;
        match introducer {
            0x3b => break, // Trailer
            0x21 => {
                // Extension block: skip label byte + sub-blocks.
                pos = pos.checked_add(1).ok_or_else(|| invalid("invalid GIF extension"))?;
                if pos > bytes.len() {
                    return Err(invalid("invalid GIF extension"));
                }
                pos = skip_gif_sub_blocks(bytes, pos)?;
            }
            0x2c => {
                // Image descriptor
                frames += 1;
                if frames > 1 {
                    return Err(invalid("animated GIF images are not supported"));
                }
                let descriptor = bytes
                    .get(pos..pos.saturating_add(9))
                    .ok_or_else(|| invalid("invalid GIF image descriptor"))?;
                let local_packed = descriptor[8];
                pos += 9;
                if local_packed & 0x80 != 0 {
                    let lct_len = 3usize << ((local_packed & 0x07) + 1);
                    pos = pos.checked_add(lct_len).ok_or_else(|| invalid("invalid GIF color table"))?;
                    if pos > bytes.len() {
                        return Err(invalid("invalid GIF color table"));
                    }
                }
                // LZW minimum code size + sub-blocks
                pos = pos.checked_add(1).ok_or_else(|| invalid("invalid GIF image data"))?;
                if pos > bytes.len() {
                    return Err(invalid("invalid GIF image data"));
                }
                pos = skip_gif_sub_blocks(bytes, pos)?;
            }
            0x00 => continue,
            _ => break,
        }
    }
    Ok(())
}

fn skip_gif_sub_blocks(bytes: &[u8], mut pos: usize) -> CoreResult<usize> {
    loop {
        let Some(&size) = bytes.get(pos) else {
            return Err(invalid("truncated GIF sub-block"));
        };
        pos += 1;
        if size == 0 {
            return Ok(pos);
        }
        pos = pos
            .checked_add(usize::from(size))
            .ok_or_else(|| invalid("invalid GIF sub-block length"))?;
        if pos > bytes.len() {
            return Err(invalid("truncated GIF sub-block"));
        }
    }
}

fn reject_multipage_tiff(bytes: &[u8]) -> CoreResult<()> {
    if bytes.len() < 8 {
        return Err(invalid("invalid TIFF header"));
    }
    let little_endian = match &bytes[..2] {
        b"II" => true,
        b"MM" => false,
        _ => return Err(invalid("invalid TIFF byte order")),
    };
    let read_u16 = |slice: &[u8]| -> u16 {
        let arr: [u8; 2] = slice.try_into().unwrap();
        if little_endian { u16::from_le_bytes(arr) } else { u16::from_be_bytes(arr) }
    };
    let read_u32 = |slice: &[u8]| -> u32 {
        let arr: [u8; 4] = slice.try_into().unwrap();
        if little_endian { u32::from_le_bytes(arr) } else { u32::from_be_bytes(arr) }
    };
    let read_u64 = |slice: &[u8]| -> u64 {
        let arr: [u8; 8] = slice.try_into().unwrap();
        if little_endian { u64::from_le_bytes(arr) } else { u64::from_be_bytes(arr) }
    };
    let magic = read_u16(&bytes[2..4]);
    match magic {
        42 => {
            let offset = read_u32(&bytes[4..8]) as usize;
            let count_bytes = bytes
                .get(offset..offset.saturating_add(2))
                .ok_or_else(|| invalid("invalid TIFF IFD offset"))?;
            let entries = usize::from(read_u16(count_bytes));
            let next_pos = offset
                .checked_add(2)
                .and_then(|p| p.checked_add(entries.checked_mul(12)?))
                .ok_or_else(|| invalid("invalid TIFF IFD size"))?;
            let next_bytes = bytes
                .get(next_pos..next_pos.saturating_add(4))
                .ok_or_else(|| invalid("truncated TIFF IFD"))?;
            if read_u32(next_bytes) != 0 {
                return Err(invalid("multi-page TIFF images are not supported"));
            }
        }
        43 => {
            if bytes.len() < 16 {
                return Err(invalid("invalid BigTIFF header"));
            }
            let offset = usize::try_from(read_u64(&bytes[8..16]))
                .map_err(|_| invalid("invalid BigTIFF IFD offset"))?;
            let count_bytes = bytes
                .get(offset..offset.saturating_add(8))
                .ok_or_else(|| invalid("invalid BigTIFF IFD offset"))?;
            let entries = usize::try_from(read_u64(count_bytes))
                .map_err(|_| invalid("invalid BigTIFF IFD size"))?;
            let next_pos = offset
                .checked_add(8)
                .and_then(|p| p.checked_add(entries.checked_mul(20)?))
                .ok_or_else(|| invalid("invalid BigTIFF IFD size"))?;
            let next_bytes = bytes
                .get(next_pos..next_pos.saturating_add(8))
                .ok_or_else(|| invalid("truncated BigTIFF IFD"))?;
            if read_u64(next_bytes) != 0 {
                return Err(invalid("multi-page TIFF images are not supported"));
            }
        }
        _ => return Err(invalid("invalid TIFF magic number")),
    }
    Ok(())
}

struct BoundedWriter { inner: Cursor<Vec<u8>>, max: usize }
impl Write for BoundedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.inner.position().saturating_add(buf.len() as u64) > self.max as u64 {
            return Err(io::Error::new(io::ErrorKind::FileTooLarge, "encoded image exceeds limit"));
        }
        self.inner.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> { self.inner.flush() }
}
impl Seek for BoundedWriter {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> { self.inner.seek(pos) }
}

fn decode_image(bytes: &[u8], format: ImageFormat) -> CoreResult<DynamicImage> {
    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    let mut limits = Limits::default();
    limits.max_alloc = Some(MAX_PIXELS * 8);
    reader.limits(limits);
    match reader.decode() {
        Ok(image) => Ok(image),
        Err(image::ImageError::Limits(err))
            if matches!(err.kind(), image::error::LimitErrorKind::Unsupported { .. }) =>
        {
            // Dimensions (<= MAX_PIXELS) and input bytes (<= MAX_INPUT) were already enforced above.
            let mut fallback = ImageReader::with_format(Cursor::new(bytes), format);
            fallback.no_limits();
            fallback
                .decode()
                .map_err(|_| invalid("invalid or unsupported image data"))
        }
        Err(_) => Err(invalid("invalid or unsupported image data")),
    }
}

fn scaled_dims(width: u32, height: u32, scale: f64) -> (u32, u32) {
    (
        (f64::from(width) * scale).round().max(1.0) as u32,
        (f64::from(height) * scale).round().max(1.0) as u32,
    )
}

fn claimed_mime_matches(claimed: &str, format: ImageFormat) -> bool {
    let base = claimed
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match format {
        ImageFormat::Png => matches!(base.as_str(), "image/png" | "image/x-png"),
        ImageFormat::Jpeg => matches!(base.as_str(), "image/jpeg" | "image/jpg"),
        ImageFormat::WebP => base == "image/webp",
        ImageFormat::Gif => base == "image/gif",
        ImageFormat::Bmp => matches!(base.as_str(), "image/bmp" | "image/x-ms-bmp" | "image/x-bmp"),
        ImageFormat::Tiff => matches!(base.as_str(), "image/tiff" | "image/tif"),
        ImageFormat::Ico => matches!(
            base.as_str(),
            "image/x-icon" | "image/vnd.microsoft.icon" | "image/ico"
        ),
        ImageFormat::Pnm => matches!(
            base.as_str(),
            "image/x-portable-anymap"
                | "image/x-portable-bitmap"
                | "image/x-portable-graymap"
                | "image/x-portable-pixmap"
                | "image/x-portable-arbitrarymap"
        ),
        ImageFormat::Qoi => base == "image/qoi",
        _ => false,
    }
}

fn normalize_one(bytes: &[u8], claimed: Option<&str>, budget: usize) -> CoreResult<(String, Option<Vec<u8>>)> {
    if bytes.len() > MAX_INPUT { return Err(limit("image input bytes", MAX_INPUT)); }
    let format = image::guess_format(bytes).map_err(|_| invalid("unsupported or unrecognized image format"))?;
    let (wire_native_mime, encode_format, encode_mime) = match format {
        ImageFormat::Png => (Some("image/png"), ImageFormat::Png, "image/png"),
        ImageFormat::Jpeg => (Some("image/jpeg"), ImageFormat::Jpeg, "image/jpeg"),
        ImageFormat::WebP => (Some("image/webp"), ImageFormat::WebP, "image/webp"),
        ImageFormat::Gif => (Some("image/gif"), ImageFormat::Png, "image/png"),
        ImageFormat::Bmp
        | ImageFormat::Tiff
        | ImageFormat::Ico
        | ImageFormat::Pnm
        | ImageFormat::Qoi => (None, ImageFormat::Png, "image/png"),
        _ => return Err(invalid("only PNG, JPEG, WebP, GIF, BMP, TIFF, ICO, PNM, and QOI images are supported")),
    };
    if claimed.is_some_and(|claim| !claimed_mime_matches(claim, format)) {
        return Err(invalid("image MIME does not match its format"));
    }
    reject_animation(bytes, format)?;
    let reader = ImageReader::with_format(Cursor::new(bytes), format);
    let (width, height) = reader.into_dimensions().map_err(|_| invalid("invalid image dimensions"))?;
    if width == 0 || height == 0 || u64::from(width) * u64::from(height) > MAX_PIXELS {
        return Err(limit("image pixels", MAX_PIXELS as usize));
    }
    let mut image = decode_image(bytes, format)?;
    if let Some(native_mime) = wire_native_mime {
        if bytes.len() <= budget {
            return Ok((native_mime.to_owned(), None));
        }
    }
    let original_width = image.width();
    let original_height = image.height();
    let mut scale = 1.0f64;
    let mut dims = (original_width, original_height);
    loop {
        let mut output = BoundedWriter { inner: Cursor::new(Vec::new()), max: budget };
        if image.write_to(&mut output, encode_format).is_ok() {
            return Ok((encode_mime.to_owned(), Some(output.inner.into_inner())));
        }
        if dims == (1, 1) { return Err(invalid("image cannot be encoded within output limits")); }
        let previous = dims;
        loop {
            scale *= 0.75;
            dims = scaled_dims(original_width, original_height, scale);
            if dims != previous || dims == (1, 1) { break; }
        }
        drop(image);
        image = decode_image(bytes, format)?.resize_exact(dims.0, dims.1, FilterType::Triangle);
    }
}

fn decode_input(input: &ImageInput) -> CoreResult<(std::borrow::Cow<'_, [u8]>, Option<&str>)> {
    match input {
        ImageInput::Bytes { mime_type, bytes } => Ok((std::borrow::Cow::Borrowed(bytes.as_ref()), mime_type.as_deref())),
        ImageInput::Inline(image) => {
            if image.data_base64.len() > ((MAX_INPUT + 2) / 3) * 4 {
                return Err(limit("image input bytes", MAX_INPUT));
            }
            let bytes = STANDARD.decode(&image.data_base64).map_err(|_| invalid("invalid padded base64 image data"))?;
            Ok((std::borrow::Cow::Owned(bytes), Some(image.mime_type.as_str())))
        }
    }
}

pub(crate) fn normalize_images(images: &[ImageInput]) -> CoreResult<Vec<ImageAttachment>> {
    normalize_images_bounded(images, MAX_IMAGE, MAX_TOTAL, |_| {})
}

// Retained encoded outputs never exceed max_total; only the image currently worked on is transiently larger.
fn normalize_images_bounded<'a>(
    images: &'a [ImageInput],
    max_image: usize,
    max_total: usize,
    mut observe: impl FnMut(usize),
) -> CoreResult<Vec<ImageAttachment>> {
    if images.len() > MAX_IMAGES { return Err(limit("images per message", MAX_IMAGES)); }
    let share = max_total / images.len().max(1);
    let mut encoded: Vec<(String, std::borrow::Cow<'a, [u8]>)> = Vec::with_capacity(images.len());
    let mut total = 0usize;
    let mut overflow = false;
    for input in images {
        let (original, claimed) = decode_input(input)?;
        let (mut mime, mut normalized) = normalize_one(&original, claimed, max_image)?;
        let single_len = normalized.as_ref().map_or(original.len(), Vec::len);
        if overflow || total + single_len > max_total {
            overflow = true;
            for (retained_index, (retained_mime, retained)) in encoded.iter_mut().enumerate() {
                if retained.len() <= share { continue; }
                let (original, _) = decode_input(&images[retained_index])?;
                let (new_mime, maybe_resized) = normalize_one(&original, None, share)?;
                if let Some(resized) = maybe_resized {
                    let old_len = retained.len();
                    *retained_mime = new_mime;
                    *retained = std::borrow::Cow::Owned(resized);
                    total = total - old_len + retained.len();
                }
            }
            if normalized.as_ref().map_or(original.len(), Vec::len) > share {
                let (new_mime, maybe_resized) = normalize_one(&original, None, share)?;
                if let Some(resized) = maybe_resized {
                    mime = new_mime;
                    normalized = Some(resized);
                }
            }
        }
        let bytes = match normalized {
            Some(encoded) => std::borrow::Cow::Owned(encoded),
            None => original,
        };
        total += bytes.len();
        encoded.push((mime, bytes));
        observe(total);
    }
    Ok(encoded.into_iter().map(|(mime_type, bytes)| ImageAttachment {
        mime_type, data_base64: STANDARD.encode(bytes.as_ref()),
    }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{ImageBuffer, Rgb};

    fn fixture(format: ImageFormat, width: u32, height: u32) -> Vec<u8> {
        let mut state = 1u32;
        let image = ImageBuffer::from_fn(width, height, |_, _| {
            let mut next = || {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            };
            Rgb([next(), next(), next()])
        });
        let mut out = Cursor::new(Vec::new());
        DynamicImage::ImageRgb8(image).write_to(&mut out, format).unwrap();
        out.into_inner()
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = u32::MAX;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 != 0 { (crc >> 1) ^ 0xedb8_8320 } else { crc >> 1 };
            }
        }
        !crc
    }

    fn png_chunk(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
        let mut chunk = Vec::with_capacity(12 + data.len());
        chunk.extend_from_slice(&(data.len() as u32).to_be_bytes());
        chunk.extend_from_slice(kind);
        chunk.extend_from_slice(data);
        let crc = crc32(&chunk[4..]);
        chunk.extend_from_slice(&crc.to_be_bytes());
        chunk
    }

    fn png_chunks(png: &[u8]) -> Vec<([u8; 4], &[u8])> {
        let mut chunks = Vec::new();
        let mut pos = 8;
        while pos + 12 <= png.len() {
            let size = u32::from_be_bytes(png[pos..pos + 4].try_into().unwrap()) as usize;
            let kind: [u8; 4] = png[pos + 4..pos + 8].try_into().unwrap();
            chunks.push((kind, &png[pos + 8..pos + 8 + size]));
            pos += 12 + size;
        }
        chunks
    }

    fn png_with_dimensions(width: u32, height: u32) -> Vec<u8> {
        let mut png = fixture(ImageFormat::Png, 2, 2);
        assert_eq!(&png[12..16], b"IHDR");
        png[16..20].copy_from_slice(&width.to_be_bytes());
        png[20..24].copy_from_slice(&height.to_be_bytes());
        let crc = crc32(&png[12..29]);
        png[29..33].copy_from_slice(&crc.to_be_bytes());
        png
    }

    fn animated_png() -> Vec<u8> {
        let base = fixture(ImageFormat::Png, 1, 1);
        let chunks = png_chunks(&base);
        let ihdr = chunks.iter().find(|entry| entry.0 == *b"IHDR").expect("IHDR").1;
        let idat: Vec<u8> = chunks.iter().filter(|entry| entry.0 == *b"IDAT")
            .flat_map(|entry| entry.1.iter().copied()).collect();
        let frame_control = |sequence: u32| {
            let mut data = Vec::with_capacity(26);
            data.extend_from_slice(&sequence.to_be_bytes());
            data.extend_from_slice(&1u32.to_be_bytes());
            data.extend_from_slice(&1u32.to_be_bytes());
            data.extend_from_slice(&0u32.to_be_bytes());
            data.extend_from_slice(&0u32.to_be_bytes());
            data.extend_from_slice(&1u16.to_be_bytes());
            data.extend_from_slice(&2u16.to_be_bytes());
            data.push(0);
            data.push(0);
            png_chunk(b"fcTL", &data)
        };
        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        png.extend_from_slice(&png_chunk(b"IHDR", ihdr));
        let mut actl = Vec::with_capacity(8);
        actl.extend_from_slice(&2u32.to_be_bytes());
        actl.extend_from_slice(&0u32.to_be_bytes());
        png.extend_from_slice(&png_chunk(b"acTL", &actl));
        png.extend_from_slice(&frame_control(0));
        png.extend_from_slice(&png_chunk(b"IDAT", &idat));
        png.extend_from_slice(&frame_control(1));
        let mut fdat = Vec::with_capacity(4 + idat.len());
        fdat.extend_from_slice(&2u32.to_be_bytes());
        fdat.extend_from_slice(&idat);
        png.extend_from_slice(&png_chunk(b"fdAT", &fdat));
        png.extend_from_slice(&png_chunk(b"IEND", &[]));
        png
    }

    fn riff_chunk(fourcc: &[u8; 4], data: &[u8]) -> Vec<u8> {
        let mut chunk = Vec::with_capacity(8 + data.len() + (data.len() & 1));
        chunk.extend_from_slice(fourcc);
        chunk.extend_from_slice(&(data.len() as u32).to_le_bytes());
        chunk.extend_from_slice(data);
        if data.len() & 1 != 0 { chunk.push(0); }
        chunk
    }

    fn animated_webp() -> Vec<u8> {
        let base = fixture(ImageFormat::WebP, 2, 2);
        let mut pos = 12;
        let (fourcc, frame) = loop {
            assert!(pos + 8 <= base.len(), "WebP fixture has no frame chunk");
            let kind: [u8; 4] = base[pos..pos + 4].try_into().unwrap();
            let size = u32::from_le_bytes(base[pos + 4..pos + 8].try_into().unwrap()) as usize;
            let data = &base[pos + 8..pos + 8 + size];
            if &kind == b"VP8 " || &kind == b"VP8L" { break (kind, data); }
            pos += 8 + size + (size & 1);
        };
        let mut vp8x = Vec::with_capacity(10);
        vp8x.extend_from_slice(&[0x02, 0, 0, 0]);
        vp8x.extend_from_slice(&[1, 0, 0]);
        vp8x.extend_from_slice(&[1, 0, 0]);
        let mut body = Vec::new();
        body.extend_from_slice(&riff_chunk(b"VP8X", &vp8x));
        body.extend_from_slice(&riff_chunk(b"ANIM", &[0, 0, 0, 0, 0, 0]));
        for _ in 0..2 {
            let mut frame_data = Vec::new();
            frame_data.extend_from_slice(&[0, 0, 0]);
            frame_data.extend_from_slice(&[0, 0, 0]);
            frame_data.extend_from_slice(&[1, 0, 0]);
            frame_data.extend_from_slice(&[1, 0, 0]);
            frame_data.extend_from_slice(&[10, 0, 0]);
            frame_data.push(0);
            frame_data.extend_from_slice(&riff_chunk(&fourcc, frame));
            body.extend_from_slice(&riff_chunk(b"ANMF", &frame_data));
        }
        let mut webp = Vec::with_capacity(12 + body.len());
        webp.extend_from_slice(b"RIFF");
        webp.extend_from_slice(&((4 + body.len()) as u32).to_le_bytes());
        webp.extend_from_slice(b"WEBP");
        webp.extend_from_slice(&body);
        webp
    }

    fn multi_picture_jpeg() -> Vec<u8> {
        let base = fixture(ImageFormat::Jpeg, 2, 2);
        let mpf = b"MPF\0MM\x00\x2a\x00\x00\x00\x08";
        let mut jpeg = Vec::with_capacity(base.len() + 4 + mpf.len());
        jpeg.extend_from_slice(&base[..2]);
        jpeg.extend_from_slice(&[0xff, 0xe2]);
        jpeg.extend_from_slice(&((mpf.len() + 2) as u16).to_be_bytes());
        jpeg.extend_from_slice(mpf);
        jpeg.extend_from_slice(&base[2..]);
        jpeg
    }

    fn jpeg_with_dimensions(width: u16, height: u16) -> Vec<u8> {
        let mut jpeg = fixture(ImageFormat::Jpeg, 2, 2);
        let mut pos = 2;
        while jpeg.get(pos) == Some(&0xff) {
            while jpeg.get(pos) == Some(&0xff) { pos += 1; }
            let marker = *jpeg.get(pos).expect("jpeg marker");
            pos += 1;
            if marker == 0xda || marker == 0xd9 { break; }
            if marker == 0x01 || (0xd0..=0xd7).contains(&marker) { continue; }
            let length = u16::from_be_bytes(
                jpeg.get(pos..pos + 2).expect("jpeg segment length").try_into().unwrap()
            ) as usize;
            if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
                jpeg[pos + 3..pos + 5].copy_from_slice(&height.to_be_bytes());
                jpeg[pos + 5..pos + 7].copy_from_slice(&width.to_be_bytes());
                return jpeg;
            }
            pos += length;
        }
        panic!("jpeg fixture has no SOF marker");
    }

    #[test]
    fn oversized_dimension_headers_fail_before_pixel_allocation() {
        let cases = [
            ("png", png_with_dimensions(65_535, 65_535)),
            ("jpeg", jpeg_with_dimensions(u16::MAX, u16::MAX)),
        ];
        for (format, bytes) in cases {
            let error = normalize_one(&bytes, None, MAX_IMAGE).expect_err(format);
            match error {
                CoreError::LimitExceeded { resource, limit } => {
                    assert_eq!(resource, "image pixels", "{format}");
                    assert_eq!(limit, MAX_PIXELS as usize, "{format}");
                }
                other => panic!("{format}: expected image pixel limit, got {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_real_animated_and_multi_picture_inputs() {
        let cases = [
            ("png", animated_png(), "image normalization: animated PNG images are not supported"),
            ("webp", animated_webp(), "image normalization: animated WebP images are not supported"),
            ("jpeg", multi_picture_jpeg(), "image normalization: multi-picture JPEG images are not supported"),
        ];
        for (format, bytes, expected) in cases {
            let error = normalize_one(&bytes, None, MAX_IMAGE).expect_err(format);
            assert_eq!(error.to_string(), expected, "{format}");
        }
    }

    #[test]
    fn formats_inputs_and_validation() {
        for (format, mime) in [(ImageFormat::Png, "image/png"), (ImageFormat::Jpeg, "image/jpeg"), (ImageFormat::WebP, "image/webp")] {
            let bytes = fixture(format, 4, 3);
            let inputs = [
                ImageInput::Bytes { mime_type: None, bytes: bytes.clone().into() },
                ImageInput::Inline(ImageAttachment { mime_type: mime.into(), data_base64: STANDARD.encode(&bytes) }),
            ];
            let result = normalize_images(&inputs).unwrap();
            assert_eq!(result.len(), 2);
            for output in result {
                assert_eq!(output.mime_type, mime);
                assert_eq!(STANDARD.decode(output.data_base64).unwrap(), bytes);
            }
            assert!(normalize_images(&[ImageInput::Bytes { mime_type: Some("image/wrong".into()), bytes: bytes.into() }]).is_err());
        }
        assert!(normalize_images(&[ImageInput::Inline(ImageAttachment { mime_type: "image/png".into(), data_base64: "%%%".into() })]).is_err());
        assert!(normalize_images(&[ImageInput::Bytes { mime_type: None, bytes: b"not an image".as_slice().into() }]).is_err());
        assert!(normalize_images(&vec![ImageInput::Bytes { mime_type: None, bytes: Vec::new().into() }; MAX_IMAGES + 1]).is_err());
        assert!(normalize_images(&[ImageInput::Bytes { mime_type: None, bytes: vec![0; MAX_INPUT + 1].into() }]).is_err());
    }

    #[test]
    fn rejects_animation_and_malformed_images_atomically() {
        let good = fixture(ImageFormat::Png, 2, 2);
        let mut animated = good.clone();
        animated.splice(8..8, [0, 0, 0, 0, b'a', b'c', b'T', b'L', 0, 0, 0, 0]);
        let inputs = [
            ImageInput::Bytes { mime_type: None, bytes: good.clone().into() },
            ImageInput::Bytes { mime_type: None, bytes: animated.into() },
        ];
        assert!(normalize_images(&inputs).is_err());
        assert!(normalize_images(&[ImageInput::Bytes { mime_type: None, bytes: good[..20].into() }]).is_err());
        let mut webp = fixture(ImageFormat::WebP, 2, 2);
        webp.splice(12..12, [b'A', b'N', b'I', b'M', 0, 0, 0, 0]);
        assert!(normalize_images(&[ImageInput::Bytes { mime_type: None, bytes: webp.into() }]).is_err());
    }

    #[test]
    fn narrow_and_transposed_images_preserve_aspect_on_downsize() {
        for (width, height) in [(800u32, 80u32), (80, 800)] {
            let bytes = fixture(ImageFormat::Png, width, height);
            let (_, normalized) = normalize_one(&bytes, None, 1500).unwrap();
            let output = normalized.expect("narrow fixture must shrink");
            assert!(output.len() <= 1500);
            let image = image::load_from_memory(&output).unwrap();
            assert!(image.width() < width && image.height() < height);
            let cross = (f64::from(image.width()) * f64::from(height)
                - f64::from(width) * f64::from(image.height())).abs();
            assert!(cross <= 0.5 * f64::from(width + height), "{width}x{height} drifted to {}x{}", image.width(), image.height());
        }
    }

    #[test]
    fn aggregate_overflow_keeps_aspect_caps_and_bounded_retention() {
        let wide = fixture(ImageFormat::Png, 800, 80);
        let tall = fixture(ImageFormat::Png, 80, 800);
        let small = fixture(ImageFormat::Png, 4, 3);
        let (max_image, max_total) = (40_000usize, 60_000usize);
        assert!(wide.len() > max_image && tall.len() > max_image);
        let inputs = [
            ImageInput::Bytes { mime_type: None, bytes: wide.into() },
            ImageInput::Bytes { mime_type: None, bytes: tall.into() },
            ImageInput::Bytes { mime_type: None, bytes: small.clone().into() },
        ];
        let mut peak = 0usize;
        let result = normalize_images_bounded(&inputs, max_image, max_total, |retained| peak = peak.max(retained)).unwrap();
        assert!(peak <= max_total);
        let share = max_total / inputs.len();
        let mut total = 0;
        for (index, output) in result.into_iter().enumerate() {
            let bytes = STANDARD.decode(output.data_base64).unwrap();
            total += bytes.len();
            assert!(bytes.len() <= max_image);
            if index == 2 {
                assert_eq!(bytes, small);
                continue;
            }
            assert!(bytes.len() <= share);
            let image = image::load_from_memory(&bytes).unwrap();
            let (width, height) = if index == 0 { (800u32, 80u32) } else { (80, 800) };
            assert!(image.width() < width && image.height() < height);
            let cross = (f64::from(image.width()) * f64::from(height)
                - f64::from(width) * f64::from(image.height())).abs();
            assert!(cross <= 0.5 * f64::from(width + height), "{width}x{height} drifted to {}x{}", image.width(), image.height());
        }
        assert!(total <= max_total);
    }

    #[test]
    fn extended_formats_normalize_and_reject_multiframe_gif_and_tiff() {
        // Static GIF stays image/gif when within budget.
        let gif = fixture(ImageFormat::Gif, 4, 3);
        let gif_out = normalize_images(&[ImageInput::Bytes {
            mime_type: Some("image/gif".into()),
            bytes: gif.clone().into(),
        }])
        .unwrap();
        assert_eq!(gif_out[0].mime_type, "image/gif");
        assert_eq!(STANDARD.decode(&gif_out[0].data_base64).unwrap(), gif);

        // Animated GIF (two image descriptors before trailer) is rejected.
        let mut animated_gif = gif.clone();
        let trailer = animated_gif.pop().unwrap();
        assert_eq!(trailer, 0x3b);
        animated_gif.extend_from_slice(&[0x2c, 0, 0, 0, 0, 1, 0, 1, 0, 0, 2, 0, 0x3b]);
        let err = normalize_one(&animated_gif, None, MAX_IMAGE).unwrap_err();
        assert_eq!(err.to_string(), "image normalization: animated GIF images are not supported");

        // BMP, TIFF, ICO, PNM, and QOI transcode cleanly to image/png.
        for (format, claim) in [
            (ImageFormat::Bmp, "image/x-ms-bmp"),
            (ImageFormat::Tiff, "image/tiff"),
            (ImageFormat::Ico, "image/vnd.microsoft.icon"),
            (ImageFormat::Pnm, "image/x-portable-pixmap"),
            (ImageFormat::Qoi, "image/qoi"),
        ] {
            let bytes = if format == ImageFormat::Ico {
                let mut out = Cursor::new(Vec::new());
                let rgba = image::RgbaImage::from_fn(4, 3, |x, y| {
                    image::Rgba([(x * 40) as u8, (y * 60) as u8, 128, 255])
                });
                DynamicImage::ImageRgba8(rgba).write_to(&mut out, ImageFormat::Ico).unwrap();
                out.into_inner()
            } else {
                fixture(format, 4, 3)
            };
            let result = normalize_images(&[ImageInput::Bytes {
                mime_type: Some(claim.into()),
                bytes: bytes.into(),
            }])
            .unwrap_or_else(|e| panic!("{format:?}: {e}"));
            assert_eq!(result.len(), 1, "{format:?}");
            assert_eq!(result[0].mime_type, "image/png", "{format:?}");
            let decoded_bytes = STANDARD.decode(&result[0].data_base64).unwrap();
            assert_eq!(image::guess_format(&decoded_bytes).unwrap(), ImageFormat::Png, "{format:?}");
            let img = image::load_from_memory(&decoded_bytes).unwrap();
            assert_eq!((img.width(), img.height()), (4, 3), "{format:?}");
        }

        // JPEG alias image/jpg is accepted.
        let jpeg = fixture(ImageFormat::Jpeg, 4, 3);
        let jpeg_out = normalize_images(&[ImageInput::Bytes {
            mime_type: Some("IMAGE/JPG; charset=binary".into()),
            bytes: jpeg.into(),
        }])
        .unwrap();
        assert_eq!(jpeg_out[0].mime_type, "image/jpeg");

        // Multi-page TIFF (non-zero next_ifd_offset) is rejected before decoding.
        let mut tiff = fixture(ImageFormat::Tiff, 4, 3);
        let le = &tiff[..2] == b"II";
        let offset = if le {
            u32::from_le_bytes(tiff[4..8].try_into().unwrap()) as usize
        } else {
            u32::from_be_bytes(tiff[4..8].try_into().unwrap()) as usize
        };
        let entries = if le {
            u16::from_le_bytes(tiff[offset..offset + 2].try_into().unwrap()) as usize
        } else {
            u16::from_be_bytes(tiff[offset..offset + 2].try_into().unwrap()) as usize
        };
        let next_pos = offset + 2 + entries * 12;
        let fake_next = if le { 8u32.to_le_bytes() } else { 8u32.to_be_bytes() };
        tiff[next_pos..next_pos + 4].copy_from_slice(&fake_next);
        let err = normalize_one(&tiff, None, MAX_IMAGE).unwrap_err();
        assert_eq!(err.to_string(), "image normalization: multi-page TIFF images are not supported");
    }
}
