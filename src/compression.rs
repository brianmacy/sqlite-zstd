//! Compression and decompression functions using Zstandard with marker byte protocol.
//!
//! This module handles smart compression with a marker byte that indicates whether
//! data is stored raw or compressed. Small strings are stored raw to avoid compression
//! overhead.

use rusqlite::ffi;
use std::io::Read;

/// Default compression level (zstd range is 1-22, 3 is default)
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 3;

/// Marker bytes for stored values
pub const MARKER_RAW: u8 = 0x00;
pub const MARKER_COMPRESSED: u8 = 0x01;

/// Minimum size threshold for compression (bytes). Strings smaller than this
/// are stored raw since compression overhead would outweigh benefits.
pub const MIN_COMPRESS_SIZE: usize = 64;

/// Compress text if beneficial, prepending marker byte.
/// Returns MARKER_RAW + raw bytes if compression isn't beneficial,
/// or MARKER_COMPRESSED + compressed bytes otherwise.
pub fn compress_with_marker(text: &str, level: i32) -> std::result::Result<Vec<u8>, String> {
    let bytes = text.as_bytes();

    // Skip compression for small strings
    if bytes.len() < MIN_COMPRESS_SIZE {
        let mut result = Vec::with_capacity(1 + bytes.len());
        result.push(MARKER_RAW);
        result.extend_from_slice(bytes);
        return Ok(result);
    }

    // Try compression
    let compressed =
        zstd::encode_all(bytes, level).map_err(|e| format!("zstd compression failed: {}", e))?;

    // Use compressed only if it's actually smaller (accounting for marker byte)
    if compressed.len() < bytes.len() {
        let mut result = Vec::with_capacity(1 + compressed.len());
        result.push(MARKER_COMPRESSED);
        result.extend_from_slice(&compressed);
        Ok(result)
    } else {
        let mut result = Vec::with_capacity(1 + bytes.len());
        result.push(MARKER_RAW);
        result.extend_from_slice(bytes);
        Ok(result)
    }
}

/// Why a stored value could not be turned back into text.
#[derive(Debug, PartialEq)]
pub enum DecompressError {
    /// It is longer than the connection allows a value to be
    TooBig,
    /// It is not what this extension writes
    Invalid(String),
}

impl From<DecompressError> for rusqlite::Error {
    fn from(error: DecompressError) -> Self {
        match error {
            DecompressError::TooBig => {
                rusqlite::Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_TOOBIG), None)
            }
            DecompressError::Invalid(message) => rusqlite::Error::UserFunctionError(message.into()),
        }
    }
}

/// Decompress a zstd frame (no marker byte), giving up once the text is longer than `max_len` bytes: a few stored bytes
/// can stand for gigabytes.
pub fn decompress(data: &[u8], max_len: usize) -> std::result::Result<String, DecompressError> {
    let failed =
        |e: std::io::Error| DecompressError::Invalid(format!("zstd decompression failed: {e}"));
    let mut text = Vec::new();
    zstd::Decoder::new(data)
        .map_err(failed)?
        .take(max_len as u64 + 1)
        .read_to_end(&mut text)
        .map_err(failed)?;
    if text.len() > max_len {
        return Err(DecompressError::TooBig);
    }
    String::from_utf8(text)
        .map_err(|e| DecompressError::Invalid(format!("decompressed data is not valid UTF-8: {e}")))
}

/// Whether a stored value starts like one that this extension compressed. Then it is damaged if it does not decompress.
pub fn is_compressed(data: &[u8]) -> bool {
    data.first() == Some(&MARKER_COMPRESSED)
        && data[1..].starts_with(&zstd::zstd_safe::MAGICNUMBER.to_le_bytes())
}

/// Decompress data with marker byte, to at most `max_len` bytes.
/// Handles both MARKER_RAW (returns as-is) and MARKER_COMPRESSED (decompresses).
pub fn decompress_with_marker(
    data: &[u8],
    max_len: usize,
) -> std::result::Result<String, DecompressError> {
    if data.is_empty() {
        return Err(DecompressError::Invalid("empty data".to_string()));
    }

    match data[0] {
        MARKER_RAW => String::from_utf8(data[1..].to_vec())
            .map_err(|e| DecompressError::Invalid(format!("invalid UTF-8 in raw data: {e}"))),
        MARKER_COMPRESSED => decompress(&data[1..], max_len),
        marker => Err(DecompressError::Invalid(format!(
            "unknown marker byte: 0x{marker:02x}"
        ))),
    }
}

/// Checks that a BLOB given by the user would not be read as a damaged or oversized compressed value.
pub fn check_blob(blob: &[u8], max_len: usize) -> std::result::Result<(), DecompressError> {
    if is_compressed(blob) {
        decompress_with_marker(blob, max_len)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compress_small_string() {
        let result = compress_with_marker("Hi", DEFAULT_COMPRESSION_LEVEL).unwrap();
        assert_eq!(result[0], MARKER_RAW);
        assert_eq!(&result[1..], b"Hi");
    }

    #[test]
    fn test_compress_large_string() {
        let large_text = "x".repeat(1000);
        let result = compress_with_marker(&large_text, DEFAULT_COMPRESSION_LEVEL).unwrap();
        assert_eq!(result[0], MARKER_COMPRESSED);
        assert!(result.len() < large_text.len());
    }

    #[test]
    fn test_roundtrip() {
        for text in &["Hi", "Hello, World!", &"x".repeat(1000)] {
            let compressed = compress_with_marker(text, DEFAULT_COMPRESSION_LEVEL).unwrap();
            let decompressed = decompress_with_marker(&compressed, usize::MAX - 1).unwrap();
            assert_eq!(&decompressed, *text);
        }
    }

    #[test]
    fn test_decompress_empty() {
        let result = decompress_with_marker(&[], 10);
        assert!(result.is_err());
    }

    #[test]
    fn test_decompress_text_that_is_not_utf8() {
        let mut compressed = vec![MARKER_COMPRESSED];
        compressed.extend(zstd::encode_all(&[0xFF_u8, 0xFE][..], 3).unwrap());
        for data in [vec![MARKER_RAW, 0xFF], compressed] {
            let error = decompress_with_marker(&data, 10).unwrap_err();
            assert!(
                matches!(&error, DecompressError::Invalid(m) if m.contains("UTF-8")),
                "{error:?}"
            );
        }
    }

    #[test]
    fn test_decompress_unknown_marker() {
        let result = decompress_with_marker(&[0xFF, 0x00, 0x00], 10);
        assert!(result.is_err());
    }
}
