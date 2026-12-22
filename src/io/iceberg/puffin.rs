//! Puffin files (https://iceberg.apache.org/puffin-spec/): a table's statistics, as blobs followed by a footer that
//! describes them in JSON.
//!
//! ```text
//! PFA1 | blob | blob | ... | PFA1 | footer JSON | its length (u32 LE) | flags (4 bytes) | PFA1
//! ```

use std::collections::BTreeMap;
use std::io::Read;

use serde::{Deserialize, Serialize};

const MAGIC: &[u8; 4] = b"PFA1";

/// The flag, in the footer's first flags byte, of a footer compressed with LZ4.
const FOOTER_COMPRESSED: u8 = 1;

/// What the footer says of one blob.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct BlobMetadata {
    #[serde(rename = "type")]
    pub(crate) kind: String,
    pub(crate) fields: Vec<i32>,
    pub(crate) snapshot_id: i64,
    pub(crate) sequence_number: i64,
    /// Where the blob's bytes are in the file, set as the file is written.
    #[serde(default)]
    pub(crate) offset: u64,
    #[serde(default)]
    pub(crate) length: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compression_codec: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) properties: BTreeMap<String, String>,
}

/// One blob: what the footer says of it, and its bytes as they are stored, compressed as `compression_codec` says.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Blob {
    pub(crate) metadata: BlobMetadata,
    pub(crate) bytes: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Footer {
    blobs: Vec<BlobMetadata>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    properties: BTreeMap<String, String>,
}

/// A Puffin file as written: its bytes, the size of its footer, and its blobs with their places set.
pub(crate) struct File {
    pub(crate) bytes: Vec<u8>,
    pub(crate) footer_bytes: u64,
    pub(crate) blobs: Vec<BlobMetadata>,
}

/// A Puffin file as read: its blobs, each as it is stored, and its footer's properties.
pub(crate) struct Contents {
    pub(crate) blobs: Vec<Blob>,
    pub(crate) properties: BTreeMap<String, String>,
}

/// A file of `blobs` with `properties` in its footer, which is uncompressed.
pub(crate) fn write(blobs: Vec<Blob>, mut properties: BTreeMap<String, String>) -> File {
    let mut bytes = MAGIC.to_vec();
    let mut placed = Vec::with_capacity(blobs.len());
    for Blob {
        mut metadata,
        bytes: blob,
    } in blobs
    {
        metadata.offset = bytes.len() as u64;
        metadata.length = blob.len() as u64;
        bytes.extend(blob);
        placed.push(metadata);
    }
    properties.insert(
        "created-by".to_string(),
        format!("smeltr {}", env!("CARGO_PKG_VERSION")),
    );
    let footer = Footer {
        blobs: placed,
        properties,
    };
    let payload = serde_json::to_vec(&footer).expect("a footer of strings and numbers");
    let start = bytes.len();
    bytes.extend(MAGIC);
    let length = u32::try_from(payload.len()).expect("a footer of fewer than 4 GiB");
    bytes.extend(payload);
    bytes.extend(length.to_le_bytes());
    bytes.extend([0; 4]);
    bytes.extend(MAGIC);
    File {
        footer_bytes: (bytes.len() - start) as u64,
        blobs: footer.blobs,
        bytes,
    }
}

/// The Puffin file `bytes`.
pub(crate) fn read(bytes: &[u8]) -> Result<Contents, String> {
    let end = bytes.len();
    if end < 2 * MAGIC.len() + 12 || &bytes[..4] != MAGIC || &bytes[end - 4..] != MAGIC {
        return Err("it is no Puffin file: its magic is missing".into());
    }
    let flags = &bytes[end - 8..end - 4];
    let length = u32::from_le_bytes(bytes[end - 12..end - 8].try_into().expect("4 bytes")) as usize;
    let start = (end - 12)
        .checked_sub(length)
        .filter(|&s| s >= 8)
        .ok_or("its footer is longer than the file")?;
    if &bytes[start - 4..start] != MAGIC {
        return Err("its footer's magic is missing".into());
    }
    let payload = &bytes[start..end - 12];
    let payload = match flags[0] & FOOTER_COMPRESSED {
        0 => payload.to_vec(),
        _ => decompress("lz4", payload)?,
    };
    let footer: Footer = serde_json::from_slice(&payload).map_err(|e| format!("its footer: {e}"))?;
    let blobs = (footer.blobs.into_iter())
        .map(|metadata| {
            let at = usize::try_from(metadata.offset).ok();
            let blob = at
                .zip(usize::try_from(metadata.length).ok())
                .and_then(|(at, length)| bytes.get(at..at.checked_add(length)?))
                .ok_or_else(|| format!("its {} blob is outside the file", metadata.kind))?;
            Ok(Blob {
                bytes: blob.to_vec(),
                metadata,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(Contents {
        blobs,
        properties: footer.properties,
    })
}

/// `blob`'s bytes uncompressed.
pub(crate) fn uncompressed(blob: &Blob) -> Result<Vec<u8>, String> {
    match blob.metadata.compression_codec.as_deref() {
        None => Ok(blob.bytes.clone()),
        Some(codec) => decompress(codec, &blob.bytes),
    }
}

/// `bytes` uncompressed with `codec`, one of the two the spec names.
fn decompress(codec: &str, bytes: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    match codec {
        "zstd" => zstd::stream::read::Decoder::new(bytes).and_then(|mut d| d.read_to_end(&mut out)),
        "lz4" => lz4_flex::frame::FrameDecoder::new(bytes).read_to_end(&mut out),
        other => return Err(format!("it compresses with {other}, which Puffin does not name")),
    }
    .map_err(|e| format!("decompressing {codec}: {e}"))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn blob(kind: &str, bytes: &[u8]) -> Blob {
        Blob {
            metadata: BlobMetadata {
                kind: kind.into(),
                fields: vec![1],
                snapshot_id: 7,
                sequence_number: 3,
                offset: 0,
                length: 0,
                compression_codec: None,
                properties: BTreeMap::from([("ndv".into(), "2".into())]),
            },
            bytes: bytes.to_vec(),
        }
    }

    #[test]
    fn a_written_file_reads_back_each_blob_at_its_place() {
        let named = BTreeMap::from([("k".to_string(), "v".to_string())]);
        let file = write(vec![blob("a", b"first"), blob("b", b"second")], named);
        assert_eq!(&file.bytes[..4], MAGIC);
        let read = read(&file.bytes).unwrap();
        assert_eq!(read.properties["k"], "v");
        assert!(read.properties["created-by"].starts_with("smeltr "));
        let read = read.blobs;
        assert_eq!(
            read.iter()
                .map(|b| (b.metadata.offset, b.bytes.as_slice()))
                .collect::<Vec<_>>(),
            vec![(4, &b"first"[..]), (9, &b"second"[..])]
        );
        assert_eq!(read.iter().map(|b| b.metadata.clone()).collect::<Vec<_>>(), file.blobs);
        // The footer is from its magic to the file's last byte.
        let footer_at = file.bytes.len() - file.footer_bytes as usize;
        assert_eq!((footer_at, &file.bytes[footer_at..footer_at + 4]), (15, &MAGIC[..]));
    }

    #[test]
    fn the_footer_holds_the_specs_field_names() {
        let file = write(vec![blob("apache-datasketches-theta-v1", b"x")], BTreeMap::new());
        let text = String::from_utf8_lossy(&file.bytes);
        for name in [
            "\"type\":",
            "\"fields\":",
            "\"snapshot-id\":",
            "\"sequence-number\":",
            "\"offset\":",
            "\"length\":",
        ] {
            assert!(text.contains(name), "{name} in {text}");
        }
    }

    #[test]
    fn a_compressed_footer_and_compressed_blobs_read_back() {
        let mut zstd_blob = blob("a", &zstd::encode_all(&b"hello"[..], 3).unwrap());
        zstd_blob.metadata.compression_codec = Some("zstd".into());
        let mut file = write(vec![zstd_blob], BTreeMap::new()).bytes;
        // Compress the footer with LZ4, as another writer may.
        let end = file.len();
        let length = u32::from_le_bytes(file[end - 12..end - 8].try_into().unwrap()) as usize;
        let payload = file[end - 12 - length..end - 12].to_vec();
        let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
        encoder.write_all(&payload).unwrap();
        let compressed = encoder.finish().unwrap();
        file.truncate(end - 12 - length);
        file.extend(&compressed);
        file.extend((compressed.len() as u32).to_le_bytes());
        file.extend([FOOTER_COMPRESSED, 0, 0, 0]);
        file.extend(MAGIC);
        let read = read(&file).unwrap().blobs;
        assert_eq!(uncompressed(&read[0]).unwrap(), b"hello");
    }

    #[test]
    fn a_file_that_is_cut_short_is_an_error() {
        let file = write(vec![blob("a", b"first")], BTreeMap::new()).bytes;
        assert!(read(&file[..file.len() - 1]).is_err());
        assert!(read(&file[4..]).is_err());
        assert!(read(b"PFA1PFA1").is_err());
    }
}
