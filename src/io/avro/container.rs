//! Avro's object container file: a header holding the schema and the codec, then blocks of values, each block its
//! count, its size, its values compressed by the codec, and the header's sync marker.
//!
//! ```mermaid
//! flowchart LR
//!   H["Obj 1 · metadata · sync"] --> B1["count · size · values · sync"] --> B2["…"]
//! ```
//!
//! Read, each value's bytes are handed on whole, and `AvroReader` reads them with the file's schema. Written, each
//! `take` is one block.

use std::cell::Cell;
use std::io::{BufRead, Read};
use std::sync::Arc;

use apache_avro::reader::datum::GenericDatumReader;
use parquet::file::metadata::ParquetMetaData;

use super::Parsed;
use super::row::RowSchema;
use crate::core::column::DataType;
use crate::core::time::DateTime;
use crate::format::row_value::RowValue;
use crate::io::OwnedRecord;
use crate::io::files::{FileEncoder, FileFormat, FileRow, Partition};
use crate::io::object_source::{Unheld, ZSTD_DECODER, zstd_frames};
use crate::io::other_keys::RowParts;
use crate::io::settings::{Compression, GzipLevel};
use crate::plan::config::{OtherKeys, Payload};

/// What every container file starts with.
const MAGIC: &[u8; 4] = b"Obj\x01";

/// How a container's blocks are compressed: its `avro.codec`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    Null,
    Deflate,
    Snappy,
    Zstandard,
}

impl Codec {
    fn named(name: &[u8]) -> Result<Codec, String> {
        Ok(match name {
            b"null" => Codec::Null,
            b"deflate" => Codec::Deflate,
            b"snappy" => Codec::Snappy,
            b"zstandard" => Codec::Zstandard,
            other => {
                return Err(format!(
                    "an Avro file compressed with {:?}, which smeltr does not read",
                    String::from_utf8_lossy(other)
                ));
            }
        })
    }

    fn name(self) -> &'static str {
        match self {
            Codec::Null => "null",
            Codec::Deflate => "deflate",
            Codec::Snappy => "snappy",
            Codec::Zstandard => "zstandard",
        }
    }

    /// The codec a destination's `compression` writes, or why Avro has none for it.
    fn of(compression: Compression) -> Result<Codec, String> {
        match compression {
            Compression::None => Ok(Codec::Null),
            Compression::Gzip(_) => Ok(Codec::Deflate),
            Compression::Snappy => Ok(Codec::Snappy),
            Compression::Zstd(_) => Ok(Codec::Zstandard),
            Compression::Lz4(_) => Err("Avro has no lz4 codec".to_string()),
        }
    }

    /// `data` compressed at `compression`'s level, where the codec takes one. `compression` is the one this codec was
    /// made from ([`Codec::of`]).
    fn compress(self, data: &[u8], compression: Compression) -> Vec<u8> {
        match self {
            Codec::Null => data.to_vec(),
            Codec::Deflate => {
                let Compression::Gzip(GzipLevel::Igzip(level)) = compression else {
                    unreachable!("an Avro file is gzipped by smeltr, at an igzip level")
                };
                crate::io::gzip::deflate(data, level)
            }
            Codec::Snappy => {
                let mut out = snap::raw::Encoder::new()
                    .compress_vec(data)
                    .expect("a block is smaller than snappy's limit");
                out.extend_from_slice(&crc32fast::hash(data).to_be_bytes());
                out
            }
            Codec::Zstandard => {
                let level = compression.level().unwrap_or_default();
                zstd::bulk::compress(data, level.into()).expect("a Vec takes every byte")
            }
        }
    }

    /// What its decoder holds while it decompresses a block, besides the window of each zstd frame, which is held
    /// as the frame is reached.
    fn decoder_bytes(self) -> u64 {
        match self {
            Codec::Null | Codec::Snappy => 0,
            Codec::Deflate => crate::io::gzip::INFLATE_STATE_BYTES as u64,
            Codec::Zstandard => ZSTD_DECODER,
        }
    }

    /// `data` decompressed, at most `max` bytes of it, taking of `hold` each byte its buffer grows by before it grows.
    /// Each zstandard frame's window is taken of `windows` before the frame is decoded: a second `Hold`, since a window
    /// is given back once the block is decompressed and the buffer is not.
    fn decompress(self, data: Vec<u8>, max: u64, hold: &Hold, windows: &Hold) -> Result<Vec<u8>, String> {
        match self {
            Codec::Null => Ok(data),
            Codec::Deflate => grown(
                self,
                crate::io::gzip::Inflating::new(data.as_slice(), crate::io::gzip::Wrap::Raw),
                max,
                hold,
            ),
            Codec::Snappy => {
                let Some((compressed, crc)) = data.split_last_chunk::<4>() else {
                    return Err("a snappy block too short to hold its checksum".to_string());
                };
                let len = snap::raw::decompress_len(compressed).map_err(|e| e.to_string())?;
                if len as u64 > max {
                    return Err(format!("a block of more than {max} bytes"));
                }
                hold(len as u64)?;
                let out = snap::raw::Decoder::new()
                    .decompress_vec(compressed)
                    .map_err(|e| format!("a snappy block that does not decompress: {e}"))?;
                if crc32fast::hash(&out).to_be_bytes() != *crc {
                    return Err("a snappy block whose checksum does not match".to_string());
                }
                Ok(out)
            }
            Codec::Zstandard => grown(self, zstd_frames(data.as_slice(), windows), max, hold),
        }
    }
}

/// Takes bytes of what a source may hold, before they are held. Err says why they cannot be taken.
pub(crate) type Hold<'a> = dyn Fn(u64) -> Result<(), String> + 'a;

/// The size a decompressed block's buffer first grows to; it doubles from there.
const FIRST_GROWTH: usize = 64 * 1024;

/// All of `input`, a `codec` decompressor, read, at most `max` bytes, taking of `hold` each byte the buffer grows by
/// before it grows.
fn grown(codec: Codec, mut input: impl Read, max: u64, hold: &Hold) -> Result<Vec<u8>, String> {
    // One past `max`, so an input longer than `max` is told from one exactly `max` long.
    let most = usize::try_from(max.saturating_add(1)).unwrap_or(usize::MAX);
    let mut out: Vec<u8> = Vec::new();
    loop {
        if out.len() == out.capacity() {
            if out.len() == most {
                return Err(format!("a block of more than {max} bytes"));
            }
            let next = out.capacity().saturating_mul(2).max(FIRST_GROWTH).min(most);
            hold((next - out.capacity()) as u64)?;
            out.reserve_exact(next - out.len());
        }
        let spare = out.capacity() - out.len();
        // Read to the capacity reserved and no further, so the buffer never grows past what was held.
        let read = (&mut input).take(spare as u64).read_to_end(&mut out).map_err(|e| {
            match e.get_ref().and_then(|e| e.downcast_ref::<Unheld>()) {
                Some(Unheld(why)) => why.clone(),
                None => format!("a {} block that does not decompress: {e}", codec.name()),
            }
        })?;
        if read < spare {
            return Ok(out);
        }
    }
}

/// A block of a container file, decompressed.
pub(crate) struct Block {
    data: Vec<u8>,
    count: usize,
    /// The bytes taken of `hold` for its decompressed bytes.
    pub(crate) held: u64,
    /// The bytes taken of `hold` for its compressed bytes and its decoder, given back once it is decompressed.
    pub(crate) gone: u64,
}

impl Block {
    /// How many values it holds.
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    /// The bytes its values take together.
    pub(crate) fn bytes(&self) -> usize {
        self.data.len()
    }
}

/// A container file being read: its schema, its codec and its sync marker.
pub(crate) struct Container {
    pub(crate) schema: Arc<Parsed>,
    codec: Codec,
    sync: [u8; 16],
}

impl Container {
    /// Reads the header off `input`. Err says why it is no container file smeltr reads.
    pub(crate) fn open(input: &mut dyn BufRead) -> Result<Container, String> {
        let mut magic = [0; 4];
        input
            .read_exact(&mut magic)
            .map_err(|_| "an object too short to be an Avro file".to_string())?;
        if magic != *MAGIC {
            return Err("an object that is no Avro file: it does not start with Avro's `Obj` and 1".to_string());
        }
        let (mut schema, mut codec) = (None, Codec::Null);
        loop {
            let mut count = read_long(input)?;
            if count == 0 {
                break;
            }
            if count < 0 {
                count = count.checked_neg().ok_or("an Avro file's metadata of no length")?;
                read_long(input)?;
            }
            for _ in 0..count {
                let key = read_bytes(input, MAX_METADATA)?;
                let value = read_bytes(input, MAX_METADATA)?;
                match key.as_slice() {
                    b"avro.schema" => schema = Some(value),
                    b"avro.codec" => codec = Codec::named(&value)?,
                    _ => {}
                }
            }
        }
        let mut sync = [0; 16];
        input
            .read_exact(&mut sync)
            .map_err(|e| format!("an Avro file's header that ends early: {e}"))?;
        let text = schema.ok_or("an Avro file whose header holds no schema")?;
        let text = String::from_utf8(text).map_err(|_| "an Avro file whose schema is not UTF-8")?;
        let schema = Parsed::new(&text, &[]).map_err(|e| format!("an Avro file whose schema does not parse: {e}"))?;
        Ok(Container {
            schema: Arc::new(schema),
            codec,
            sync,
        })
    }

    /// The next block off `input`, decompressed, or `None` past the last block, taking of `hold` each byte it holds
    /// before it holds it. A block over `max` bytes, compressed or not, is Err; what it took of `hold` is then the
    /// caller's to give back.
    pub(crate) fn block(&self, input: &mut dyn BufRead, max: u64, hold: &Hold) -> Result<Option<Block>, String> {
        if input.fill_buf().map_err(|e| e.to_string())?.is_empty() {
            return Ok(None);
        }
        let count = read_long(input)?;
        let size = read_long(input)?;
        let (Ok(count), Ok(size)) = (usize::try_from(count), u64::try_from(size)) else {
            return Err(format!("an Avro block of {count} values in {size} bytes"));
        };
        if size > max {
            return Err(format!("an Avro block of more than {max} bytes"));
        }
        hold(size)?;
        let mut data = vec![0; size as usize];
        input
            .read_exact(&mut data)
            .map_err(|e| format!("an Avro block that ends early: {e}"))?;
        let mut sync = [0; 16];
        input
            .read_exact(&mut sync)
            .map_err(|e| format!("an Avro block that ends early: {e}"))?;
        if sync != self.sync {
            return Err("an Avro block whose sync marker is not its file's".to_string());
        }
        let (grew, state) = (Cell::new(0), Cell::new(size));
        let decoder = |bytes: u64| {
            hold(bytes)?;
            state.set(state.get() + bytes);
            Ok(())
        };
        let buffer = |bytes: u64| {
            hold(bytes)?;
            grew.set(grew.get() + bytes);
            Ok(())
        };
        decoder(self.codec.decoder_bytes())?;
        let data = self.codec.decompress(data, max, &buffer, &decoder)?;
        // Uncompressed, its bytes are the ones already held.
        let (held, gone) = match self.codec {
            Codec::Null => (size, 0),
            _ => (grew.get(), state.get()),
        };
        Ok(Some(Block {
            data,
            count,
            held,
            gone,
        }))
    }

    /// Hands `each` the bytes of each of `block`'s values, in order. Err says why a value does not read with the file's
    /// schema, or is what `each` returned as Err.
    pub(crate) fn values(
        &self,
        block: &Block,
        mut each: impl FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        let resolved = self.schema.resolved()?;
        let reader = GenericDatumReader::builder(&self.schema.schema)
            .resolved_writer_schemata(resolved)
            .build()
            .map_err(|e| e.to_string())?;
        let mut rest = block.data.as_slice();
        for _ in 0..block.count {
            let before = rest;
            reader
                .read_value(&mut rest)
                .map_err(|e| format!("an Avro value that does not read with its file's schema: {e}"))?;
            each(&before[..before.len() - rest.len()])?;
        }
        if !rest.is_empty() {
            return Err(format!("an Avro block with {} bytes after its values", rest.len()));
        }
        Ok(())
    }
}

/// The most a header's key or value may hold. A schema is the largest, and none is near it.
const MAX_METADATA: u64 = 16 * 1024 * 1024;

/// One of Avro's longs: zig-zag, in seven-bit groups, least significant first.
fn read_long(input: &mut dyn BufRead) -> Result<i64, String> {
    let mut n: u64 = 0;
    for shift in (0..64).step_by(7) {
        let mut byte = [0];
        input
            .read_exact(&mut byte)
            .map_err(|e| format!("an Avro file that ends early: {e}"))?;
        n |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    Err("an Avro long of more than ten bytes".to_string())
}

fn read_bytes(input: &mut dyn BufRead, max: u64) -> Result<Vec<u8>, String> {
    let len = read_long(input)?;
    let len = u64::try_from(len).map_err(|_| format!("Avro bytes of length {len}"))?;
    if len > max {
        return Err(format!("Avro bytes of more than {max}"));
    }
    let mut out = vec![0; len as usize];
    input
        .read_exact(&mut out)
        .map_err(|e| format!("an Avro file that ends early: {e}"))?;
    Ok(out)
}

/// An Avro long: zig-zag, then base-128 varint.
pub(super) fn put_long(out: &mut Vec<u8>, n: i64) {
    let mut z = ((n << 1) ^ (n >> 63)) as u64;
    while z >= 0x80 {
        out.push(z as u8 | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

pub(super) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

/// A container file's header: its schema's text, its codec's name and `metadata` as its metadata, then `sync`.
pub(crate) fn header(schema: &str, codec: &str, metadata: &[(&str, &[u8])], sync: &[u8; 16]) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    put_long(&mut out, 2 + metadata.len() as i64);
    put_bytes(&mut out, b"avro.schema");
    put_bytes(&mut out, schema.as_bytes());
    put_bytes(&mut out, b"avro.codec");
    put_bytes(&mut out, codec.as_bytes());
    for (key, value) in metadata {
        put_bytes(&mut out, key.as_bytes());
        put_bytes(&mut out, value);
    }
    put_long(&mut out, 0);
    out.extend_from_slice(sync);
    out
}

/// Container files, one schema per part: each row is its Avro value as transform wrote it with its route's record
/// type (`avro::row`), and the file's schema is that record type's. Under `each`, a row is written here, with its record
/// type widened by its keys (`other_keys::RowParts`).
pub(crate) struct AvroFormat {
    /// Each part's schema.
    parts: RowParts<RowSchema>,
    codec: Codec,
    /// The destination's compression, which `codec` writes.
    compression: Compression,
    /// What `codec` holds while it compresses a block, once for each encoder thread (`files::stream_codec_bytes`).
    codec_bytes: usize,
}

impl AvroFormat {
    /// One part for each of `records`, each written with its other keys as `other_keys` says. Err names a record Avro
    /// cannot write, or a compression it has no codec for.
    pub(crate) fn new(
        records: &[&DataType],
        other_keys: &OtherKeys,
        compression: Compression,
    ) -> Result<AvroFormat, String> {
        let payload = Payload::Avro {
            other_keys: other_keys.clone(),
        };
        Ok(AvroFormat {
            parts: RowParts::new(records, other_keys, payload, RowSchema::of)?,
            codec: Codec::of(compression)?,
            compression,
            codec_bytes: match compression {
                // A block is gzipped whole, by the state its thread keeps.
                Compression::Gzip(_) => crate::io::gzip::whole_bytes(),
                // A block is a whole take, so its codec holds what it would for a stream.
                _ => crate::io::files::stream_codec_bytes(compression),
            },
        })
    }
}

impl FileFormat for AvroFormat {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, String> {
        let build = |widened: &DataType| RowSchema::of(widened, &OtherKeys::Each);
        let write = |schema: &RowSchema, value: RowValue<'_>| schema.write(value, DateTime::now().as_micros());
        self.parts.admit(row, partition, build, write)
    }

    fn open(&self, partition: &Partition) -> Box<dyn FileEncoder> {
        let schema = self.parts.schema(partition.part);
        let schema = schema.text();
        // Any 16 bytes no value is likely to hold, so a reader can find a block's end.
        let mut sync = [0; 16];
        aws_lc_rs::rand::fill(&mut sync).expect("the system's random source answers");
        let header = header(schema, self.codec.name(), &[], &sync);
        Box::new(AvroEncoder {
            codec: self.codec,
            compression: self.compression,
            sync,
            header: Some(header),
            values: Vec::new(),
            count: 0,
            taken: 0,
            rows: 0,
        })
    }

    fn codec_bytes(&self) -> crate::io::files::CodecBytes {
        crate::io::files::CodecBytes {
            file: 0,
            encoder: self.codec_bytes,
        }
    }
}

/// One container file being written: the header until the first `take`, and the values of the block under way.
struct AvroEncoder {
    codec: Codec,
    compression: Compression,
    sync: [u8; 16],
    header: Option<Vec<u8>>,
    values: Vec<u8>,
    count: i64,
    taken: usize,
    rows: u64,
}

impl FileEncoder for AvroEncoder {
    fn write(&mut self, rows: &[FileRow]) {
        for row in rows {
            let FileRow::Line(value) = row else {
                unreachable!("AvroFormat admits only lines")
            };
            // `admit` let through only rows transform wrote with their part's record.
            self.values.extend_from_slice(value);
            self.count += 1;
            self.rows += 1;
        }
    }

    fn in_progress_bytes(&self) -> usize {
        self.values.len()
    }

    /// A block is compressed when it is taken, on the encoder's thread (`AvroFormat::codec_bytes`).
    fn codec_bytes(&self) -> usize {
        0
    }

    fn take(&mut self) -> Vec<u8> {
        let mut out = match self.count {
            0 => Vec::new(),
            _ => self.header.take().unwrap_or_default(),
        };
        if self.count > 0 {
            let block = self.codec.compress(&self.values, self.compression);
            put_long(&mut out, self.count);
            put_bytes(&mut out, &block);
            out.extend_from_slice(&self.sync);
            self.values.clear();
            self.count = 0;
        }
        self.taken += out.len();
        out
    }

    fn bytes_written(&self) -> usize {
        self.taken + self.header.as_ref().map_or(0, Vec::len) + self.values.len()
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn finish(mut self: Box<Self>) -> (Vec<u8>, Option<ParquetMetaData>) {
        (self.take(), None)
    }
}
