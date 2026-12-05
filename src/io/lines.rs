//! Rows as lines on the file destination: NDJSON, a JSON array, one field's text, or bytes as they arrived, framed
//! and then compressed as one stream, so a file's bytes leave in takes while it is still being written.

use std::io::Write;

use parquet::file::metadata::ParquetMetaData;

use super::OwnedRecord;
use super::files::{FileEncoder, FileFormat, FileRow, Partition};
use crate::io::settings::{Compression, GzipLevel, Newlines, ObjectFormat};

/// Rows as lines: NDJSON, a JSON array, one field's text, or bytes as they arrived, compressed as a stream.
pub struct LineFormat {
    format: ObjectFormat,
    compression: Compression,
}

impl LineFormat {
    /// `format` is any object format but Parquet, Avro and CSV, which `files::ParquetFormat`, `avro::container` and
    /// `io::csv` write.
    pub fn new(format: ObjectFormat, compression: Compression) -> LineFormat {
        assert!(!format.writes_columns(), "{format:?} is not written as lines");
        LineFormat { format, compression }
    }
}

impl FileFormat for LineFormat {
    fn admit(&self, row: &OwnedRecord, _partition: &mut Partition) -> Result<FileRow, String> {
        // Egress made the row in this destination's form.
        let line = match &self.format {
            ObjectFormat::Parquet { .. } | ObjectFormat::Avro { .. } | ObjectFormat::Csv { .. } => {
                unreachable!("`LineFormat::new` refuses {:?}", self.format)
            }
            ObjectFormat::Ndjson | ObjectFormat::Json => row.value.trim_ascii().to_vec(),
            ObjectFormat::Text { newlines, .. } | ObjectFormat::Bytes { newlines, .. } => {
                one_line(&row.value, *newlines)?
            }
        };
        Ok(FileRow::Line(line))
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        let joiner = if self.format == ObjectFormat::Json {
            Joiner::JsonArray
        } else {
            Joiner::Lines
        };
        Box::new(LineEncoder::open(joiner, self.compression))
    }

    fn codec_bytes(&self) -> super::files::CodecBytes {
        super::files::CodecBytes {
            file: super::files::stream_codec_bytes(self.compression),
            encoder: 0,
        }
    }
}

/// A new file of lines, compressed as one stream, opening with `header`. A format that renders its own lines
/// (`io::csv`) admits them as `FileRow::Line`.
pub(crate) fn encoder(compression: Compression, header: &[u8]) -> Box<dyn FileEncoder> {
    let mut encoder = LineEncoder::open(Joiner::Lines, compression);
    encoder.put(header);
    Box::new(encoder)
}

/// One file of lines being written.
struct LineEncoder {
    joiner: Joiner,
    stream: Stream,
    rows: u64,
    /// Bytes already handed out by `take`.
    taken: usize,
    /// Framed bytes written into the codec since the last `take`.
    plain_since_take: usize,
    /// What the rows written since the last `take` hold, by `FileRow::bytes`.
    row_bytes_since_take: usize,
    /// What its codec holds while the file is open (`files::stream_codec_bytes`).
    codec_bytes: usize,
}

impl LineEncoder {
    fn open(joiner: Joiner, compression: Compression) -> LineEncoder {
        LineEncoder {
            joiner,
            stream: Stream::open(compression),
            rows: 0,
            taken: 0,
            plain_since_take: 0,
            row_bytes_since_take: 0,
            codec_bytes: super::files::stream_codec_bytes(compression),
        }
    }

    fn put(&mut self, bytes: &[u8]) {
        self.stream.write(bytes);
        self.plain_since_take += bytes.len();
    }
}

impl FileEncoder for LineEncoder {
    fn write(&mut self, rows: &[FileRow]) {
        for row in rows {
            let FileRow::Line(line) = row else {
                unreachable!("a line format admits only lines")
            };
            let joiner = self.joiner;
            joiner.row(self.rows, line, |bytes| self.put(bytes));
            self.rows += 1;
            self.row_bytes_since_take += row.bytes();
        }
    }

    fn in_progress_bytes(&self) -> usize {
        self.row_bytes_since_take
    }

    fn codec_bytes(&self) -> usize {
        self.codec_bytes
    }

    fn take(&mut self) -> Vec<u8> {
        let out = self.stream.take();
        self.taken += out.len();
        self.plain_since_take = 0;
        self.row_bytes_since_take = 0;
        out
    }

    fn bytes_written(&self) -> usize {
        let pending = self.stream.pending();
        match self.stream {
            // Uncompressed, what is pending is exactly what was written.
            Stream::None(_) => self.taken + pending,
            // The codec may hold any of the plain bytes, so they count as written until a take says otherwise.
            _ => self.taken + pending + self.plain_since_take,
        }
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn finish(mut self: Box<Self>) -> (Vec<u8>, Option<ParquetMetaData>) {
        let joiner = self.joiner;
        joiner.end(self.rows, |bytes| self.put(bytes));
        // A file of one JSON array ends its line, as a file of lines does.
        if joiner == Joiner::JsonArray {
            self.put(b"\n");
        }
        (self.stream.finish(), None)
    }
}

/// The codec over a file's framed bytes, writing into memory that `take` drains. Every codec only ever appends to
/// its output, so draining it between writes leaves the stream whole.
enum Stream {
    None(Vec<u8>),
    Gzip(Box<super::gzip::GzipStream>),
    // Snappy and lz4 are written framed, as their command-line tools read them.
    Snappy(Box<snap::write::FrameEncoder<Vec<u8>>>),
    Lz4(Box<lz4_flex::frame::FrameEncoder<Vec<u8>>>),
    Zstd(Box<zstd::stream::write::Encoder<'static, Vec<u8>>>),
}

impl Stream {
    fn open(compression: Compression) -> Stream {
        match compression {
            Compression::None => Stream::None(Vec::new()),
            Compression::Gzip(GzipLevel::Igzip(level)) => Stream::Gzip(Box::new(super::gzip::GzipStream::new(level))),
            Compression::Gzip(GzipLevel::Zlib(_)) => {
                unreachable!("a lines file is gzipped by smeltr, at an igzip level")
            }
            Compression::Snappy => Stream::Snappy(Box::new(snap::write::FrameEncoder::new(Vec::new()))),
            // A fixed block, so its buffers are the size `files::LZ4_BYTES` counts, whatever the first line's length.
            Compression::Lz4(_) => Stream::Lz4(Box::new(lz4_flex::frame::FrameEncoder::with_frame_info(
                lz4_flex::frame::FrameInfo::new().block_size(lz4_flex::frame::BlockSize::Max64KB),
                Vec::new(),
            ))),
            Compression::Zstd(level) => Stream::Zstd(Box::new(
                zstd::stream::write::Encoder::new(Vec::new(), level.into()).expect("a zstd level the loader checked"),
            )),
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        match self {
            Stream::None(out) => out.extend_from_slice(bytes),
            Stream::Gzip(out) => out.write(bytes),
            Stream::Snappy(out) => out.write_all(bytes).expect("writing to memory"),
            Stream::Lz4(out) => out.write_all(bytes).expect("writing to memory"),
            Stream::Zstd(out) => out.write_all(bytes).expect("writing to memory"),
        }
    }

    /// Output the codec has produced and not yet handed out.
    fn pending(&self) -> usize {
        match self {
            Stream::None(out) => out.len(),
            Stream::Gzip(out) => out.pending(),
            Stream::Snappy(out) => out.get_ref().len(),
            Stream::Lz4(out) => out.get_ref().len(),
            Stream::Zstd(out) => out.get_ref().len(),
        }
    }

    /// Everything written so far that the codec will give up without ending its stream. Gzip keeps what it has not
    /// yet emitted: a flush there would cost a sync marker in the file for nothing a reader needs.
    fn take(&mut self) -> Vec<u8> {
        let out = match self {
            Stream::None(out) => out,
            Stream::Gzip(out) => return out.take(),
            Stream::Snappy(out) => {
                out.flush().expect("writing to memory");
                out.get_mut()
            }
            Stream::Lz4(out) => {
                out.flush().expect("writing to memory");
                out.get_mut()
            }
            Stream::Zstd(out) => {
                out.flush().expect("writing to memory");
                out.get_mut()
            }
        };
        std::mem::take(out)
    }

    /// The stream's remaining bytes, ending it.
    fn finish(self) -> Vec<u8> {
        match self {
            Stream::None(out) => out,
            Stream::Gzip(out) => (*out).finish(),
            Stream::Snappy(out) => (*out)
                .into_inner()
                .map_err(|e| e.to_string())
                .expect("writing to memory"),
            Stream::Lz4(out) => (*out).finish().expect("writing to memory"),
            Stream::Zstd(out) => (*out).finish().expect("writing to memory"),
        }
    }
}

/// How rows are joined: one per line, or as the elements of one JSON array. A file takes its rows as they stream, an
/// HTTP request all at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Joiner {
    Lines,
    JsonArray,
}

impl Joiner {
    /// Hands `put` the row at `index`, counting from 0, with what goes around it.
    pub(crate) fn row(self, index: u64, row: &[u8], mut put: impl FnMut(&[u8])) {
        match self {
            Joiner::Lines => {
                put(row);
                put(b"\n");
            }
            Joiner::JsonArray => {
                put(if index == 0 { b"[" } else { b"," });
                put(row);
            }
        }
    }

    /// Hands `put` what ends a body of `rows` rows. An empty array still opens.
    pub(crate) fn end(self, rows: u64, mut put: impl FnMut(&[u8])) {
        match self {
            Joiner::Lines => {}
            Joiner::JsonArray => put(if rows == 0 { b"[]" } else { b"]" }),
        }
    }
}

/// `value` as one line, as `newlines` says: escaped by `escape_line`, or refused when it holds a line break.
pub(crate) fn one_line(value: &[u8], newlines: Newlines) -> Result<Vec<u8>, String> {
    match newlines {
        Newlines::Escape => Ok(escape_line(value)),
        Newlines::Refuse if memchr::memchr2(b'\n', b'\r', value).is_some() => {
            Err("it holds a line break, which this destination refuses".into())
        }
        Newlines::Refuse => Ok(value.to_vec()),
    }
}

/// `bytes` kept to one line: `\` becomes `\\`, a newline `\n` and a carriage return `\r`.
fn escape_line(bytes: &[u8]) -> Vec<u8> {
    // Most rows hold none of `\`, newline and carriage return, and are copied whole.
    if memchr::memchr3(b'\\', b'\n', b'\r', bytes).is_none() {
        return bytes.to_vec();
    }
    let mut line = Vec::with_capacity(bytes.len());
    for &b in bytes {
        match b {
            b'\\' => line.extend_from_slice(b"\\\\"),
            b'\n' => line.extend_from_slice(b"\\n"),
            b'\r' => line.extend_from_slice(b"\\r"),
            _ => line.push(b),
        }
    }
    line
}

/// The bytes `escape_line` kept to `line`. A `\` before any other byte stays as it is.
pub(crate) fn unescape_line(line: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(line.len());
    let mut rest = line.iter();
    while let Some(&b) = rest.next() {
        if b != b'\\' {
            bytes.push(b);
            continue;
        }
        match rest.next() {
            Some(b'n') => bytes.push(b'\n'),
            Some(b'r') => bytes.push(b'\r'),
            Some(b'\\') => bytes.push(b'\\'),
            Some(&other) => bytes.extend_from_slice(&[b'\\', other]),
            None => bytes.push(b'\\'),
        }
    }
    bytes
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;
    use crate::io::settings::IgzipLevel;

    const CODECS: [Compression; 5] = [
        Compression::None,
        Compression::Gzip(GzipLevel::Igzip(IgzipLevel::DEFAULT)),
        Compression::Snappy,
        Compression::Lz4(0),
        Compression::Zstd(3),
    ];

    /// Each codec's state as `codec_bytes` says, against what the allocator counts it holding besides its output once
    /// it has compressed a few mebibytes. zstd's context is outside Rust's allocator, so zstd is asked instead.
    #[test]
    fn codec_bytes_hold_what_each_codec_holds() {
        let line: Vec<u8> = (0..4096u32)
            .map(|i| b'a' + (i.wrapping_mul(2_654_435_761) >> 27) as u8)
            .collect();
        for codec in [
            Compression::Gzip(GzipLevel::Igzip(IgzipLevel::new(0).unwrap())),
            Compression::Gzip(GzipLevel::Igzip(IgzipLevel::MAX)),
            Compression::Snappy,
            Compression::Lz4(0),
        ] {
            let before = crate::core::buffer::thread_allocated_bytes();
            let mut encoder = LineEncoder::open(Joiner::Lines, codec);
            // A first line longer than any lz4 block: lz4_flex, left to size its block by the first write, would take
            // 4 MiB.
            encoder.put(&line.repeat(1024));
            for _ in 0..1024 {
                encoder.put(&line);
            }
            // Gzip's output is taken, so what is left is its state.
            if let Stream::Gzip(out) = &mut encoder.stream {
                drop(out.take());
            }
            let output = match &encoder.stream {
                Stream::Gzip(_) => 0,
                Stream::Snappy(out) => out.get_ref().capacity(),
                Stream::Lz4(out) => out.get_ref().capacity(),
                Stream::None(_) | Stream::Zstd(_) => unreachable!("not measured"),
            };
            let grew = crate::core::buffer::thread_allocated_bytes() - before;
            let held = usize::try_from(grew).expect("the encoder holds what it allocated") - output;
            let said = encoder.codec_bytes();
            assert!(
                (said / 2..=said).contains(&held),
                "{codec:?} holds {held} bytes, said {said}"
            );
        }
        assert_eq!(LineEncoder::open(Joiner::Lines, Compression::None).codec_bytes(), 0);
        let zstd = |level| LineEncoder::open(Joiner::Lines, Compression::Zstd(level)).codec_bytes();
        assert_eq!(zstd(3), crate::io::files::zstd_bytes(3, None));
        assert!(
            zstd(3) > 1 << 20 && zstd(19) > 16 * zstd(3),
            "{} and {}",
            zstd(3),
            zstd(19)
        );
    }

    fn partition() -> Partition {
        Partition {
            part: 0,
            path: Vec::new(),
            values: Vec::new(),
        }
    }

    fn record(value: &[u8]) -> OwnedRecord {
        OwnedRecord {
            value: value.to_vec(),
            ..OwnedRecord::default()
        }
    }

    fn decompress(compression: Compression, bytes: &[u8]) -> Vec<u8> {
        let mut plain = Vec::new();
        match compression {
            Compression::None => plain.extend_from_slice(bytes),
            Compression::Gzip(_) => {
                flate2::read::GzDecoder::new(bytes).read_to_end(&mut plain).unwrap();
            }
            Compression::Snappy => {
                snap::read::FrameDecoder::new(bytes).read_to_end(&mut plain).unwrap();
            }
            Compression::Lz4(_) => {
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut plain)
                    .unwrap();
            }
            Compression::Zstd(_) => plain = zstd::stream::decode_all(bytes).unwrap(),
        }
        plain
    }

    /// Writes `values` admitted by `format` in two writes with a take between, and returns the file's bytes
    /// decompressed, checking the encoder's counts on the way.
    fn written(format: &ObjectFormat, compression: Compression, values: &[&[u8]]) -> Vec<u8> {
        let lines = LineFormat::new(format.clone(), compression);
        let rows: Vec<FileRow> = values
            .iter()
            .map(|v| lines.admit(&record(v), &mut partition()).unwrap())
            .collect();
        let (first, second) = rows.split_at(rows.len() / 2);
        let mut encoder = lines.open(&partition());
        assert_eq!(encoder.bytes_written(), 0);

        encoder.write(first);
        assert_eq!(
            encoder.in_progress_bytes(),
            first.iter().map(FileRow::bytes).sum::<usize>()
        );
        let before = encoder.bytes_written();
        assert!(before > 0, "{format:?} {compression:?}");
        let mut file = encoder.take();
        assert_eq!(encoder.in_progress_bytes(), 0);
        assert_eq!(encoder.bytes_written(), file.len(), "{format:?} {compression:?}");

        encoder.write(second);
        assert!(encoder.bytes_written() > file.len(), "{format:?} {compression:?}");
        file.extend(encoder.take());
        assert_eq!(encoder.bytes_written(), file.len(), "{format:?} {compression:?}");
        assert_eq!(encoder.rows(), values.len() as u64);

        let (rest, metadata) = encoder.finish();
        assert!(metadata.is_none());
        file.extend(rest);
        decompress(compression, &file)
    }

    /// A format, the values of its rows, and the file text they make.
    type Case<'a> = (ObjectFormat, &'a [&'a [u8]], &'a [u8]);

    #[test]
    fn every_format_frames_its_lines_through_every_codec() {
        let values: [&[u8]; 4] = [b" {\"a\":1}\n", b"{\"b\":2}", b"{\"c\":\"x y\"}\t", b"{}"];
        let text: [&[u8]; 4] = [b" one", b"two\nlines ", b"", b"c:\\four"];
        let bytes: [&[u8]; 4] = [b"a\nb", b"c\\d", b"\r", b"\xff\x00"];
        let field: std::sync::Arc<str> = "f".into();
        let cases: Vec<Case> = vec![
            (
                ObjectFormat::Ndjson,
                &values,
                b"{\"a\":1}\n{\"b\":2}\n{\"c\":\"x y\"}\n{}\n",
            ),
            (
                ObjectFormat::Json,
                &values,
                b"[{\"a\":1},{\"b\":2},{\"c\":\"x y\"},{}]\n",
            ),
            (
                ObjectFormat::Text {
                    field: field.clone(),
                    newlines: Newlines::Escape,
                },
                &text,
                b" one\ntwo\\nlines \n\nc:\\\\four\n",
            ),
            (
                ObjectFormat::Text {
                    field: field.clone(),
                    newlines: Newlines::Refuse,
                },
                &[b"plain", b"c:\\d", b"\t", b""],
                b"plain\nc:\\d\n\t\n\n",
            ),
            (
                ObjectFormat::Bytes {
                    field: field.clone(),
                    newlines: Newlines::Escape,
                },
                &bytes,
                b"a\\nb\nc\\\\d\n\\r\n\xff\x00\n",
            ),
            (
                ObjectFormat::Bytes {
                    field,
                    newlines: Newlines::Refuse,
                },
                &[b"plain", b"c\\d", b"\t", b"\xff"],
                b"plain\nc\\d\n\t\n\xff\n",
            ),
        ];
        for (format, values, expected) in &cases {
            for compression in CODECS {
                assert_eq!(
                    written(format, compression, values),
                    *expected,
                    "{format:?} {compression:?}"
                );
            }
        }
    }

    #[test]
    fn an_empty_json_file_is_an_empty_array() {
        for compression in CODECS {
            let encoder = LineFormat::new(ObjectFormat::Json, compression).open(&partition());
            let (file, _) = encoder.finish();
            assert_eq!(decompress(compression, &file), b"[]\n", "{compression:?}");
        }
    }

    #[test]
    fn a_row_with_a_line_break_is_refused_when_newlines_refuse() {
        let field: std::sync::Arc<str> = "f".into();
        let formats = [
            ObjectFormat::Text {
                field: field.clone(),
                newlines: Newlines::Refuse,
            },
            ObjectFormat::Bytes {
                field,
                newlines: Newlines::Refuse,
            },
        ];
        for format in formats {
            let lines = LineFormat::new(format, Compression::None);
            for value in [&b"a\nb"[..], b"a\rb"] {
                let refused = lines.admit(&record(value), &mut partition()).unwrap_err();
                assert_eq!(refused, "it holds a line break, which this destination refuses");
            }
        }
    }

    #[test]
    fn an_escaped_line_unescapes_to_its_bytes() {
        let bytes = b"a\\nb\n\r\\\\\xff\\";
        let line = escape_line(bytes);
        assert!(!line.contains(&b'\n') && !line.contains(&b'\r'));
        assert_eq!(unescape_line(&line), bytes);
    }
}
