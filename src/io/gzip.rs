//! Gzip, raw deflate and zlib, through ISA-L's igzip, both ways. igzip compresses at levels 0 to 3, the range the
//! loader gives gzip wherever smeltr compresses itself (`CompressionDto::levels`); [`Inflater`] inflates what any
//! sender compressed.

use isal_sys::igzip_lib as isal;

use crate::io::settings::IgzipLevel;

/// `data` gzipped whole at `level`.
pub(crate) fn gzip(data: &[u8], level: IgzipLevel) -> Vec<u8> {
    whole(data, level, Wrap::Gzip)
}

/// `data` as a raw deflate stream at `level`, with no header or trailer: an Avro block's `deflate` codec.
pub(crate) fn deflate(data: &[u8], level: IgzipLevel) -> Vec<u8> {
    whole(data, level, Wrap::Raw)
}

/// A gzip stream written piece by piece. A caller may [`GzipStream::take`] what it has compressed between writes;
/// [`GzipStream::finish`] ends the stream.
pub(crate) struct GzipStream {
    deflater: Deflater,
    /// Input not yet handed to igzip, which is fed in large pieces because fed a row at a time it costs several
    /// times as much per byte.
    held: Vec<u8>,
    out: Vec<u8>,
}

/// The input [`GzipStream`] holds before compressing it.
const HOLD: usize = 64 << 10;

/// What a boxed [`GzipStream`] at `level` holds besides its output: itself, igzip's state, its level's working memory,
/// and the input it holds.
pub(crate) fn stream_bytes(level: IgzipLevel) -> usize {
    size_of::<GzipStream>() + size_of::<isal::isal_zstream>() + level_buf_size(level) as usize + HOLD
}

/// What [`gzip`] and [`deflate`] keep on each thread that calls them: igzip's state, with the top level's working
/// memory.
pub(crate) fn whole_bytes() -> usize {
    size_of::<isal::isal_zstream>() + level_buf_size(IgzipLevel::MAX) as usize
}

impl GzipStream {
    pub(crate) fn new(level: IgzipLevel) -> GzipStream {
        let mut deflater = Deflater::sized(level);
        deflater.start(level, Wrap::Gzip, Mode::Stream);
        GzipStream {
            deflater,
            held: Vec::with_capacity(HOLD),
            out: Vec::new(),
        }
    }

    pub(crate) fn write(&mut self, bytes: &[u8]) {
        if self.held.len() + bytes.len() > HOLD {
            self.deflater.push(&self.held, false, &mut self.out);
            self.held.clear();
        }
        if bytes.len() >= HOLD {
            self.deflater.push(bytes, false, &mut self.out);
        } else {
            self.held.extend_from_slice(bytes);
        }
    }

    /// Bytes compressed and not yet taken. Held input is not among them.
    pub(crate) fn pending(&self) -> usize {
        self.out.len()
    }

    /// The bytes compressed so far, which the stream gives up without ending. It keeps the input it holds.
    pub(crate) fn take(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.out)
    }

    /// The stream's remaining bytes, ending it.
    pub(crate) fn finish(mut self) -> Vec<u8> {
        self.deflater.push(&self.held, true, &mut self.out);
        self.out
    }
}

std::thread_local! {
    /// The state [`whole`] compresses with, kept by each thread that compresses: setting one up costs more than
    /// compressing a small body, and a thread compresses one body at a time.
    static WHOLE: std::cell::RefCell<Option<Deflater>> = const { std::cell::RefCell::new(None) };
}

fn whole(data: &[u8], level: IgzipLevel, wrap: Wrap) -> Vec<u8> {
    WHOLE.with_borrow_mut(|kept| {
        // Sized for the top level, so it serves a body at any.
        let deflater = kept.get_or_insert_with(|| Deflater::sized(IgzipLevel::MAX));
        deflater.start(level, wrap, Mode::Whole);
        compress_whole(deflater, data)
    })
}

fn compress_whole(deflater: &mut Deflater, data: &[u8]) -> Vec<u8> {
    // igzip's stateless output is at most the input, plus 5 bytes of stored-block header for each 64 KiB, plus the
    // stream's own header and trailer; 1 in 1024 of the input covers the block headers with room to spare.
    let bound = data.len() + data.len() / 1024 + isal::ISAL_DEF_MAX_HDR_SIZE as usize + 64;
    let mut out = Vec::with_capacity(bound);
    let stream = &mut *deflater.stream;
    stream.next_in = data.as_ptr().cast_mut();
    stream.avail_in = u32::try_from(data.len()).expect("a body under 4 GiB");
    stream.end_of_stream = 1;
    stream.next_out = out.as_mut_ptr();
    stream.avail_out = u32::try_from(bound).expect("a body under 4 GiB");
    // SAFETY: `stream` was initialized by `isal_deflate_stateless_init`, its level buffer is at least the size its
    // level asks, `next_in` reads `avail_in` bytes of `data`, and `next_out` writes at most `avail_out` bytes of
    // `out`'s capacity.
    let status = unsafe { isal::isal_deflate_stateless(stream) };
    assert_eq!(status, COMP_OK, "igzip into its bound");
    // SAFETY: igzip wrote the first `bound - avail_out` bytes of `out`'s capacity.
    unsafe { out.set_len(bound - stream.avail_out as usize) };
    stream.next_in = std::ptr::null_mut();
    stream.next_out = std::ptr::null_mut();
    // The output is held until it is delivered, retries included, so it keeps only what it holds, not the whole bound.
    out.shrink_to_fit();
    out
}

/// igzip's `COMP_OK`, which the bindings give as a `u32` and its calls return as an `int`.
const COMP_OK: i32 = isal::COMP_OK as i32;
/// igzip's `gzip_flag` values, which the bindings give as `u32`s for a `u16` field. `IGZIP_DEFLATE` is 0 and
/// `IGZIP_GZIP` is 1.
const GZIP: u16 = isal::IGZIP_GZIP as u16;
const RAW: u16 = isal::IGZIP_DEFLATE as u16;
const ZLIB: u16 = isal::IGZIP_ZLIB as u16;

/// How a deflate stream is wrapped: gzip's header and trailer, none, or zlib's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wrap {
    Gzip,
    Raw,
    Zlib,
}

#[derive(Clone, Copy)]
enum Mode {
    Whole,
    Stream,
}

/// The working memory igzip asks for at `level`.
fn level_buf_size(level: IgzipLevel) -> u32 {
    match level.get() {
        0 => isal::ISAL_DEF_LVL0_DEFAULT,
        1 => isal::ISAL_DEF_LVL1_DEFAULT,
        2 => isal::ISAL_DEF_LVL2_DEFAULT,
        _ => isal::ISAL_DEF_LVL3_DEFAULT,
    }
}

/// igzip's state for one stream, and the working memory its level asks for.
struct Deflater {
    // Boxed: igzip keeps pointers into the stream's own buffers, and the stream is 80 KiB.
    stream: Box<isal::isal_zstream>,
    level_buf: Vec<u8>,
}

// SAFETY: the stream's pointers point only into its own box and into `level_buf`'s heap, which move with it, and
// into the caller's buffers only for the length of one call.
unsafe impl Send for Deflater {}

impl Deflater {
    /// A deflater whose level buffer is the size `level` asks, for [`Deflater::start`] to begin a stream with at
    /// `level` or below.
    fn sized(level: IgzipLevel) -> Deflater {
        // SAFETY: an `isal_zstream` is integers, pointers and arrays of them, and all zeroes is a value of each;
        // `start` sets the ones igzip reads.
        let stream = unsafe { Box::<isal::isal_zstream>::new_zeroed().assume_init() };
        Deflater {
            stream,
            level_buf: vec![0; level_buf_size(level) as usize],
        }
    }

    /// Begins a new stream at `level`. The level buffer must be at least the size `level` asks.
    fn start(&mut self, level: IgzipLevel, wrap: Wrap, mode: Mode) {
        let size = level_buf_size(level);
        assert!(
            self.level_buf.len() >= size as usize,
            "a level buffer for level {level:?}"
        );
        let stream = &mut *self.stream;
        // SAFETY: `stream` is a whole, writable `isal_zstream`.
        unsafe {
            match mode {
                Mode::Whole => isal::isal_deflate_stateless_init(stream),
                Mode::Stream => isal::isal_deflate_init(stream),
            }
        }
        stream.level = level.get().into();
        stream.level_buf = if size == 0 {
            std::ptr::null_mut()
        } else {
            self.level_buf.as_mut_ptr()
        };
        // Fits: the buffer was sized from a `u32`, in `sized`.
        stream.level_buf_size = if size == 0 { 0 } else { self.level_buf.len() as u32 };
        stream.gzip_flag = match wrap {
            Wrap::Gzip => GZIP,
            Wrap::Raw => RAW,
            Wrap::Zlib => ZLIB,
        };
    }

    /// Compresses `input` onto `out`, and ends the stream when `end`.
    fn push(&mut self, input: &[u8], end: bool, out: &mut Vec<u8>) {
        let stream = &mut *self.stream;
        stream.next_in = input.as_ptr().cast_mut();
        stream.avail_in = u32::try_from(input.len()).expect("a write under 4 GiB");
        stream.end_of_stream = end.into();
        loop {
            out.reserve(HOLD);
            let room = (out.capacity() - out.len()).min(u32::MAX as usize);
            // SAFETY: `out.len()` is within its allocation.
            stream.next_out = unsafe { out.as_mut_ptr().add(out.len()) };
            stream.avail_out = u32::try_from(room).expect("capped at u32::MAX");
            // SAFETY: `stream` was initialized by `isal_deflate_init`, `next_in` reads `avail_in` bytes of `input`,
            // and `next_out` writes at most `avail_out` bytes of `out`'s spare capacity.
            let status = unsafe { isal::isal_deflate(stream) };
            assert_eq!(status, COMP_OK, "igzip a stream");
            // SAFETY: igzip wrote the first `room - avail_out` bytes of the spare capacity.
            unsafe { out.set_len(out.len() + room - stream.avail_out as usize) };
            // igzip returns when the input is spent or the output is full; at the end it must also have written its
            // trailer.
            let done = if end {
                stream.internal_state.state == isal::isal_zstate_state_ZSTATE_END
            } else {
                stream.avail_in == 0 && stream.avail_out > 0
            };
            if done {
                break;
            }
        }
        stream.next_in = std::ptr::null_mut();
        stream.next_out = std::ptr::null_mut();
    }
}

/// An inflate of one stream, fed as its bytes arrive. A gzip stream may be several members, one after another, as a
/// gzip file appended to is; a byte after the last member must begin another.
pub(crate) struct Inflater {
    // Boxed: the state holds igzip's 64 KiB output window. Given back to [`SPARE`] when the inflater is dropped.
    state: std::mem::ManuallyDrop<Box<isal::inflate_state>>,
    wrap: Wrap,
    /// Whether the stream, or for gzip the member, has ended.
    ended: bool,
    /// Why the stream did not inflate; every later call answers the same.
    failed: Option<Corrupt>,
    total_in: u64,
}

// SAFETY: the state points into the caller's buffers only for the length of one call, and otherwise into nothing.
unsafe impl Send for Inflater {}

/// Why a stream does not inflate, as igzip finds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Corrupt {
    InvalidBlock,
    InvalidCode,
    LookbackPastStart,
    NotGzipHeader,
    NotDeflate,
    ChecksumMismatch,
    NeedsDictionary,
    /// A status igzip returns only for what smeltr does not ask of it.
    Other(i32),
}

impl Corrupt {
    fn of(status: i32) -> Corrupt {
        match status {
            isal::ISAL_INVALID_BLOCK => Corrupt::InvalidBlock,
            isal::ISAL_INVALID_SYMBOL => Corrupt::InvalidCode,
            isal::ISAL_INVALID_LOOKBACK => Corrupt::LookbackPastStart,
            // Only a gzip header gets it: igzip refuses a zlib header only for its method, as `NotDeflate`.
            isal::ISAL_INVALID_WRAPPER => Corrupt::NotGzipHeader,
            isal::ISAL_UNSUPPORTED_METHOD => Corrupt::NotDeflate,
            isal::ISAL_INCORRECT_CHECKSUM => Corrupt::ChecksumMismatch,
            NEED_DICT => Corrupt::NeedsDictionary,
            other => Corrupt::Other(other),
        }
    }
}

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Corrupt::InvalidBlock => "a deflate block is invalid",
            Corrupt::InvalidCode => "a deflate block holds an invalid code",
            Corrupt::LookbackPastStart => "a deflate block refers back past its start",
            Corrupt::NotGzipHeader => "its header is not a gzip header",
            Corrupt::NotDeflate => "its header names a method other than deflate",
            Corrupt::ChecksumMismatch => "its checksum does not match",
            Corrupt::NeedsDictionary => "it needs a preset dictionary",
            Corrupt::Other(_) => "it is corrupt",
        })
    }
}

impl std::error::Error for Corrupt {}

/// igzip's `ISAL_NEED_DICT`, which the bindings give as a `u32` and its calls return as an `int`.
const NEED_DICT: i32 = isal::ISAL_NEED_DICT as i32;

/// The memory an [`Inflater`] holds while it lives, whatever it is fed: igzip's state, window included. A thread keeps
/// one more as its spare.
pub(crate) const INFLATE_STATE_BYTES: usize = std::mem::size_of::<isal::inflate_state>();

std::thread_local! {
    /// An inflate state a stream on this thread finished with, kept for the next: zeroing a new one costs more than
    /// inflating a small body, and a receiver or an Avro reader starts a stream for each.
    static SPARE: std::cell::RefCell<Option<Box<isal::inflate_state>>> = const { std::cell::RefCell::new(None) };
}

impl Inflater {
    pub(crate) fn new(wrap: Wrap) -> Inflater {
        let mut state = SPARE.with_borrow_mut(Option::take).unwrap_or_else(|| {
            // SAFETY: an `inflate_state` is integers, pointers and arrays of them, and all zeroes is a value of each;
            // `isal_inflate_init` sets the ones igzip reads.
            unsafe { Box::<isal::inflate_state>::new_zeroed().assume_init() }
        });
        // SAFETY: `state` is a whole, writable `inflate_state`.
        unsafe { isal::isal_inflate_init(&mut *state) };
        state.crc_flag = Self::crc_flag(wrap);
        Inflater {
            state: std::mem::ManuallyDrop::new(state),
            wrap,
            ended: false,
            failed: None,
            total_in: 0,
        }
    }

    fn crc_flag(wrap: Wrap) -> u32 {
        match wrap {
            Wrap::Gzip => isal::ISAL_GZIP,
            Wrap::Raw => isal::ISAL_DEFLATE,
            Wrap::Zlib => isal::ISAL_ZLIB,
        }
    }

    /// Inflates from `input` into `out`, and says how many bytes of `input` it read and how many of `out` it wrote. It
    /// stops when `input` is spent or `out` is full, so a caller bounds what a small input inflates to by the room it
    /// gives. Called with no input, it writes what it inflated before and had no room for. Once a raw or zlib stream
    /// has ended it reads nothing more; a gzip stream's next byte begins another member.
    pub(crate) fn inflate(&mut self, input: &[u8], out: &mut [u8]) -> Result<(usize, usize), Corrupt> {
        if let Some(failed) = self.failed {
            return Err(failed);
        }
        if self.ended {
            if input.is_empty() || self.wrap != Wrap::Gzip {
                return Ok((0, 0));
            }
            let state: &mut isal::inflate_state = &mut self.state;
            // SAFETY: `state` was initialized by `isal_inflate_init`.
            unsafe { isal::isal_inflate_reset(state) };
            state.crc_flag = Self::crc_flag(self.wrap);
            self.ended = false;
        }
        let state: &mut isal::inflate_state = &mut self.state;
        // Capped, so a longer slice is read or written in more than one call.
        let (avail_in, avail_out) = (input.len().min(u32::MAX as usize), out.len().min(u32::MAX as usize));
        state.next_in = input.as_ptr().cast_mut();
        state.avail_in = avail_in as u32;
        state.next_out = out.as_mut_ptr();
        state.avail_out = avail_out as u32;
        // SAFETY: `state` was initialized by `isal_inflate_init`, `next_in` reads at most `avail_in` bytes of `input`,
        // and `next_out` writes at most `avail_out` bytes of `out`.
        let status = unsafe { isal::isal_inflate(state) };
        state.next_in = std::ptr::null_mut();
        state.next_out = std::ptr::null_mut();
        if status != 0 {
            // A failed call may leave `avail_in` counting igzip's own buffer, so `avail_in` cannot be trusted and the
            // stream is treated as spent. `total_in` stays where this call's input began.
            let failed = Corrupt::of(status);
            self.failed = Some(failed);
            return Err(failed);
        }
        let mut read = avail_in - state.avail_in as usize;
        let wrote = avail_out - state.avail_out as usize;
        self.ended = state.block_state == isal::isal_block_state_ISAL_BLOCK_FINISH;
        if self.ended {
            // igzip reads ahead a word at a time, and at a raw or zlib stream's end holds bytes after it that it has
            // read but not used. They are given back, so a caller sees them as input after the end.
            let ahead = usize::try_from(state.read_in_length / 8).unwrap_or(0).min(read);
            read -= ahead;
            state.read_in = 0;
            state.read_in_length = 0;
        }
        self.total_in += read as u64;
        Ok((read, wrote))
    }

    /// Whether what it has read so far is a whole stream: for gzip, one or more whole members.
    pub(crate) fn ended(&self) -> bool {
        self.ended
    }

    /// The bytes of input it has read.
    pub(crate) fn total_in(&self) -> u64 {
        self.total_in
    }

    /// Inflates all of `input`, a piece of `piece`'s size at a time, and gives each piece to `take`. With no input, it
    /// gives what it inflated before and had no room for. A caller limits how much it takes in by refusing in `take`.
    pub(crate) fn inflate_all<E: From<Corrupt>>(
        &mut self,
        mut input: &[u8],
        piece: &mut [u8],
        mut take: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        loop {
            let (read, wrote) = self.inflate(input, piece)?;
            input = &input[read..];
            take(&piece[..wrote])?;
            // Reading nothing and writing nothing with input left means a raw or zlib stream ended before that input.
            if wrote == 0 && (input.is_empty() || read == 0) {
                return Ok(());
            }
        }
    }
}

impl Drop for Inflater {
    fn drop(&mut self) {
        // SAFETY: `state` is not used again; this is the only place it is taken.
        let state = unsafe { std::mem::ManuallyDrop::take(&mut self.state) };
        // Kept unless the thread holds a spare already, or is being torn down and keeps nothing.
        let _ = SPARE.try_with(|spare| {
            spare.borrow_mut().get_or_insert(state);
        });
    }
}

/// `inner`'s bytes, inflated as they are read. A stream that stops short of its end is an error.
pub(crate) struct Inflating<R> {
    inner: R,
    inflater: Inflater,
}

impl<R: std::io::BufRead> Inflating<R> {
    pub(crate) fn new(inner: R, wrap: Wrap) -> Inflating<R> {
        Inflating {
            inner,
            inflater: Inflater::new(wrap),
        }
    }
}

impl<R: std::io::BufRead> std::io::Read for Inflating<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let input = self.inner.fill_buf()?;
            let spent = input.is_empty();
            let (read, wrote) = self.inflater.inflate(input, buf).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("the compressed stream does not decompress: {e}"),
                )
            })?;
            self.inner.consume(read);
            if wrote > 0 {
                return Ok(wrote);
            }
            if spent && !self.inflater.ended() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the compressed stream stops short of its end",
                ));
            }
            // The stream is spent at an end, or when a raw or zlib stream ended and bytes follow it, which are not its
            // own.
            if spent || read == 0 {
                return Ok(0);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn at(level: u8) -> IgzipLevel {
        IgzipLevel::new(level).unwrap()
    }

    fn gunzip(bytes: &[u8]) -> Vec<u8> {
        let mut plain = Vec::new();
        flate2::read::MultiGzDecoder::new(bytes)
            .read_to_end(&mut plain)
            .unwrap();
        plain
    }

    fn lines() -> Vec<u8> {
        (0..20_000)
            .flat_map(|i| format!("{{\"n\":{i},\"msg\":\"line {}\"}}\n", i % 37).into_bytes())
            .collect()
    }

    /// Bytes no level shrinks, which igzip stores.
    fn noise() -> Vec<u8> {
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        (0..300_000)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x.to_le_bytes()[0]
            })
            .collect()
    }

    #[test]
    fn every_level_gzips_what_any_gunzip_reads() {
        for data in [lines(), noise(), Vec::new()] {
            for level in 0..=3 {
                assert_eq!(gunzip(&gzip(&data, at(level))), data, "level {level}");
            }
        }
    }

    #[test]
    fn a_thread_compressing_at_one_level_then_another_starts_each_body_afresh() {
        let data = lines();
        for level in [3, 0, 2, 1, 3] {
            assert_eq!(gunzip(&gzip(&data, at(level))), data, "level {level}");
            let mut plain = Vec::new();
            flate2::read::DeflateDecoder::new(&deflate(&data, at(level))[..])
                .read_to_end(&mut plain)
                .unwrap();
            assert_eq!(plain, data, "deflate at level {level}");
        }
    }

    #[test]
    fn a_stream_drained_between_writes_is_one_gzip() {
        for data in [lines(), noise()] {
            let mut stream = GzipStream::new(at(1));
            let mut file = Vec::new();
            // Rows, a piece larger than what the stream holds, and rows again.
            for piece in data[..1000]
                .chunks(37)
                .chain([&data[1000..200_000]])
                .chain(data[200_000..].chunks(301))
            {
                stream.write(piece);
                file.extend(stream.take());
            }
            file.extend(stream.finish());
            assert_eq!(gunzip(&file), data);
        }
    }

    /// Why [`inflated`] refused a stream.
    #[derive(Debug, PartialEq)]
    enum Refused {
        Corrupt(Corrupt),
        StopsShort,
    }

    /// `compressed` inflated through an [`Inflater`] fed `step` bytes at a time into room of `room` bytes.
    fn inflated(compressed: &[u8], wrap: Wrap, step: usize, room: usize) -> Result<Vec<u8>, Refused> {
        let mut inflater = Inflater::new(wrap);
        let mut out = Vec::new();
        let mut piece = vec![0; room];
        for input in compressed.chunks(step).chain([&[][..]]) {
            inflater
                .inflate_all(input, &mut piece, |bytes| {
                    out.extend_from_slice(bytes);
                    Ok::<_, Corrupt>(())
                })
                .map_err(Refused::Corrupt)?;
        }
        if !inflater.ended() {
            return Err(Refused::StopsShort);
        }
        Ok(out)
    }

    fn zlib(data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        z.write_all(data).unwrap();
        z.finish().unwrap()
    }

    #[test]
    fn what_any_sender_compressed_inflates_however_it_arrives() {
        for data in [lines(), noise(), Vec::new()] {
            let members = [gzip(&data, at(1)), gzip(&data[..data.len() / 2], at(3))].concat();
            let both = [data.clone(), data[..data.len() / 2].to_vec()].concat();
            for (step, room) in [(1, 7), (4096, 1), (1 << 20, 16 << 10)] {
                assert_eq!(inflated(&gzip(&data, at(0)), Wrap::Gzip, step, room).unwrap(), data);
                assert_eq!(inflated(&members, Wrap::Gzip, step, room).unwrap(), both, "two members");
                assert_eq!(inflated(&deflate(&data, at(2)), Wrap::Raw, step, room).unwrap(), data);
                assert_eq!(inflated(&zlib(&data), Wrap::Zlib, step, room).unwrap(), data);
            }
        }
    }

    #[test]
    fn a_stream_cut_short_or_followed_by_what_is_not_gzip_is_refused() {
        let data = lines();
        let whole = gzip(&data, at(1));
        assert_eq!(
            inflated(&whole[..whole.len() - 3], Wrap::Gzip, 4096, 4096),
            Err(Refused::StopsShort)
        );
        assert_eq!(inflated(&[], Wrap::Gzip, 4096, 4096), Err(Refused::StopsShort));
        // 4 bytes are too short to be a header; 19 are long enough to be one, and are not.
        let junk = [&whole[..], b"junk"].concat();
        assert_eq!(inflated(&junk, Wrap::Gzip, 4096, 4096), Err(Refused::StopsShort));
        let junk = [&whole[..], b"junk after a member"].concat();
        assert_eq!(
            inflated(&junk, Wrap::Gzip, 4096, 4096),
            Err(Refused::Corrupt(Corrupt::NotGzipHeader))
        );
        let mut flipped = whole.clone();
        let at_crc = flipped.len() - 8;
        flipped[at_crc] ^= 1;
        assert_eq!(
            inflated(&flipped, Wrap::Gzip, 4096, 4096),
            Err(Refused::Corrupt(Corrupt::ChecksumMismatch))
        );
    }

    #[test]
    fn bytes_after_a_zlib_stream_are_left_unread() {
        let data = lines();
        let z = zlib(&data);
        let mut inflater = Inflater::new(Wrap::Zlib);
        let input = [&z[..], b"after"].concat();
        let mut out = vec![0; data.len() + 1];
        let (mut read, mut wrote) = (0, 0);
        while !inflater.ended() {
            let (r, w) = inflater.inflate(&input[read..], &mut out[wrote..]).unwrap();
            (read, wrote) = (read + r, wrote + w);
        }
        assert_eq!((read, &out[..wrote]), (z.len(), &data[..]));
        assert_eq!(inflater.total_in(), z.len() as u64);
        assert_eq!(inflater.inflate(&input[read..], &mut out).unwrap(), (0, 0));
    }

    #[test]
    fn a_reader_inflates_a_file_and_refuses_one_cut_short() {
        let data = lines();
        let file = [gzip(&data, at(1)), gzip(&data, at(1))].concat();
        let mut plain = Vec::new();
        Inflating::new(std::io::BufReader::with_capacity(100, &file[..]), Wrap::Gzip)
            .read_to_end(&mut plain)
            .unwrap();
        assert_eq!(plain, [&data[..], &data[..]].concat());
        let cut = Inflating::new(&file[..file.len() - 1], Wrap::Gzip).read_to_end(&mut Vec::new());
        assert_eq!(cut.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn a_stream_starts_afresh_on_the_state_one_dropped_mid_stream_leaves() {
        let data = lines();
        let whole = gzip(&data, at(1));
        let mut cut = Inflater::new(Wrap::Gzip);
        cut.inflate(&whole[..whole.len() / 2], &mut vec![0; 4096]).unwrap();
        drop(cut);
        assert_eq!(inflated(&whole, Wrap::Gzip, 4096, 4096).unwrap(), data);
        assert_eq!(inflated(&zlib(&data), Wrap::Zlib, 4096, 4096).unwrap(), data);
    }

    #[test]
    fn bytes_after_a_zlib_stream_fed_a_byte_at_a_time_are_left_unread() {
        let data = lines();
        let z = zlib(&data);
        let input = [&z[..], b"after"].concat();
        for room in [7, 4096] {
            let mut inflater = Inflater::new(Wrap::Zlib);
            let (mut read, mut out) = (0, Vec::new());
            let mut piece = vec![0; room];
            while !inflater.ended() {
                let end = (read + 1).min(input.len());
                let (r, w) = inflater.inflate(&input[read..end], &mut piece).unwrap();
                read += r;
                out.extend_from_slice(&piece[..w]);
            }
            assert_eq!((read, out.len()), (z.len(), data.len()), "room {room}");
        }
    }

    #[test]
    fn a_raw_block_that_ends_early_and_a_zlib_header_it_cannot_take_are_refused() {
        let data = lines();
        let raw = deflate(&data, at(1));
        let cut = Inflating::new(&raw[..raw.len() / 2], Wrap::Raw).read_to_end(&mut Vec::new());
        assert_eq!(cut.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(
            inflated(&gzip(&data, at(1)), Wrap::Zlib, 4096, 4096),
            Err(Refused::Corrupt(Corrupt::NotDeflate))
        );
        // A zlib header with FDICT set and its check bits (FCHECK) chosen so the header is otherwise valid.
        let mut header = [0x78, 0x20];
        header[1] += 31 - (u16::from_be_bytes(header) % 31) as u8;
        let dict = [&header[..], &[0, 0, 0, 1], &raw].concat();
        assert_eq!(
            inflated(&dict, Wrap::Zlib, 4096, 4096),
            Err(Refused::Corrupt(Corrupt::NeedsDictionary))
        );
    }
}
