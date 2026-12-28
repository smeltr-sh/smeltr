//! A single-line CSV field scanner: RFC 4180 quoting, and the variants log systems write.
//!
//! `_raw` is one record per row, never a file with a header row; column names come from `CsvConfig::headers`. A field
//! starting with the quote runs to the matching unescaped quote (doubled, or after `escape`) and may contain the
//! delimiter or a newline. One trailing `\r\n` or `\n` is trimmed before splitting. Malformed input never panics.

use std::borrow::Cow;

use crate::plan::config::CsvConfig;

/// One field: its text (owned only when a quote had to be unescaped) and whether it was explicitly quoted, which stops
/// the caller from sniffing a type out of it.
pub struct Field<'d> {
    pub text: Cow<'d, str>,
    pub quoted: bool,
}

/// Split one record into fields on `delimiter`. `None` on an unterminated quote or text after a closing quote.
pub fn split_line(line: &str, delimiter: u8) -> Option<Vec<Field<'_>>> {
    let mut fields = Vec::new();
    let config = CsvConfig {
        delimiter,
        ..CsvConfig::default()
    };
    split_line_into(line, &config, &mut fields).then_some(fields)
}

/// The fields of `line` into a caller's vector, cleared first, so one allocation serves every row of a batch. `false`
/// on an unterminated quote or text after a closing quote; the fields read before that are kept.
pub fn split_line_into<'d>(line: &'d str, c: &CsvConfig, fields: &mut Vec<Field<'d>>) -> bool {
    split_record::<false>(trim_trailing_newline(line.as_bytes()), 0, c, true, fields).0
}

/// Splits the record that starts at `start` into `fields`, as [`split_line_into`] does, and returns whether it split
/// (what that `bool` means for `split_line_into`) with the index where the record ends. `DOCUMENT` is as on
/// [`scan_field`]: a line end outside quotes ends the record. `trusted_utf8` says `line` is known to be UTF-8, so no
/// field is checked for it.
#[inline(always)]
fn split_record<'d, const DOCUMENT: bool>(
    line: &'d [u8],
    start: usize,
    c: &CsvConfig,
    trusted_utf8: bool,
    fields: &mut Vec<Field<'d>>,
) -> (bool, usize) {
    fields.clear();
    let mut i = start;
    let mut whole = true;

    loop {
        if c.squeeze {
            while line.get(i) == Some(&c.delimiter) {
                i += 1;
            }
            // A run at the end ends the record, not one more empty field.
            if i == line.len() && !fields.is_empty() {
                return (true, i);
            }
        }
        let Some((field, end)) = scan_field::<DOCUMENT>(line, i, c, trusted_utf8, &mut whole) else {
            return (false, line.len());
        };
        fields.push(field);
        crate::core::buffer::check();
        match end {
            End::Delimiter(next) => i = next,
            End::Record(end) => return (whole, end),
        }
    }
}

/// `line` with the text of each column `blank` names taken out, its delimiters and every other byte kept, so each
/// column after a blank one keeps its place. A blank quoted column loses its quotes. `None` where `line` does not
/// split whole, which leaves nothing safe to cut.
pub(crate) fn blank_columns(line: &str, c: &CsvConfig, blank: impl Fn(usize) -> bool) -> Option<Vec<u8>> {
    let line = line.as_bytes();
    let record = trim_trailing_newline(line);
    let mut out = Vec::with_capacity(line.len());
    let mut whole = true;
    let (mut i, mut kept, mut column) = (0, 0, 0);
    loop {
        if c.squeeze {
            while record.get(i) == Some(&c.delimiter) {
                i += 1;
            }
            if i == record.len() && column > 0 {
                break;
            }
        }
        let (_, next) = scan_field::<false>(record, i, c, true, &mut whole)?;
        let end = match next {
            End::Delimiter(past) => past - 1,
            End::Record(end) => end,
        };
        if blank(column) {
            out.extend_from_slice(&record[kept..i]);
            kept = end;
        }
        column += 1;
        match next {
            End::Delimiter(past) => i = past,
            End::Record(_) => break,
        }
    }
    if !whole {
        return None;
    }
    out.extend_from_slice(&line[kept..]);
    Some(out)
}

fn trim_trailing_newline(line: &[u8]) -> &[u8] {
    if let Some(stripped) = line.strip_suffix(b"\r\n") {
        stripped
    } else if let Some(stripped) = line.strip_suffix(b"\n") {
        stripped
    } else {
        line
    }
}

/// Where a field ends.
enum End {
    /// At a delimiter: the index just past it, where the next field starts.
    Delimiter(usize),
    /// At the end of its record: the index of the end of `line`, or of the line end in a document, before any `\r`
    /// that goes with it.
    Record(usize),
}

/// Scans one field starting at `start`: the field, and where it ends. `None` when the field has no reading: invalid
/// UTF-8, or text after a closing quote. `DOCUMENT` says `line` holds many records, so a line end outside quotes ends
/// the field's record.
#[inline(always)]
fn scan_field<'d, const DOCUMENT: bool>(
    line: &'d [u8],
    mut start: usize,
    c: &CsvConfig,
    trusted_utf8: bool,
    whole: &mut bool,
) -> Option<(Field<'d>, End)> {
    if c.trim {
        while line.get(start) == Some(&b' ') {
            start += 1;
        }
    }
    if line.get(start) == Some(&c.quote) {
        scan_quoted_field::<DOCUMENT>(line, start, c, trusted_utf8, whole)
    } else {
        scan_unquoted_field::<DOCUMENT>(line, start, c, trusted_utf8)
    }
}

fn scan_unquoted_field<'d, const DOCUMENT: bool>(
    line: &'d [u8],
    start: usize,
    c: &CsvConfig,
    trusted_utf8: bool,
) -> Option<(Field<'d>, End)> {
    let i = match DOCUMENT {
        true => memchr::memchr2(c.delimiter, b'\n', &line[start..]).map_or(line.len(), |n| start + n),
        false => find_byte(line, start, c.delimiter),
    };
    let (i, end) = match line.get(i) {
        Some(&b) if b == c.delimiter => (i, End::Delimiter(i + 1)),
        // A `\r` before the line end, or before the end of the text, is not part of the field.
        _ if DOCUMENT && i > start && line[i - 1] == b'\r' => (i - 1, End::Record(i - 1)),
        _ => (i, End::Record(i)),
    };
    let raw = match c.trim {
        true => trim_end(&line[start..i]),
        false => &line[start..i],
    };
    let field = Field {
        text: Cow::Borrowed(as_text(raw, trusted_utf8)?),
        quoted: false,
    };
    Some((field, end))
}

/// `line[start]` is the opening quote, not yet consumed. Spaces may follow the closing quote; anything else before the
/// delimiter has no reading, and is `None`. A quote the record ends inside runs to the end and clears `whole`.
fn scan_quoted_field<'d, const DOCUMENT: bool>(
    line: &'d [u8],
    start: usize,
    c: &CsvConfig,
    trusted_utf8: bool,
    whole: &mut bool,
) -> Option<(Field<'d>, End)> {
    let q = c.quote;
    let mut i = start + 1;
    let content_start = i;
    let mut escaped = false;

    let close = loop {
        i = match c.escape {
            None => find_byte(line, i, q),
            Some(e) => (i..line.len())
                .find(|&j| line[j] == q || line[j] == e)
                .unwrap_or(line.len()),
        };
        if i == line.len() {
            break None;
        }
        let doubled = c.escape.is_none() && line.get(i + 1) == Some(&q);
        if doubled || c.escape == Some(line[i]) {
            escaped = true;
            i += 2;
            continue;
        }
        break Some(i);
    };
    let text = as_text(&line[content_start..close.unwrap_or(line.len())], trusted_utf8)?;
    let text = match escaped {
        true => Cow::Owned(unescape(text, c)),
        false => Cow::Borrowed(text),
    };
    let Some(close) = close else {
        *whole = false;
        return Some((Field { text, quoted: true }, End::Record(line.len())));
    };
    let spaces = line[close + 1..]
        .iter()
        .take_while(|&&b| b == b' ' && b != c.delimiter)
        .count();
    let at = close + 1 + spaces;
    let end = match line.get(at) {
        None => End::Record(at),
        Some(&b) if b == c.delimiter => End::Delimiter(at + 1),
        Some(b'\n') if DOCUMENT => End::Record(at),
        Some(b'\r') if DOCUMENT && matches!(line.get(at + 1), None | Some(b'\n')) => End::Record(at),
        Some(_) => return None,
    };
    Some((Field { text, quoted: true }, end))
}

fn trim_end(raw: &[u8]) -> &[u8] {
    let n = raw.iter().rposition(|&b| b != b' ').map_or(0, |p| p + 1);
    &raw[..n]
}

fn as_text(raw: &[u8], trusted_utf8: bool) -> Option<&str> {
    match trusted_utf8 {
        // SAFETY: the caller vouches that `line` is valid UTF-8, and a slice ending at an ASCII delimiter, quote or
        // space (or the line's end) starts and ends on a character boundary.
        true => Some(unsafe { std::str::from_utf8_unchecked(raw) }),
        false => std::str::from_utf8(raw).ok(),
    }
}

/// The first `byte` at or after `start`, or `line.len()`. Eight bytes at a time: a byte equal to `byte` is a zero
/// byte in the word xor'd with it, and a zero byte sets the top bit of `(v - 0x01..) & !v & 0x80..` in that byte and
/// perhaps in higher bytes after it, so the lowest set bit is the first hit.
#[inline]
fn find_byte(line: &[u8], start: usize, byte: u8) -> usize {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGHS: u64 = 0x8080_8080_8080_8080;
    let pattern = ONES * u64::from(byte);
    let mut i = start;
    while let Some(chunk) = line.get(i..i + 8) {
        let word = u64::from_le_bytes(chunk.try_into().expect("eight bytes"));
        let x = word ^ pattern;
        let hit = x.wrapping_sub(ONES) & !x & HIGHS;
        if hit != 0 {
            return i + hit.trailing_zeros() as usize / 8;
        }
        i += 8;
    }
    while i < line.len() && line[i] != byte {
        i += 1;
    }
    i
}

/// A quoted field's content: an escaped quote or escape is itself, and any other escape keeps both bytes. Without
/// `escape`, the quote escapes itself, so a doubled quote is one.
fn unescape(text: &str, c: &CsvConfig) -> String {
    let (quote, escape) = (char::from(c.quote), char::from(c.escape.unwrap_or(c.quote)));
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        let escaped = chars.next_if(|&next| ch == escape && (next == quote || next == escape));
        out.push(escaped.unwrap_or(ch));
    }
    out
}

/// The records of a CSV document, in order, each split into its fields as `split_line` splits one record. A line end
/// inside a quoted field is part of its field. Blank lines hold no record.
pub(crate) struct Records<'t> {
    text: &'t [u8],
    config: CsvConfig,
    trusted_utf8: bool,
    /// Where the next record starts.
    pub(crate) at: usize,
    /// The line the next record starts on.
    pub(crate) line: usize,
}

impl<'t> Records<'t> {
    /// The records of `text`, whose first line is line `line` and whose fields end at `delimiter`.
    pub(crate) fn new(text: &'t [u8], line: usize, delimiter: u8) -> Records<'t> {
        Records {
            text,
            config: CsvConfig {
                delimiter,
                ..CsvConfig::default()
            },
            trusted_utf8: false,
            at: 0,
            line,
        }
    }

    /// As [`Records::new`], for text that is already a `str`: it is UTF-8, so no field is checked for it.
    pub(crate) fn of_text(text: &'t str, line: usize, delimiter: u8) -> Records<'t> {
        Records {
            trusted_utf8: true,
            ..Records::new(text.as_bytes(), line, delimiter)
        }
    }
}

impl<'t> Iterator for Records<'t> {
    /// The line the record starts on, and its fields: `None` when the record has no reading (a quote not closed, or
    /// text after a closing quote), and it is the last record.
    type Item = (usize, Option<Vec<Field<'t>>>);

    fn next(&mut self) -> Option<Self::Item> {
        let text = self.text;
        while self.at < text.len() {
            let (start, line, mut fields) = (self.at, self.line, Vec::new());
            let (whole, end) = split_record::<true>(text, start, &self.config, self.trusted_utf8, &mut fields);
            // Past the line end: one byte for a `\n`, two when the record ended at the `\r` of a `\r\n`.
            self.at = (end + 1 + usize::from(text.get(end) == Some(&b'\r'))).min(text.len());
            self.line += memchr::memchr_iter(b'\n', &text[start..self.at]).count();
            if !whole {
                self.at = text.len();
                return Some((line, None));
            }
            if !text[start..end].trim_ascii().is_empty() {
                return Some((line, Some(fields)));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records(text: &str, line: usize, delimiter: u8) -> Vec<(usize, Option<Vec<String>>)> {
        let records = Records::of_text(text, line, delimiter);
        let texts = |fields: Vec<Field>| fields.into_iter().map(|f| f.text.into_owned()).collect();
        records.map(|(line, fields)| (line, fields.map(texts))).collect()
    }

    fn fields(cells: &[&str]) -> Option<Vec<String>> {
        Some(cells.iter().map(|c| c.to_string()).collect())
    }

    /// A record ends at a line end outside quotes, starts on the line after the one the record before it ended on, and
    /// leaves its line end out. A blank line holds no record.
    #[test]
    fn a_record_ends_at_a_line_end_outside_quotes() {
        assert_eq!(
            records("a,\"b\nc\"\r\n\n d\r\n", 1, b','),
            vec![(1, fields(&["a", "b\nc"])), (4, fields(&[" d"]))]
        );
        assert_eq!(records("", 1, b','), vec![]);
        assert_eq!(records("x", 7, b','), vec![(7, fields(&["x"]))]);
        assert_eq!(records("a,\"b\"\r", 1, b','), vec![(1, fields(&["a", "b"]))]);
    }

    /// A quote opens a quoted field only where the field starts, and a doubled quote inside one does not close it.
    #[test]
    fn a_quote_opens_a_field_only_where_it_starts() {
        assert_eq!(
            records("a\"b\nc;\"d\"\"\ne\"\n", 1, b';'),
            vec![(1, fields(&["a\"b"])), (2, fields(&["c", "d\"\ne"]))]
        );
    }

    /// A record with no reading, for a quote not closed or text after a closing quote, has no fields and is the last.
    #[test]
    fn a_quote_not_closed_ends_the_records() {
        assert_eq!(records("a\n\"b\nc", 1, b','), vec![(1, fields(&["a"])), (2, None)]);
        assert_eq!(records("\"a\"b\nc", 1, b','), vec![(1, None)]);
    }

    fn texts(line: &str, delimiter: u8) -> Vec<String> {
        split_line(line, delimiter)
            .unwrap()
            .into_iter()
            .map(|f| f.text.into_owned())
            .collect()
    }

    /// The word scan finds what a byte loop finds, from every start, with high bytes and a hit in every lane.
    #[test]
    fn find_byte_agrees_with_a_byte_loop_at_every_offset() {
        let mut line: Vec<u8> = (0..41u8)
            .map(|i| if i % 7 == 3 { b',' } else { b'a' + i % 26 })
            .collect();
        line[10] = 0xFF;
        line[24] = 0x80;
        line[40] = b',';
        for start in 0..=line.len() {
            let slow = (start..line.len()).find(|&i| line[i] == b',').unwrap_or(line.len());
            assert_eq!(find_byte(&line, start, b','), slow, "from {start}");
        }
        assert_eq!(find_byte(b"no delimiter here", 0, b','), 17);
        assert_eq!(find_byte(b"", 0, b','), 0);
    }

    #[test]
    fn plain_fields() {
        assert_eq!(texts("a,b,c", b','), vec!["a", "b", "c"]);
        assert_eq!(texts("a\tb\tc", b'\t'), vec!["a", "b", "c"]);
    }

    #[test]
    fn a_trailing_newline_is_trimmed_once() {
        assert_eq!(texts("a,b\n", b','), vec!["a", "b"]);
        assert_eq!(texts("a,b\r\n", b','), vec!["a", "b"]);
    }

    #[test]
    fn embedded_newlines_are_not_special() {
        assert_eq!(texts("a\nb,c", b','), vec!["a\nb", "c"]);
    }

    #[test]
    fn empty_fields() {
        assert_eq!(texts("a,,c", b','), vec!["a", "", "c"]);
        assert_eq!(texts("", b','), vec![""]);
        assert_eq!(texts(",", b','), vec!["", ""]);
    }

    #[test]
    fn a_quoted_field_can_contain_the_delimiter_or_a_newline() {
        assert_eq!(texts(r#"a,"b,c",d"#, b','), vec!["a", "b,c", "d"]);
        assert_eq!(texts("a,\"b\nc\",d", b','), vec!["a", "b\nc", "d"]);
    }

    #[test]
    fn doubled_quotes_decode_to_one_literal_quote() {
        assert_eq!(texts(r#"a,"say ""hi""",c"#, b','), vec!["a", "say \"hi\"", "c"]);
    }

    #[test]
    fn an_all_quoted_line_works() {
        assert_eq!(texts(r#""a","b","c""#, b','), vec!["a", "b", "c"]);
    }

    #[test]
    fn quoted_flag_distinguishes_explicit_quoting() {
        let fields = split_line(r#"1,"2""#, b',').unwrap();
        assert!(!fields[0].quoted);
        assert!(fields[1].quoted);
    }

    #[test]
    fn spaces_may_follow_a_closing_quote_and_anything_else_breaks_the_record_off() {
        assert_eq!(texts(r#""x" ,z"#, b','), vec!["x", "z"]);
        assert_eq!(
            texts(r#""x" z"#, b' '),
            vec!["x", "z"],
            "a space delimiter is the delimiter"
        );
        assert_eq!(read(r#"a,"x"y,z"#, CsvConfig::default()), (vec!["a".into()], false));
    }

    /// The fields `config` reads from `line`, and whether the record was whole.
    fn read(line: &str, config: CsvConfig) -> (Vec<String>, bool) {
        let mut fields = Vec::new();
        let whole = split_line_into(line, &config, &mut fields);
        (fields.into_iter().map(|f| f.text.into_owned()).collect(), whole)
    }

    #[test]
    fn an_unterminated_quote_runs_to_the_end_and_the_record_is_not_whole() {
        assert_eq!(
            read(r#"x,"cut off"#, CsvConfig::default()),
            (vec!["x".into(), "cut off".into()], false)
        );
    }

    #[test]
    fn the_options_read_their_dialects() {
        let c = CsvConfig::default;
        let ok = |v: &[&str]| (v.iter().map(|s| s.to_string()).collect::<Vec<_>>(), true);
        let escape = CsvConfig {
            escape: Some(b'\\'),
            ..c()
        };
        assert_eq!(read(r#""x\"y",z"#, escape.clone()), ok(&["x\"y", "z"]));
        assert_eq!(read(r#""a\\b""#, escape), ok(&["a\\b"]));
        assert_eq!(read(r#""x\",z""#, c()), ok(&["x\\", "z\""]));
        let squeeze = CsvConfig {
            delimiter: b' ',
            squeeze: true,
            ..c()
        };
        assert_eq!(read("  1   2 3  ", squeeze), ok(&["1", "2", "3"]));
        assert_eq!(read(" x , y ", CsvConfig { trim: true, ..c() }), ok(&["x", "y"]));
        assert_eq!(read("'x,y',z", CsvConfig { quote: b'\'', ..c() }), ok(&["x,y", "z"]));
    }

    /// A lookup file's first record is read before the file is known to be text.
    #[test]
    fn a_document_of_bytes_ends_at_a_record_that_is_not_utf8() {
        for line in [&b"a,b\nc,\xFF"[..], b"a,b\n\"c\xFF\""] {
            let mut records = Records::new(line, 1, b',');
            assert_eq!(records.next().unwrap().1.unwrap().len(), 2);
            assert!(records.next().unwrap().1.is_none());
            assert!(records.next().is_none());
        }
    }

    #[test]
    fn characters_of_every_length_are_read_beside_quotes_and_delimiters() {
        assert_eq!(texts("é,\"€,\"\"😀\"\"\",ü\n", b','), ["é", "€,\"😀\"", "ü"]);
        let config = CsvConfig {
            delimiter: b';',
            escape: Some(b'\\'),
            trim: true,
            ..CsvConfig::default()
        };
        let mut fields = Vec::new();
        assert!(split_line_into(r#" é ;"\"€\\\ü""#, &config, &mut fields));
        assert_eq!(fields[0].text, "é");
        assert_eq!(fields[1].text, r#""€\\ü"#);
        let blanked = blank_columns("é,\"€,😀\",ü", &CsvConfig::default(), |c| c == 1).unwrap();
        assert_eq!(blanked, "é,,ü".as_bytes());
    }
}
