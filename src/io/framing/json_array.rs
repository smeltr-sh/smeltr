//! The JSON array framing: each element of the array a JSON pointer names is a frame, framed as its bytes arrive.
//!
//! ```text
//!   {"meta": {...}, "data": [ ELEMENT , ELEMENT ]}     arrayAt "/data"
//!   └──── read past ────────┘ └frame┘   └frame┘ └ read past
//! ```
//!
//! It reads structure only: where strings, objects and arrays open and close. What it reads past is never held, and
//! what it holds is one key of the pointer's path or one element, so it holds no more than the largest frame however
//! long the stream. Each byte is read once. An element is handed on as written, and decoding it is what finds a value
//! that is not JSON.

use super::{Discarding, Frame};
use crate::format::json_scan::Reader;

/// Where the array is, and how far the scan has read toward it and through it.
#[derive(Debug)]
pub(super) struct ArrayAt {
    /// The pointer as given, for an error to name.
    pointer: String,
    /// The pointer's tokens, unescaped.
    tokens: Vec<String>,
    /// How many tokens the value being read is under.
    level: usize,
    state: State,
    /// How much of what the framer holds past the end of the last frame the scan has read: a key or an element not yet whole.
    scanned: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    /// The value the first `level` tokens name comes next.
    Value,
    /// In the object of the path: a key, or its end.
    Key,
    /// A key, held from the end of the last frame until it ends.
    InKey(Lex),
    /// A key too long to be the token, read past.
    PastKey(Lex),
    /// The colon after a key, and whether the key is the token.
    Colon { matched: bool },
    /// In the array of the path: this item, or its end.
    Item(usize),
    /// A value off the path, read past. Then the object's next key, or this item of the array.
    Skipping(Lex, Option<usize>),
    /// In the array: an element, or its end.
    Elements,
    /// An element, held from the end of the last frame until it ends.
    Element(Lex),
    /// The rest of an element too long to keep, read past.
    Dropping(Lex),
    /// The array has ended, or the pointer leads nowhere: all that follows is read past.
    Done,
}

impl State {
    /// Whether it holds what it has read, as a key or an element held whole does, rather than reading past it.
    fn holds(self) -> bool {
        matches!(self, State::InKey(_) | State::Element(_))
    }
}

impl ArrayAt {
    /// The array at `pointer`, a JSON pointer: empty for a stream that is the array.
    pub(super) fn new(pointer: &str) -> ArrayAt {
        let tokens = match pointer {
            "" => Vec::new(),
            _ => pointer
                .strip_prefix('/')
                .unwrap_or(pointer)
                .split('/')
                .map(|token| token.replace("~1", "/").replace("~0", "~"))
                .collect(),
        };
        ArrayAt {
            pointer: pointer.to_string(),
            tokens,
            level: 0,
            state: State::Value,
            scanned: 0,
        }
    }

    /// The next frame in `held`, read from `start`, the end of the last frame. Err is where in `held` the stream stops being
    /// JSON, and why.
    pub(super) fn frame(&mut self, held: &[u8], start: usize, max: usize) -> Result<Frame, (usize, String)> {
        let rest = &held[start..];
        let mut at = std::mem::take(&mut self.scanned);
        // Where what is held whole starts in `rest`.
        let mut from = 0;
        loop {
            let Some(&b) = rest.get(at) else {
                return Ok(self.wait(start, from, at, max));
            };
            let unexpected = |at: usize, wanted: &str| Err((start + at, format!("{wanted} was expected")));
            match self.state {
                State::Done => return Ok(Frame::Blank(held.len())),
                _ if is_space(b) && self.between() => at += 1,
                State::Value if self.level == self.tokens.len() => match b {
                    b'[' => {
                        self.state = State::Elements;
                        at += 1;
                    }
                    // Held until it shows whether it is `null`.
                    b'n' if literal(&rest[at..]).is_none() => return Ok(self.hold(start, at)),
                    _ if rest[at..].starts_with(b"null") => self.state = State::Done,
                    _ => {
                        return Err((
                            start + at,
                            match self.pointer.as_str() {
                                "" => "the top value is not a JSON array".into(),
                                pointer => format!("the value at {pointer} is not a JSON array"),
                            },
                        ));
                    }
                },
                State::Value => {
                    self.state = match b {
                        b'{' => State::Key,
                        b'[' => State::Item(0),
                        // A scalar, so nothing is under it.
                        b'"' | b'-' | b'0'..=b'9' => State::Done,
                        _ => match literal(&rest[at..]) {
                            None => return Ok(self.hold(start, at)),
                            Some(true) => State::Done,
                            Some(false) => return unexpected(at, "a value"),
                        },
                    };
                    at += 1;
                }
                State::Key => match b {
                    b',' => at += 1,
                    // The path ends here.
                    b'}' => self.state = State::Done,
                    b'"' => {
                        from = at;
                        self.state = State::InKey(Lex::default());
                    }
                    _ => return unexpected(at, "a key"),
                },
                State::InKey(mut lex) | State::PastKey(mut lex) => match lex.scan(&rest[at..]) {
                    Lexed::Ended(n) => {
                        let matched = self.state.holds() && self.is_token(&rest[from..at + n]);
                        at += n;
                        self.state = State::Colon { matched };
                    }
                    Lexed::More => {
                        at = rest.len();
                        // A key of more bytes than the token escaped whole cannot be it.
                        let longest = self.tokens[self.level].len() * 6 + 2;
                        self.state = match self.state.holds() && at - from <= longest {
                            true => State::InKey(lex),
                            false => State::PastKey(lex),
                        };
                    }
                    Lexed::Unexpected(n) => return unexpected(at + n, "a key"),
                },
                State::Colon { matched } => match b {
                    b':' if matched => {
                        self.level += 1;
                        self.state = State::Value;
                        at += 1;
                    }
                    b':' => {
                        self.state = State::Skipping(Lex::default(), None);
                        at += 1;
                    }
                    _ => return unexpected(at, "a colon after a key"),
                },
                State::Item(i) => match b {
                    b',' => at += 1,
                    b']' => self.state = State::Done,
                    _ if self.tokens[self.level].parse() == Ok(i) => {
                        self.level += 1;
                        self.state = State::Value;
                    }
                    _ => self.state = State::Skipping(Lex::default(), Some(i + 1)),
                },
                State::Skipping(mut lex, then) => match lex.scan(&rest[at..]) {
                    Lexed::Ended(n) => {
                        at += n;
                        self.state = match then {
                            None => State::Key,
                            Some(i) => State::Item(i),
                        };
                    }
                    Lexed::More => {
                        at = rest.len();
                        self.state = State::Skipping(lex, then);
                    }
                    Lexed::Unexpected(n) => return unexpected(at + n, "a value"),
                },
                State::Elements => match b {
                    b',' => at += 1,
                    b']' => {
                        self.state = State::Done;
                        at += 1;
                    }
                    _ => {
                        from = at;
                        self.state = State::Element(Lex::default());
                    }
                },
                State::Element(mut lex) => match lex.scan(&rest[at..]) {
                    Lexed::Ended(n) => {
                        self.state = State::Elements;
                        let (element, next) = (start + from, start + at + n);
                        return Ok(match next - element > max {
                            true => Frame::Truncated(
                                element,
                                element + max,
                                Discarding::Octets((next - element - max) as u64),
                            ),
                            false => Frame::Message(element, next, next),
                        });
                    }
                    Lexed::More => {
                        at = rest.len();
                        self.state = State::Element(lex);
                    }
                    Lexed::Unexpected(n) => return unexpected(at + n, "an element"),
                },
                State::Dropping(mut lex) => match lex.scan(&rest[at..]) {
                    Lexed::Ended(n) => {
                        at += n;
                        self.state = State::Elements;
                    }
                    Lexed::More => {
                        at = rest.len();
                        self.state = State::Dropping(lex);
                    }
                    Lexed::Unexpected(n) => return unexpected(at + n, "an element"),
                },
            }
        }
    }

    /// Holds what it has read from `at`, a value not yet known, until more arrives.
    fn hold(&mut self, start: usize, at: usize) -> Frame {
        self.scanned = 0;
        match at {
            0 => Frame::Partial,
            _ => Frame::Blank(start + at),
        }
    }

    /// Whether whitespace here is between values rather than in one: a value read past or held reads its own.
    fn between(&self) -> bool {
        !matches!(
            self.state,
            State::InKey(_) | State::PastKey(_) | State::Element(_) | State::Dropping(_)
        ) && !matches!(self.state, State::Skipping(lex, _) if lex != Lex::default())
    }

    /// All it holds is read: what it reads past is let go, and what it holds stays for more to arrive. An element
    /// longer than the largest frame keeps the largest frame's worth, and the rest is read past.
    fn wait(&mut self, start: usize, from: usize, at: usize, max: usize) -> Frame {
        if !self.state.holds() {
            return match at {
                0 => Frame::Partial,
                _ => Frame::Blank(start + at),
            };
        }
        if let State::Element(lex) = self.state
            && at - from > max
        {
            self.state = State::Dropping(lex);
            self.scanned = at - from - max;
            return Frame::Truncated(start + from, start + from + max, Discarding::Nothing);
        }
        self.scanned = at - from;
        match from {
            0 => Frame::Partial,
            _ => Frame::Blank(start + from),
        }
    }

    /// Whether `key`, a key as written with its quotes, is the token the path takes at this level.
    fn is_token(&self, key: &[u8]) -> bool {
        let Ok(text) = std::str::from_utf8(key) else {
            return false;
        };
        Reader::of_str(text)
            .string()
            .is_ok_and(|key| key.is_some_and(|key| key == self.tokens[self.level]))
    }

    /// At the stream's end, what the framer holds of it from `start` to `end`: Err when it ends partway through its
    /// JSON, before the array ends or before the pointer is known to lead nowhere.
    pub(super) fn finish(&self, start: usize, end: usize) -> Result<(), (usize, String)> {
        match self.state {
            State::Done => Ok(()),
            // Nothing at all, or only whitespace.
            State::Value if self.level == 0 && start == end => Ok(()),
            _ => Err((end, "it ends partway through its JSON".into())),
        }
    }
}

/// Whether `rest` starts with `true`, `false` or `null`: `None` while it holds too little to tell.
fn literal(rest: &[u8]) -> Option<bool> {
    let word: &[u8] = match rest.first() {
        Some(b't') => b"true",
        Some(b'f') => b"false",
        Some(b'n') => b"null",
        _ => return Some(false),
    };
    if rest.len() < word.len() {
        return if word.starts_with(rest) { None } else { Some(false) };
    }
    Some(rest.starts_with(word))
}

/// JSON's whitespace.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

/// How far into one value the scan has read, as structure only: how deep, and whether in a string or an escape.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Lex {
    /// How many objects and arrays are open.
    depth: u64,
    string: bool,
    escape: bool,
    /// Whether the value is a number or a literal, which ends where whatever follows it starts.
    scalar: bool,
}

/// Where a value ends in what was read of it.
#[derive(Debug, PartialEq)]
enum Lexed {
    /// The value ends this many bytes in.
    Ended(usize),
    /// All of it is the value's, which goes on.
    More,
    /// What is this many bytes in is no value's.
    Unexpected(usize),
}

impl Lex {
    /// Reads the next of the value's bytes. A value starts at its first byte, never whitespace.
    fn scan(&mut self, bytes: &[u8]) -> Lexed {
        for (i, &b) in bytes.iter().enumerate() {
            if self.string {
                match b {
                    _ if self.escape => self.escape = false,
                    b'\\' => self.escape = true,
                    b'"' => {
                        self.string = false;
                        if self.depth == 0 {
                            return Lexed::Ended(i + 1);
                        }
                    }
                    _ => {}
                }
                continue;
            }
            let opens = self.depth == 0 && !self.scalar;
            match b {
                _ if self.scalar && (is_space(b) || b"{}[]\",:".contains(&b)) => return Lexed::Ended(i),
                b'"' => self.string = true,
                b'{' | b'[' => self.depth += 1,
                b'}' | b']' | b',' | b':' if opens => return Lexed::Unexpected(i),
                b'}' | b']' if self.depth > 0 => {
                    self.depth -= 1;
                    if self.depth == 0 {
                        return Lexed::Ended(i + 1);
                    }
                }
                _ if opens => self.scalar = true,
                _ => {}
            }
        }
        Lexed::More
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Framed, Framer, Framing, Malformed};

    /// The elements framed from `stream` at `pointer`, pushed whole and again split at every byte, which must agree.
    fn elements(pointer: &str, stream: &str, max: usize) -> Result<Vec<String>, Malformed> {
        let whole = framed(pointer, &[stream.as_bytes()], max)?;
        for split in 1..stream.len() {
            let (a, b) = stream.as_bytes().split_at(split);
            assert_eq!(framed(pointer, &[a, b], max)?, whole, "split at {split}");
        }
        let bytes: Vec<&[u8]> = stream.as_bytes().chunks(1).collect();
        assert_eq!(framed(pointer, &bytes, max)?, whole, "a byte at a time");
        Ok(whole)
    }

    fn framed(pointer: &str, pushes: &[&[u8]], max: usize) -> Result<Vec<String>, Malformed> {
        let mut framer = Framer::new(Framing::JsonArray(pointer.into()), max);
        let mut framed = Framed::default();
        for push in pushes {
            framer.push(push);
            framer.cut(&mut framed)?;
        }
        let dropped = framer.finish(&mut framed)?;
        let mut out: Vec<String> = framed
            .payloads()
            .into_iter()
            .map(|m| String::from_utf8(m).unwrap())
            .collect();
        if dropped > 0 {
            out.push(format!("<{dropped} dropped>"));
        }
        Ok(out)
    }

    #[test]
    fn each_element_is_a_frame_as_written() {
        let stream = r#" [ {"a": [1, "]"]} , "x\"]" ,3.5,null, [ ] ,true ] "#;
        assert_eq!(
            elements("", stream, 64).unwrap(),
            [r#"{"a": [1, "]"]}"#, r#""x\"]""#, "3.5", "null", "[ ]", "true"]
        );
    }

    #[test]
    fn the_pointer_leads_through_objects_and_arrays_past_what_is_off_it() {
        let stream = r#"{"skip": {"data": [9]}, "d~/a": 0, "data": [{"x": [0, 1]}, {"x": [2, [3, 4]]}]}"#;
        assert_eq!(elements("/data/1/x", stream, 64).unwrap(), ["2", "[3, 4]"]);
        assert_eq!(elements("/d~0~1a", r#"{"d~/a": [1]}"#, 64).unwrap(), ["1"]);
        // A key spelled with escapes is the key it reads as.
        assert_eq!(elements("/data", r#"{"data": [1]}"#, 64).unwrap(), ["1"]);
    }

    #[test]
    fn the_first_of_a_repeated_key_is_read() {
        assert_eq!(elements("/a", r#"{"a": [1], "a": [2]}"#, 64).unwrap(), ["1"]);
    }

    #[test]
    fn nothing_at_the_pointer_or_null_holds_no_frame() {
        for stream in [
            r#"{"b": [1]}"#,
            r#"{"a": null}"#,
            r#"{"b": {"a": [1]}}"#,
            "5",
            "null",
            "{}",
            "",
        ] {
            assert_eq!(elements("/a", stream, 64).unwrap(), Vec::<String>::new(), "{stream}");
        }
        assert_eq!(elements("", "null", 64).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn a_value_at_the_pointer_that_is_no_array_is_refused() {
        for (pointer, stream) in [
            ("/a", r#"{"a": {"b": 1}}"#),
            ("/a", r#"{"a": "x"}"#),
            ("/a", r#"{"a": 5}"#),
            ("", "1"),
        ] {
            assert!(framed(pointer, &[stream.as_bytes()], 64).is_err(), "{stream}");
        }
        assert!(framed("/a", &[b"{1: 2}"], 64).is_err());
        assert!(framed("/a", &[br#"{"b" 2}"#], 64).is_err());
    }

    #[test]
    fn a_value_on_the_path_that_is_not_json_is_refused() {
        for stream in ["<html>", "not json", "{\"a\": tru}", "{\"a\": nope}"] {
            let refused = framed("/a/0", &[stream.as_bytes()], 64).unwrap_err().what;
            assert!(refused.contains("a value was expected"), "{stream}: {refused}");
        }
        for stream in [
            "true",
            "false",
            "null",
            "\"x\"",
            "-1",
            "{\"a\": null}",
            "{\"b\": [nope]}",
        ] {
            assert_eq!(
                framed("/a/0", &[stream.as_bytes()], 64).unwrap(),
                Vec::<String>::new(),
                "{stream}"
            );
        }
    }

    #[test]
    fn a_stream_that_ends_partway_through_its_json_is_refused() {
        for (pointer, stream) in [
            ("", r#"[1, {"a": 2"#),
            ("", "[1, 2"),
            ("", "[1,"),
            ("/a", r#"{"b": 1"#),
            ("", "nu"),
        ] {
            assert!(framed(pointer, &[stream.as_bytes()], 64).is_err(), "{stream}");
        }
        assert_eq!(framed("", &[b"[1] "], 64).unwrap(), ["1"]);
    }

    #[test]
    fn an_element_over_the_largest_is_truncated_and_the_rest_read_past() {
        let long = format!(r#""{}""#, "x".repeat(20));
        let stream = format!(r#"[{long}, "a]", 1]"#);
        assert_eq!(elements("", &stream, 8).unwrap(), [&long[..8], r#""a]""#, "1"]);
        let mut framer = Framer::refusing(Framing::JsonArray(String::new()), 8);
        framer.push(stream.as_bytes());
        assert!(framer.cut(&mut Framed::default()).is_err());
    }

    #[test]
    fn what_is_read_past_is_not_held() {
        let mut framer = Framer::new(Framing::JsonArray("/data".into()), 64);
        let mut framed = Framed::default();
        framer.push(br#"{"skip": ""#);
        for _ in 0..1000 {
            framer.push(&[b'x'; 100]);
            framer.cut(&mut framed).unwrap();
        }
        framer.push(br#"", "data": [1]}"#);
        framer.cut(&mut framed).unwrap();
        assert!(framer.capacity() < 1000, "held {}", framer.capacity());
        assert_eq!(framed.payloads(), [b"1".to_vec()]);
    }
}
