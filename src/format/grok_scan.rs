//! Compiling a `GrokConfig` into regexes and matching one row against them.
//!
//! A `RegexSet` finds every candidate that matches in one pass; only the first match in declared order then pays for
//! capture extraction. Extraction reads the captures one after another, each with a small regex of its own (`Part`),
//! because one regex that tracks every capture at once is slower. When a part fails to match, one regex reads all
//! the captures.
//!
//! Every pattern is built with `.` matching a newline. One `_raw` is one record and the source sets that boundary, so
//! a newline inside it is data like any other byte; line-bounded `.` is inherited from tools where the newline *is*
//! the record separator, and there it silently truncates a multi-line message at its first line. `(?-s)` inside a
//! pattern restores the line-bounded meaning for one element, which is why this needs no config surface.

use std::collections::HashMap;

use regex::{RegexBuilder, RegexSet, RegexSetBuilder};
use regex_automata::{Anchored, Input, Span, meta};
use regex_syntax::hir::{Hir, HirKind, Look};

use crate::format::grok_pattern::{self, GrokError, Holds};
use crate::plan::config::{GrokConfig, GrokPatterns};
use crate::regex_cache::CachedRegex;

#[derive(Debug)]
pub struct Matcher {
    regexes: CachedRegex<Regexes>,
    /// What each capture holds: its pattern's type where every candidate that captures it gives it the same one, else
    /// text.
    holds: HashMap<String, Holds>,
}

/// What a matcher matches a row with.
#[derive(Clone, Debug)]
struct Regexes {
    set: RegexSet,
    patterns: Vec<Pattern>,
}

/// One candidate, cut into the parts that read its captures.
#[derive(Clone, Debug)]
struct Pattern {
    /// The capture names by index, `None` for a capture without one.
    names: Vec<Option<String>>,
    /// The pattern without `rest`, as one part.
    whole: Part,
    /// `whole`, cut at its captures.
    parts: Vec<Part>,
    /// The capture that ends the pattern and takes all the text left, such as `%{GREEDYDATA:message}`. No regex
    /// includes it, because a regex that did would read to the end of the text to match it.
    rest: Option<usize>,
}

/// A stretch of a pattern, matched from where the part before it ended.
#[derive(Clone, Debug)]
struct Part {
    regex: meta::Regex,
    /// The capture this part reads: the part's match less its last `literal` bytes. `None` where the part has no
    /// capture, or where its own regex reads the ones it has.
    capture: Option<usize>,
    /// The length of the literal that follows the capture. The part's regex matches it too, so that a capture that can
    /// contain that literal, such as `%{DATA}` or `%{NOTSPACE}`, ends where the whole pattern would end it.
    literal: usize,
}

/// One row's match: the candidate that matched and what it captured.
pub struct Matched<'t> {
    pub(crate) pattern: usize,
    text: &'t str,
    /// Where each capture is in `text`, by its index in the pattern. `None` where it took no part in the match.
    captures: Vec<Option<Span>>,
    #[cfg(test)]
    names: Vec<Option<String>>,
}

impl<'t> Matched<'t> {
    /// A named capture's text, or `None` where the group did not participate.
    #[cfg(test)]
    pub(crate) fn name(&self, name: &str) -> Option<&'t str> {
        self.get(self.names.iter().position(|n| n.as_deref() == Some(name))?)
    }

    /// The text of the capture at the index that `Matcher::capture_index` gave.
    pub(crate) fn get(&self, capture: usize) -> Option<&'t str> {
        self.captures[capture].map(|span| &self.text[span.range()])
    }
}

/// `pattern` as the `regex` crate parses it with the options a `Matcher` compiles it with.
fn parse(pattern: &str) -> Hir {
    regex_syntax::ParserBuilder::new()
        .dot_matches_new_line(true)
        .build()
        .parse(pattern)
        .expect("the `regex` crate compiled it")
}

/// The elements of a pattern that match one after another.
fn elements(pattern: &Hir) -> &[Hir] {
    match pattern.kind() {
        HirKind::Concat(elements) => elements,
        _ => std::slice::from_ref(pattern),
    }
}

/// `pattern` without the capture that ends it and takes all the text left, and that capture's index, if `pattern` ends
/// with one.
fn split_rest(pattern: Hir) -> (Hir, Option<usize>) {
    let all = elements(&pattern);
    if let [before @ .., last] = all.strip_suffix(&[Hir::look(Look::End)]).unwrap_or(all)
        && let HirKind::Capture(c) = last.kind()
        && *c.sub == parse(".*")
    {
        return (Hir::concat(before.to_vec()), Some(c.index as usize));
    }
    (pattern, None)
}

impl Part {
    fn new(elements: &[Hir]) -> Result<Part, Box<meta::BuildError>> {
        let mut elements = elements.to_vec();
        let mut capture = None;
        let literal = match elements.get(1).map(Hir::kind) {
            Some(HirKind::Literal(l)) => l.0.len(),
            _ => 0,
        };
        // A regex with no captures in it finds where its match ends more quickly than one that tracks them.
        if elements.len() == 1 + usize::from(literal > 0)
            && let HirKind::Capture(c) = elements[0].kind()
            && captures_in(&c.sub) == 0
        {
            capture = Some(c.index as usize);
            elements[0] = (*c.sub).clone();
        }
        // The one-pass engine is mostly for tracking captures, so a part whose regex tracks none leaves it out. With a
        // `\b`, as in `%{WORD}`, that engine takes 300 KB.
        let config = meta::Config::new().onepass(capture.is_none());
        let regex = meta::Regex::builder()
            .configure(config)
            .build_from_hir(&Hir::concat(elements))?;
        Ok(Part {
            regex,
            capture,
            literal,
        })
    }
}

fn captures_in(pattern: &Hir) -> usize {
    pattern.properties().explicit_captures_len()
}

impl Pattern {
    /// Cuts `whole` into parts at its top-level captures. Captures with nothing between them share a part, because
    /// where one ends depends on what the next can match.
    fn new(names: Vec<Option<String>>, whole: &Hir, rest: Option<usize>) -> Result<Pattern, Box<meta::BuildError>> {
        let mut parts = Vec::new();
        let mut left = elements(whole);
        while !left.is_empty() {
            let capturing = left.iter().take_while(|h| captures_in(h) > 0).count();
            let (part, after) = left.split_at(match left.get(capturing).map(Hir::kind) {
                _ if capturing == 0 => left.iter().take_while(|h| captures_in(h) == 0).count(),
                Some(HirKind::Literal(_)) => capturing + 1,
                _ => capturing,
            });
            parts.push(Part::new(part)?);
            left = after;
        }
        let whole = Part::new(elements(whole))?;
        Ok(Pattern {
            names,
            whole,
            parts,
            rest,
        })
    }

    /// Where the captures of the first match in `text` are, by index, or `None` where nothing matches.
    fn captures(&self, text: &str) -> Option<Vec<Option<Span>>> {
        self.read(&self.parts, text, 0).or_else(|| {
            let start = self.whole.regex.find(text)?.start();
            let moved = (start > 0).then(|| self.read(&self.parts, text, start)).flatten();
            moved.or_else(|| self.read(std::slice::from_ref(&self.whole), text, start))
        })
    }

    /// Match `parts` one after another from `start`, each taking the match it prefers. A regex chooses its match
    /// by what its first part prefers, then its second, and so on, so when every part matches this way the whole regex
    /// would have captured the same. `None` where a part does not match, though the whole pattern still may: an
    /// earlier part may need a shorter or longer match.
    fn read(&self, parts: &[Part], text: &str, start: usize) -> Option<Vec<Option<Span>>> {
        let mut captures = vec![None; self.names.len()];
        let mut slots = vec![None; 2 * self.names.len()];
        let mut at = start;
        for part in parts {
            let input = Input::new(text).range(at..).anchored(Anchored::Yes);
            let end = if part.regex.captures_len() == 1 {
                part.regex.search_half(&input)?.offset()
            } else {
                part.regex.search_slots(&input, &mut slots)?;
                for (capture, ends) in captures.iter_mut().zip(slots.as_chunks::<2>().0) {
                    if let [Some(start), Some(end)] = ends {
                        *capture = Some(Span::from(start.get()..end.get()));
                    }
                }
                slots[1]?.get()
            };
            if let Some(index) = part.capture {
                captures[index] = Some(Span::from(at..end - part.literal));
            }
            at = end;
        }
        if let Some(index) = self.rest {
            captures[index] = Some(Span::from(at..text.len()));
        }
        Some(captures)
    }
}

/// A name `%{NAME}` can spell and every reader of it agrees on.
fn is_pattern_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

impl Matcher {
    /// Expand and compile every pattern in `config`, in order. A pattern the `regex` crate cannot compile is an `Err`.
    /// Called once per `Parser` step at plan-compile time and reused by every batch.
    pub(crate) fn compile(config: &GrokConfig) -> Result<Matcher, GrokError> {
        Self::compile_with(config, &GrokPatterns::new())
    }

    /// `compile`, naming the bundle's `shared` patterns too. A step's own pattern may not take a shared one's name:
    /// one name would then mean two patterns in one group.
    pub(crate) fn compile_with(config: &GrokConfig, shared: &GrokPatterns) -> Result<Matcher, GrokError> {
        if let Some((name, _)) = config.custom_patterns.iter().find(|(n, _)| shared.contains_key(n)) {
            return Err(GrokError(format!(
                "`{name}` is already on the Grok patterns page. Rename this one, or use that one"
            )));
        }
        if config.patterns.is_empty() {
            return Err(GrokError("grok parser needs at least one pattern".to_string()));
        }
        let mut exprs = Vec::with_capacity(config.patterns.len());
        let mut patterns = Vec::with_capacity(config.patterns.len());
        let mut holds: HashMap<String, Holds> = HashMap::new();
        for p in &config.patterns {
            let (expanded, typed) = grok_pattern::expand_with(p, config, shared)?;
            let whole = RegexBuilder::new(&expanded)
                .dot_matches_new_line(true)
                .build()
                .map_err(|e| GrokError(format!("pattern `{p}` is not a valid regex: {e}")))?;
            for name in whole.capture_names().flatten() {
                let h = typed
                    .iter()
                    .find(|(n, _)| n == name)
                    .map_or_else(Holds::text, |(_, h)| h.clone());
                let held = holds.entry(name.to_string()).or_insert_with(|| h.clone());
                if *held != h {
                    *held = Holds::text();
                }
            }
            let names = whole.capture_names().map(|n| n.map(String::from)).collect();
            let (before, rest) = split_rest(parse(&expanded));
            let pattern = Pattern::new(names, &before, rest)
                .map_err(|e| GrokError(format!("pattern `{p}` failed to compile: {e}")))?;
            exprs.push(before.to_string());
            patterns.push(pattern);
        }
        let set = RegexSetBuilder::new(&exprs)
            .dot_matches_new_line(true)
            .build()
            .map_err(|e| GrokError(format!("pattern set failed to compile: {e}")))?;
        Ok(Matcher {
            regexes: CachedRegex::new(Regexes { set, patterns }),
            holds,
        })
    }

    /// What is wrong with the pattern `name` of a bundle's patterns `shared`: a built-in's name, or a definition
    /// that does not compile against the bundle's patterns and the built-ins alone. A step's own patterns are not in scope, so a
    /// shared pattern means the same in every step.
    pub(crate) fn check_pattern(name: &str, shared: &GrokPatterns) -> Result<(), GrokError> {
        if grok_pattern::is_builtin(name) {
            Err(GrokError(format!("`{name}` is a built-in pattern")))
        } else if !is_pattern_name(name) {
            Err(GrokError(format!(
                "`{name}` is not a pattern name. Use letters, digits and underscores"
            )))
        } else {
            let config = GrokConfig {
                patterns: vec![format!("%{{{name}}}")],
                custom_patterns: Vec::new(),
                split_dots: false,
            };
            Self::compile_with(&config, shared).map(|_| ())
        }
    }

    /// Every name the patterns capture, in pattern order, each once. A capture can be minted by a nested pattern the
    /// top-level text never names, so this reads the compiled regexes rather than the pattern strings.
    pub(crate) fn capture_names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for pattern in &self.regexes.compiled().patterns {
            for name in pattern.names.iter().flatten() {
                if !names.contains(&name.as_str()) {
                    names.push(name);
                }
            }
        }
        names
    }

    /// What the capture `name` holds: its pattern's type where every candidate that captures it gives it the same one,
    /// else text.
    pub(crate) fn holds(&self, name: &str) -> Holds {
        self.holds.get(name).cloned().unwrap_or_else(Holds::text)
    }

    /// The first candidate (declared order) that matches `text`, with its captures, or `None`. One pattern needs no
    /// set pass: its own capture search already answers whether it matches.
    pub(crate) fn match_row<'t>(&self, text: &'t str) -> Option<Matched<'t>> {
        let (pattern, captures) = self.regexes.matching(|Regexes { set, patterns }| {
            let pattern = match patterns.len() {
                1 => Some(0),
                _ => set.matches(text).iter().next(),
            };
            let found = pattern.and_then(|pattern| Some((pattern, patterns[pattern].captures(text)?)));
            let allocated = found.as_ref().map_or(0, |(_, captures)| size_of_val(&captures[..]));
            (found, allocated)
        })?;
        Some(Matched {
            pattern,
            text,
            captures,
            #[cfg(test)]
            names: self.regexes.compiled().patterns[pattern].names.clone(),
        })
    }

    /// How many candidate patterns there are.
    pub(crate) fn pattern_count(&self) -> usize {
        self.regexes.compiled().patterns.len()
    }

    /// The index of the capture `name` in candidate `pattern`, if it has one.
    pub(crate) fn capture_index(&self, pattern: usize, name: &str) -> Option<usize> {
        self.regexes.compiled().patterns[pattern]
            .names
            .iter()
            .position(|n| n.as_deref() == Some(name))
    }
}

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::*;
    use crate::fuzz;

    fn cfg(patterns: &[&str]) -> GrokConfig {
        GrokConfig {
            split_dots: true,
            patterns: patterns.iter().map(|s| s.to_string()).collect(),
            custom_patterns: vec![],
        }
    }

    /// A capture holds its pattern's type; text where nothing types it, and where candidates disagree.
    #[test]
    fn a_capture_holds_its_patterns_type() {
        use crate::core::column::DataType;
        use crate::plan::config::TimeSource;
        let config = cfg(&[
            "%{INT:n} %{NUMBER:f} %{HTTPDATE:t} %{TIMESTAMP_ISO8601:iso} (?P<raw>[0-9]+) %{INT:both}",
            "%{WORD:both} %{INT:n}",
        ]);
        let m = Matcher::compile(&config).unwrap();
        let ty = |name| m.holds(name).ty;
        assert_eq!(ty("n"), DataType::I64);
        assert_eq!(ty("f"), DataType::F64);
        assert_eq!(ty("raw"), DataType::Str);
        assert_eq!(ty("both"), DataType::Str, "one candidate types it i64, the other str");
        assert_eq!(
            m.holds("t").time_source,
            Some(TimeSource::Format("%d/%b/%Y:%H:%M:%S %z".into()))
        );
        assert_eq!(m.holds("iso").time_source, Some(TimeSource::Auto));
    }

    /// The whole-line built-ins name fields as ECS does, so each holds the type ECS gives it: `http.version` and
    /// `log.syslog.version` are keywords.
    #[test]
    fn a_whole_line_capture_holds_its_ecs_type() {
        use crate::core::column::DataType;
        let apache = Matcher::compile(&cfg(&["%{COMMONAPACHELOG}"])).unwrap();
        assert_eq!(apache.holds("http.version").ty, DataType::Str);
        assert_eq!(apache.holds("timestamp").ty, DataType::DateTime);
        let syslog = Matcher::compile(&cfg(&["%{SYSLOG5424LINE}"])).unwrap();
        assert_eq!(syslog.holds("log.syslog.version").ty, DataType::Str);
        let line = Matcher::compile(&cfg(&["%{SYSLOGLINE}"])).unwrap();
        assert_eq!(line.holds("process.pid").ty, DataType::I64);
    }

    #[test]
    fn empty_pattern_list_is_a_compile_error() {
        assert!(Matcher::compile(&cfg(&[])).is_err());
    }

    #[test]
    fn a_backreference_fails_to_compile() {
        let config = GrokConfig {
            split_dots: true,
            patterns: vec![r#"(?P<q>['"])x\k<q>"#.into()],
            custom_patterns: vec![],
        };
        assert!(Matcher::compile(&config).is_err());
    }

    #[test]
    fn first_matching_pattern_wins() {
        let m = Matcher::compile(&cfg(&["%{INT:n}", "%{WORD:w}"])).unwrap();
        let caps = m.match_row("42").unwrap();
        assert_eq!(caps.name("n").unwrap(), "42");
        assert!(caps.name("w").is_none());
    }

    #[test]
    fn falls_through_to_a_later_candidate_when_an_earlier_one_does_not_match() {
        let m = Matcher::compile(&cfg(&["^%{INT:n}$", "%{WORD:w}"])).unwrap();
        let caps = m.match_row("hello").unwrap();
        assert_eq!(caps.name("w").unwrap(), "hello");
    }

    #[test]
    fn no_candidate_matching_is_none() {
        let m = Matcher::compile(&cfg(&["^%{INT:n}$"])).unwrap();
        assert!(m.match_row("hello").is_none());
    }

    /// The split exists to save work, never to change an answer. Every shape here is read twice: once through
    /// the matcher, once through the whole pattern compiled as one regex, which is what the split stands in for.
    #[test]
    fn a_split_reads_what_the_whole_pattern_reads() {
        for (pattern, input) in [
            ("<%{INT:pri}> %{WORD:w} %{GREEDYDATA:rest}", "x <14> ab cd\nef"),
            ("%{GREEDYDATA:rest}", "any line\nat all"),
            ("%{WORD:w}|%{GREEDYDATA:rest}", "hello world"),
            ("%{WORD:w}|%{GREEDYDATA:rest}", "!! not a word"),
            ("(?:a|b) %{GREEDYDATA:rest}", "b rest here"),
            ("(?i)^<%{INT:pri}> %{GREEDYDATA:rest}", "<14> abc\ndef"),
            ("^<%{INT:pri}> (?-s)%{GREEDYDATA:rest}", "<14> abc\ndef"),
            ("^(?-s:%{WORD:w}) %{GREEDYDATA:rest}", "ab cd\nef"),
            ("(?U)(?P<a>x)(?P<rest>.*)", "xyz"),
            ("^<%{INT:pri}> %{DATA:rest}", "<14> abc\ndef"),
            ("%{WORD:a} %{GREEDYDATA:b} %{GREEDYDATA:c}", "a b c d"),
            ("(?x) ^a\\ # (?P<rest>.*)", "a bcdef"),
            ("(?<U>x)(?:y)%{GREEDYDATA:rest}", "xyz rest here"),
            ("^%{INT:n}$", "42"),
            // The capture can contain the literal after it, so it ends at the last one that lets the rest match.
            ("^%{NOTSPACE:host}: %{GREEDYDATA:rest}", "web:1: up"),
            ("^%{GREEDYDATA:text} user=%{WORD:user}$", "a user=b user=é"),
            // The match a capture prefers at first leaves nothing for the next one.
            ("^%{NOTSPACE:a}%{INT:n}$", "ab12"),
            ("^%{WORD:w}(?: %{INT:n})?%{GREEDYDATA:rest}$", "ab 12 cd"),
            ("^%{WORD:w}(?: %{INT:n})?%{GREEDYDATA:rest}$", "ab cd"),
        ] {
            let config = cfg(&[pattern]);
            let expanded = grok_pattern::expand(pattern, &config).unwrap();
            let whole = RegexBuilder::new(&expanded).dot_matches_new_line(true).build().unwrap();
            let m = Matcher::compile(&config).unwrap();

            let names: Vec<&str> = whole.capture_names().flatten().collect();
            assert_eq!(m.capture_names(), names, "{pattern}: capture names");

            let (got, want) = (m.match_row(input), whole.captures(input));
            assert_eq!(got.is_some(), want.is_some(), "{pattern}: matched");
            let (Some(got), Some(want)) = (got, want) else { continue };
            for name in &names {
                assert_eq!(
                    got.name(name),
                    want.name(name).map(|x| x.as_str()),
                    "{pattern}: capture `{name}`"
                );
            }
        }
    }

    #[test]
    fn a_greedy_tail_spans_newlines() {
        let m = Matcher::compile(&cfg(&["^<%{INT:pri}> %{GREEDYDATA:rest}"])).unwrap();
        let caps = m.match_row("<14> abc\ndef\nghi").unwrap();
        assert_eq!(caps.name("rest").unwrap(), "abc\ndef\nghi");
    }

    #[test]
    fn an_inline_negation_bounds_an_element_to_its_line() {
        let m = Matcher::compile(&cfg(&["^<%{INT:pri}> (?-s)%{GREEDYDATA:rest}"])).unwrap();
        let caps = m.match_row("<14> abc\ndef\nghi").unwrap();
        assert_eq!(caps.name("rest").unwrap(), "abc");
    }

    #[test]
    fn a_lazy_tail_still_captures_nothing() {
        let m = Matcher::compile(&cfg(&["^<%{INT:pri}> %{DATA:rest}"])).unwrap();
        assert_eq!(m.match_row("<14> abc\ndef").unwrap().name("rest").unwrap(), "");
    }

    /// Widening `.` only adds matches, so a pattern that needed a literal newline to be crossed now matches where it
    /// did not.
    #[test]
    fn dot_crosses_a_newline_between_elements() {
        let m = Matcher::compile(&cfg(&["^a.b$"])).unwrap();
        assert!(m.match_row("a\nb").is_some());
    }

    /// The wrapper sets one flag; every other flag an author writes still means what it meant, wherever it sits.
    #[test]
    fn other_inline_flags_still_apply() {
        for (pattern, input, want) in [
            ("(?i)^(?<w>hello)$", "HELLO", "HELLO"),
            // The `a` is outside the group, so only `bc` is captured.
            ("^a(?i)(?<w>bc)$", "aBC", "BC"),
            ("^(?i:(?<w>abc))$", "ABC", "ABC"),
        ] {
            let m = Matcher::compile(&cfg(&[pattern])).unwrap();
            assert_eq!(
                m.match_row(input).and_then(|c| c.name("w").map(|x| x.to_string())),
                Some(want.to_string()),
                "{pattern}"
            );
        }
    }

    #[test]
    fn extended_mode_still_ignores_whitespace() {
        let m = Matcher::compile(&cfg(&["(?x) ^ (?<w>a b c) $"])).unwrap();
        assert_eq!(m.match_row("abc").unwrap().name("w").unwrap(), "abc");
    }

    /// `(?s)` is orthogonal to `(?m)`: what `.` matches is not what `^` and `$` anchor to.
    #[test]
    fn anchors_are_unaffected() {
        let m = Matcher::compile(&cfg(&["(?m)^(?<w>second)$"])).unwrap();
        assert_eq!(m.match_row("first\nsecond").unwrap().name("w").unwrap(), "second");

        let m = Matcher::compile(&cfg(&["^(?<w>a)$"])).unwrap();
        assert!(
            m.match_row("a\nb").is_none(),
            "without `(?m)`, `$` is still the end of the record"
        );
    }

    #[test]
    fn numbered_groups_keep_their_index() {
        let m = Matcher::compile(&cfg(&["^(a)(?<w>b)$"])).unwrap();
        let caps = m.match_row("ab").unwrap();
        assert_eq!(caps.get(1).unwrap(), "a");
        assert_eq!(caps.name("w").unwrap(), "b");
    }

    /// The message quotes what the author wrote. Setting the flag on the builder rather than wrapping the pattern is
    /// what keeps it that way -- a `(?s:...)` wrapper put its own `)` inside the reported text, which turned an
    /// unclosed character class into a bad range and pointed the caret at neither.
    #[test]
    fn a_bad_pattern_is_reported_as_written() {
        let err = Matcher::compile(&cfg(&["^(?<w>[a-"])).unwrap_err().to_string();
        assert!(err.contains("^(?<w>[a-"), "{err}");
        assert!(err.contains("unclosed character class"), "{err}");
        assert!(
            !err.contains("(?s"),
            "the message must not leak how the flag is set: {err}"
        );
    }

    #[test]
    fn a_top_level_alternation_is_covered_by_the_flag() {
        let m = Matcher::compile(&cfg(&["^a.b$|^c.d$"])).unwrap();
        assert!(m.match_row("a\nb").is_some());
        assert!(m.match_row("c\nd").is_some());
    }

    #[test]
    fn captures_a_realistic_multi_field_line() {
        let m = Matcher::compile(&cfg(&[
            r#"%{IP:client} - - \[%{HTTPDATE:ts}\] \"%{WORD:method} %{URIPATHPARAM:path} HTTP/%{NUMBER:httpver}\" %{INT:status} %{INT:bytes}"#,
        ]))
        .unwrap();
        let line = r#"10.0.0.1 - - [10/Oct/2000:13:55:36 -0700] "GET /index.html HTTP/1.1" 200 1043"#;
        let caps = m.match_row(line).unwrap();
        assert_eq!(caps.name("client").unwrap(), "10.0.0.1");
        assert_eq!(caps.name("method").unwrap(), "GET");
        assert_eq!(caps.name("path").unwrap(), "/index.html");
        assert_eq!(caps.name("status").unwrap(), "200");
        assert_eq!(caps.name("bytes").unwrap(), "1043");
    }

    /// Random patterns against random texts: the parts must read what the whole pattern, compiled as one regex, reads.
    #[test]
    fn grok_fuzz_the_parts_read_what_the_whole_pattern_reads() {
        const ELEMENTS: &[&str] = &[
            "(.*?)",
            "(.*)",
            r"(\S+)",
            r"(\S*?)",
            r"(\b\w+\b)",
            "([+-]?[0-9]+)",
            "([a-b]+)",
            "(a|ab)",
            "(ab|a)",
            "(a*?)",
            "(b{0,2})",
            "()",
            "(?i:(A))",
            r"(?-s:(.*))",
            "(a(b)?)",
            "(a){0}",
            r"((\w)+ )",
            "(?:(a)|b)",
            "(?: (a+))?",
            "(?:(a)|(b)|c)*",
            "(?:(.*?)-)?",
            "(?:a|é )",
            r"\s*",
            " ",
            "a",
            "b",
            "-",
            ":",
            "é",
            r"\b",
            r"\B",
            "^",
            "$",
            "(?m:$)",
            "|",
        ];
        const TEXT: &[&str] = &["a", "b", "ab", " ", "-", ":", "é", "日", "1", "\n", "A", "c"];
        /// Which of the three ways of reading a pattern gave the answer.
        const WAYS: [&str; 3] = ["from the start", "from where the match starts", "by the whole pattern"];
        let mut coverage = fuzz::Coverage::new(WAYS);
        fuzz::run(0..10_000, |seed| {
            let mut rng = fuzz::Rng::seeded(seed);
            let exprs: Vec<String> = (0..=rng.below(2))
                .map(|_| (0..=rng.below(6)).map(|_| *rng.pick(ELEMENTS)).collect())
                .collect();
            let candidates: Vec<&str> = exprs.iter().map(String::as_str).collect();
            let m = Matcher::compile(&cfg(&candidates)).map_err(|e| e.to_string())?;
            let whole: Vec<Regex> = exprs
                .iter()
                .map(|e| Regex::new(&format!("(?s:{e})")).unwrap())
                .collect();
            for _ in 0..20 {
                let text: String = (0..rng.below(12)).map(|_| *rng.pick(TEXT)).collect();
                let want = whole
                    .iter()
                    .enumerate()
                    .find_map(|(i, w)| Some((i, w.captures(&text)?)));
                let got = m.match_row(&text);
                if got.is_some() != want.is_some() {
                    return Err(format!("{exprs:?} on {text:?}: matched {}", got.is_some()));
                }
                let (Some(got), Some((candidate, want))) = (got, want) else {
                    continue;
                };
                if got.pattern != candidate {
                    return Err(format!(
                        "{exprs:?} on {text:?}: candidate {}, not {candidate}",
                        got.pattern
                    ));
                }
                for i in 1..want.len() {
                    let want = want.get(i).map(|m| m.as_str());
                    if got.get(i) != want {
                        return Err(format!(
                            "{exprs:?} on {text:?}: capture {i} is {:?}, not {want:?}",
                            got.get(i)
                        ));
                    }
                }
                let start = want.get(0).expect("the whole match").start();
                let pattern = &m.regexes.compiled().patterns[candidate];
                let way = match () {
                    _ if pattern.read(&pattern.parts, &text, 0).is_some() => 0,
                    _ if pattern.read(&pattern.parts, &text, start).is_some() => 1,
                    _ => 2,
                };
                coverage.reach(WAYS[way]);
            }
            Ok(())
        });
        coverage.assert_complete();
    }
}
