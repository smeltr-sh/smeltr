//! Cutting bytes into records: text encoding, framing and line breaks.

use super::*;

/// The framing `dto` names, or `default`, the kind's own.
pub(in super::super) fn to_framing(dto: &FramingSettingsDto, default: FramingDto) -> Framing {
    match dto.framing_or(default) {
        // Validation refused a pattern that does not compile before any of this ran, so the fallback is unreachable.
        FramingDto::Lines => dto
            .line_breaker
            .as_deref()
            .and_then(to_line_breaker)
            .map_or(Framing::Lines, Framing::LineBreaker),
        FramingDto::Syslog => Framing::Syslog(dto.line_breaker.as_deref().and_then(to_line_breaker)),
        FramingDto::Object => Framing::Object,
        FramingDto::EscapedLines => Framing::EscapedLines,
        // Validation refused a length prefix or a fixed size that is absent or out of range.
        FramingDto::LengthPrefix => {
            let prefix = dto.length_prefix.expect("validation required a lengthPrefix");
            Framing::LengthPrefix(LengthPrefix {
                offset: prefix.offset as usize,
                width: prefix.bytes as usize,
                order: match prefix.order {
                    ByteOrderDto::Big => ByteOrder::Big,
                    ByteOrderDto::Little => ByteOrder::Little,
                },
                counts: match prefix.counts {
                    CountsDto::Rest => Counts::Rest,
                    CountsDto::Message => Counts::Message,
                },
            })
        }
        FramingDto::Fixed => Framing::Fixed(dto.fixed_bytes.expect("validation required fixedBytes") as usize),
    }
}

/// Each sourcetype's line breaker. One with none, or `PER_LINE`, is left out, as an event per line. Validation refused a
/// pattern that does not compile before any of this ran.
pub(in super::super) fn to_line_breakers(
    sourcetypes: &BTreeMap<String, SourcetypeDto>,
) -> BTreeMap<String, LineBreaker> {
    sourcetypes
        .iter()
        .filter_map(|(name, t)| {
            let pattern = t.line_breaker.as_deref().filter(|p| *p != PER_LINE)?;
            Some((name.clone(), to_line_breaker(pattern)?))
        })
        .collect()
}

/// The line breaker of `pattern`, or `None` when it does not compile.
fn to_line_breaker(pattern: &str) -> Option<LineBreaker> {
    regex::bytes::Regex::new(pattern).ok().map(LineBreaker)
}

/// Refuses a source's encoding label that names no encoding smeltr knows.
pub(in super::super) fn check_encoding(encoding: &EncodingLabel, id: &str, errors: &mut ItemErrors<'_>) {
    if Encoding::for_label(&encoding.0).is_none() {
        errors.at("encoding").push(format!(
            "source {id:?} declares encoding {:?}, which is not a name smeltr knows. Use \
             {:?} to detect per record, \"none\" for bytes that are not text, or a text \
             encoding's name (\"utf-8\", \"utf-16le\", \"windows-1252\", \"shift_jis\")",
            encoding.0,
            EncodingLabel::DEFAULT
        ));
    }
}

/// What `check_framing` checks a source's framing settings against: the source's id, its kind's own framing, and
/// the longest frame.
pub(in super::super) struct FramingCheck<'a> {
    pub(in super::super) dto: &'a FramingSettingsDto,
    pub(in super::super) default: FramingDto,
    pub(in super::super) id: &'a str,
    /// The longest message or record: no setting may need longer.
    pub(in super::super) max: u64,
    /// The reader's word for a frame: a receiver's "message", an object's "record".
    pub(in super::super) unit: &'a str,
}

/// Refuses a setting on a framing that does not read it: a line breaker off lines and syslog, a length prefix, a fixed
/// size or an array's pointer off its own framing. Also refuses a line breaker `check_line_breaker` refuses, a length
/// prefix or fixed size that is absent or that no frame of the longest could hold, and a pointer that is not a JSON
/// pointer.
pub(in super::super) fn check_framing(check: FramingCheck<'_>, errors: &mut ItemErrors<'_>) {
    let FramingCheck {
        dto,
        default,
        id,
        max,
        unit,
    } = check;
    let framing = dto.framing_or(default);
    let what = format!("source {id:?}");
    if let Some(line_breaker) = &dto.line_breaker {
        if let FramingDto::Lines | FramingDto::Syslog = framing {
            check_line_breaker(&what, line_breaker, errors.at("lineBreaker"));
        } else {
            errors.at("lineBreaker").push(format!(
                "{what} sets `line breaker`, which only lines and syslog framing read"
            ));
        }
    }
    match (framing, dto.length_prefix) {
        (FramingDto::LengthPrefix, None) => errors.at("lengthPrefix").push(format!(
            "{what} cuts {unit}s by a length prefix; give the length's size in bytes in `length size`, and its offset if any in `length offset`"
        )),
        (FramingDto::LengthPrefix, Some(prefix)) => {
            if !(1..=8).contains(&prefix.bytes) {
                errors.at("lengthPrefix").push(format!(
                    "{what} reads a length of {} bytes; it must be 1 to 8",
                    prefix.bytes
                ));
            } else if prefix.offset.saturating_add(prefix.bytes) > max {
                errors.at("lengthPrefix").push(format!(
                    "{what} reads a length that ends {} bytes into a {unit}, past the largest {unit} of {}",
                    prefix.offset.saturating_add(prefix.bytes),
                    bytes::exact(max as usize)
                ));
            }
        }
        (_, Some(_)) => errors.at("lengthPrefix").push(format!(
            "{what} sets `length size`, which only `lengthPrefix` framing reads"
        )),
        (_, None) => {}
    }
    match (framing, dto.fixed_bytes) {
        (FramingDto::Fixed, None) => errors.at("fixedBytes").push(format!(
            "{what} cuts {unit}s by a fixed size; give how many bytes in `record size`"
        )),
        (FramingDto::Fixed, Some(size)) if size == 0 || size > max => errors.at("fixedBytes").push(format!(
            "{what} cuts a {unit} every {size} bytes; it must be 1 to {}, the largest {unit}",
            bytes::exact(max as usize)
        )),
        (FramingDto::Fixed, Some(_)) | (_, None) => {}
        (_, Some(_)) => errors
            .at("fixedBytes")
            .push(format!("{what} sets `record size`, which only fixed framing reads")),
    }
}

/// Refuses a sourcetype named by a blank name, and a line breaker it gives that `check_line_breaker` refuses.
pub(in super::super) fn check_sourcetypes(
    id: &str,
    sourcetypes: &BTreeMap<String, SourcetypeDto>,
    errors: &mut ItemErrors<'_>,
) {
    let what = format!("source {id:?}");
    for (name, t) in sourcetypes {
        // A field is named by a static path, so a refusal names the sourcetype in its message.
        if name.trim().is_empty() {
            errors
                .at("sourcetypes")
                .push(format!("{what} names a sourcetype by a blank name"));
        }
        let what = format!("source {id}'s sourcetype {name:?}");
        if let Some(line_breaker) = &t.line_breaker {
            check_line_breaker(&what, line_breaker, errors.at("sourcetypes"));
        }
    }
}

/// Refuses a line breaker that is blank, not a pattern, has no capture group to mark the break, or matches no bytes
/// at all.
fn check_line_breaker(what: &str, pattern: &str, mut errors: ItemErrors<'_>) {
    if let Some(why) = line_breaker_refusal(what, pattern) {
        errors.push(why);
    }
}

/// Why a save refuses `pattern` as a line breaker, said of `what`, or `None` when it takes it. The editor asks this as
/// a line breaker is typed, so its verdict is the save's.
pub(crate) fn line_breaker_refusal(what: &str, pattern: &str) -> Option<String> {
    if pattern.trim().is_empty() {
        return Some(format!("{what} names a blank `line breaker` pattern"));
    }
    match regex::bytes::Regex::new(pattern) {
        Err(e) => Some(format!(
            "{what} ends an event where \"{pattern}\" matches, which is not a pattern: {e}"
        )),
        // `LineBreaker` drops the first group as the break.
        Ok(re) if re.captures_len() < 2 => Some(format!(
            "{what} ends an event where \"{pattern}\" matches, which has no capture group to mark the break"
        )),
        Ok(re) if re.is_match(b"") => Some(format!(
            "{what} ends an event where \"{pattern}\" matches, which can match no bytes at all, and so would break \
             between every byte"
        )),
        Ok(_) => None,
    }
}
