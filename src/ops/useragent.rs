//! `parseUserAgent(text)`: the browser, operating system and device a User-Agent header names.
//!
//! The rules are uap-core's (`useragent/regexes.yaml`, Apache-2.0), compiled into the binary, so every worker built
//! from one commit reads a header alike; `just uap-refresh` takes the current ones. Each of the three lists is tried in
//! order and its first match wins, as uap-core specifies and Elastic's `user_agent` processor does. The object names
//! its fields as that processor does: `name` and `device.name` are `Other` where no rule matches.

use std::collections::HashMap;
use std::sync::OnceLock;

use regex::{Regex, RegexBuilder, RegexSet, RegexSetBuilder};

use super::stdfuncs::Field;
use super::webops::{ObjectBuilder, Value};
use crate::core::column::{Column, DataType};
use crate::core::ctx::Ctx;

const REGEXES: &str = include_str!("useragent/regexes.yaml");

/// What `parseUserAgent` returns.
pub(crate) const USER_AGENT: &[(&str, Field)] = &[
    ("name", Field::Leaf(DataType::Str)),
    ("version", Field::Leaf(DataType::Str)),
    ("os", Field::Object(OS)),
    ("device", Field::Object(DEVICE)),
];

const OS: &[(&str, Field)] = &[
    ("name", Field::Leaf(DataType::Str)),
    ("version", Field::Leaf(DataType::Str)),
    ("full", Field::Leaf(DataType::Str)),
];

const DEVICE: &[(&str, Field)] = &[("name", Field::Leaf(DataType::Str))];

/// One header, read.
#[derive(Clone, Debug, PartialEq, Default)]
struct UserAgent {
    name: String,
    version: Option<String>,
    os_name: Option<String>,
    os_version: Option<String>,
    device_name: String,
}

impl UserAgent {
    /// Returns the value of the field at `path`, as `USER_AGENT` names the field, or `None` when the user agent shows
    /// no value there.
    fn get(&self, path: &[&str]) -> Option<Value<'_>> {
        fn s(v: &str) -> Option<Value<'_>> {
            Some(Value::Str(v.into()))
        }
        match path {
            ["name"] => s(&self.name),
            ["version"] => s(self.version.as_deref()?),
            ["os", "name"] => s(self.os_name.as_deref()?),
            ["os", "version"] => s(self.os_version.as_deref()?),
            ["os", "full"] => Some(Value::Str(self.os_full()?.into())),
            ["device", "name"] => s(&self.device_name),
            _ => None,
        }
    }

    /// `os.full`: the name, then the version where there is one.
    fn os_full(&self) -> Option<String> {
        let name = self.os_name.as_ref()?;
        Some(match &self.os_version {
            Some(version) => format!("{name} {version}"),
            None => name.clone(),
        })
    }
}

/// `parseUserAgent(text)`. A header met twice in a batch is read once.
pub(crate) fn parse_user_agent(ctx: &mut Ctx, ins: &[&Column]) -> Column {
    let len = ins[0].len();
    let v = ins[0].var().unwrap();
    let rules = rules();
    let mut seen: HashMap<&[u8], UserAgent> = HashMap::new();
    let mut b = ObjectBuilder::new(ctx, USER_AGENT, len);
    for i in 0..len {
        if !v.validity.is_valid(i) {
            b.push(ctx, &|_| None);
            continue;
        }
        let text = v.get(i);
        let ua = seen
            .entry(text)
            .or_insert_with(|| rules.read(&String::from_utf8_lossy(text)));
        b.push(ctx, &|path| ua.get(path));
    }
    b.finish(ctx)
}

static RULES: OnceLock<Rules> = OnceLock::new();

/// The three lists of rules, compiled once per process, when the first plan that calls `parseUserAgent` compiles.
/// Building them takes longer than a `while` may run.
pub(crate) fn rules() -> &'static Rules {
    RULES.get_or_init(|| Rules::parse(REGEXES))
}

pub(crate) struct Rules {
    agents: RuleList,
    systems: RuleList,
    devices: RuleList,
}

impl Rules {
    fn read(&self, text: &str) -> UserAgent {
        let agent = self.agents.first(text);
        let system = self.systems.first(text);
        let device = self.devices.first(text);
        UserAgent {
            name: agent
                .as_ref()
                .and_then(|m| m.name.clone())
                .unwrap_or_else(|| "Other".into()),
            version: agent.as_ref().and_then(Match::version),
            os_name: system.as_ref().and_then(|m| m.name.clone()),
            os_version: system.as_ref().filter(|m| m.name.is_some()).and_then(Match::version),
            device_name: device.and_then(|m| m.name).unwrap_or_else(|| "Other".into()),
        }
    }

    /// The YAML uap-core writes: three lists of maps, each value one single-quoted string on its own line.
    fn parse(yaml: &str) -> Rules {
        let mut lists: HashMap<&str, Vec<HashMap<&str, String>>> = HashMap::new();
        let mut list = "";
        for line in yaml.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if !line.starts_with(' ') {
                list = trimmed.trim_end_matches(':');
                continue;
            }
            let (entry, starts) = match trimmed.strip_prefix("- ") {
                Some(rest) => (rest, true),
                None => (trimmed, false),
            };
            let (key, value) = entry
                .split_once(": ")
                .unwrap_or_else(|| panic!("regexes.yaml: `{line}` is not `key: 'value'`"));
            let value = value
                .strip_prefix('\'')
                .and_then(|v| v.strip_suffix('\''))
                .unwrap_or_else(|| panic!("regexes.yaml: `{line}` is not single-quoted"))
                .replace("''", "'");
            let rules = lists.entry(list).or_default();
            if starts {
                rules.push(HashMap::new());
            }
            rules
                .last_mut()
                .unwrap_or_else(|| panic!("regexes.yaml: `{line}` before any rule"))
                .insert(key, value);
        }
        let mut take =
            |name: &str, keys: [&'static str; 5]| RuleList::new(lists.remove(name).unwrap_or_default(), keys);
        Rules {
            agents: take(
                "user_agent_parsers",
                [
                    "family_replacement",
                    "v1_replacement",
                    "v2_replacement",
                    "v3_replacement",
                    "v4_replacement",
                ],
            ),
            systems: take(
                "os_parsers",
                [
                    "os_replacement",
                    "os_v1_replacement",
                    "os_v2_replacement",
                    "os_v3_replacement",
                    "os_v4_replacement",
                ],
            ),
            devices: take("device_parsers", ["device_replacement", "", "", "", ""]),
        }
    }
}

/// uap-core's rules are long alternations; the regex crate's limits are sized for hand-written patterns.
const SIZE: usize = 64 << 20;

/// One list: its rules in order, and a set over them that names which match.
struct RuleList {
    set: RegexSet,
    rules: Vec<Rule>,
}

struct Rule {
    regex: Regex,
    /// The name's replacement, then the four version parts'. `None` takes the capture group of that place.
    replacements: [Option<String>; 5],
}

/// What a rule read: the name, and the version's four parts.
struct Match {
    name: Option<String>,
    parts: [Option<String>; 4],
}

impl Match {
    /// `major.minor.patch.build`, as far as the parts go without a gap.
    fn version(&self) -> Option<String> {
        let mut out = self.parts[0].clone()?;
        for part in &self.parts[1..] {
            match part {
                Some(p) => {
                    out.push('.');
                    out.push_str(p);
                }
                None => break,
            }
        }
        Some(out)
    }
}

impl RuleList {
    fn new(entries: Vec<HashMap<&str, String>>, keys: [&'static str; 5]) -> RuleList {
        let mut patterns = Vec::with_capacity(entries.len());
        let mut rules = Vec::with_capacity(entries.len());
        for mut e in entries {
            let source = e.remove("regex").expect("regexes.yaml: a rule with no regex");
            let pattern = match e.get("regex_flag").map(String::as_str) {
                Some("i") => format!("(?i){source}"),
                _ => source,
            };
            let replacements = keys.map(|k| (!k.is_empty()).then(|| e.get(k).cloned()).flatten());
            let regex = RegexBuilder::new(&pattern)
                .size_limit(SIZE)
                .build()
                .unwrap_or_else(|err| panic!("regexes.yaml: `{pattern}`: {err}"));
            patterns.push(pattern);
            rules.push(Rule { regex, replacements });
        }
        let set = RegexSetBuilder::new(&patterns)
            .size_limit(SIZE)
            .dfa_size_limit(SIZE)
            .build()
            .expect("regexes.yaml: the rules as one set");
        RuleList { set, rules }
    }

    /// The first rule that matches `text`, read.
    fn first(&self, text: &str) -> Option<Match> {
        let i = self.set.matches(text).into_iter().next()?;
        let rule = &self.rules[i];
        let caps = rule.regex.captures(text)?;
        let group = |n: usize| caps.get(n).map(|m| m.as_str()).filter(|s| !s.is_empty());
        // A replacement names a group as `$1`; the place's own group fills in where it has none.
        let fill = |place: usize| -> Option<String> {
            let out = match &rule.replacements[place] {
                Some(r) => substitute(r, &group),
                None => group(place + 1)?.to_string(),
            };
            let out = out.trim();
            (!out.is_empty()).then(|| out.to_string())
        };
        Some(Match {
            name: fill(0),
            parts: [fill(1), fill(2), fill(3), fill(4)],
        })
    }
}

/// `template` with each `$1` to `$9` replaced by that group, or by nothing where it did not take part.
fn substitute<'a>(template: &str, group: &dyn Fn(usize) -> Option<&'a str>) -> String {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        match (c, chars.peek().and_then(|d| d.to_digit(10))) {
            ('$', Some(n)) if n > 0 => {
                chars.next();
                out.push_str(group(n as usize).unwrap_or(""));
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::id::FunctionId;
    use crate::plan::config::{FunctionConfig, FunctionKind, PipelineConfig, Step};

    /// A header that names a browser and its version, and an operating system and its version, has a value at every
    /// leaf `USER_AGENT` names, so `UserAgent::get` returns a value for each leaf's path.
    #[test]
    fn a_full_header_has_a_value_at_every_leaf() {
        let ua = rules().read(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 \
             Safari/537.36",
        );
        let mut paths = Vec::new();
        for (name, field) in USER_AGENT {
            match field {
                Field::Leaf(_) => paths.push(vec![*name]),
                Field::Object(inner) => paths.extend(inner.iter().map(|(leaf, _)| vec![*name, *leaf])),
            }
        }
        for path in paths {
            assert!(ua.get(&path).is_some(), "{path:?}");
        }
    }

    #[test]
    fn compiling_a_call_builds_the_rules() {
        let pipeline = PipelineConfig {
            id: 0,
            name: "p".into(),
            body: vec![Step::Function(FunctionConfig::new(
                FunctionId::new(0),
                FunctionKind::Code {
                    body: "i = 0; while (i < 2) { i = i + 1; agent = parseUserAgent(\"curl/8.0\"); }".into(),
                },
            ))],
            step_ids: Default::default(),
            lookup_tables: Default::default(),
            grok_patterns: Default::default(),
            produces: Vec::new(),
        };
        crate::plan::compile::compile(&pipeline, &crate::plan::fields::SourceMeta::NONE).unwrap();
        assert!(RULES.get().is_some());
    }
}
