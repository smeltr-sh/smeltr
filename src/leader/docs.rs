//! The user docs the website publishes, as the Markdown this build shipped with, for the GUI's docs panel and the AI
//! agent to read: the same Markdown the site serves beside each page.
//!
//! build.rs embeds them from the website's build, which `just frontends` runs; a binary built without that build has
//! none. Each page is cut into sections at its headings; the first section is the page's opening, under its title.

use std::collections::HashSet;
use std::sync::LazyLock;

use serde::{Deserialize, Serialize};

/// The most hits one search answers.
pub(crate) const MAX_HITS: usize = 20;

/// The most bytes of a section a hit quotes on each side of the first word it matched.
const SNIPPET: usize = 120;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Page {
    /// The page's path on the website, `/docs/...`.
    pub path: String,
    pub title: String,
    pub sections: Vec<Section>,
}

#[derive(Clone, Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct Section {
    /// The heading's id on the page; empty for the page's opening.
    pub id: String,
    /// 1 for the page's opening, 2 and on for its headings.
    pub level: u8,
    pub heading: String,
    /// Markdown, from the heading on; the opening also holds what stands before the title.
    text: String,
}

/// A section a search matched.
#[derive(Clone, Debug, PartialEq, Serialize, schemars::JsonSchema)]
pub struct Hit {
    path: String,
    title: String,
    /// The heading's id, or where it has none, the id of the last heading before it that has one. Empty for the page's
    /// opening.
    section: String,
    heading: String,
    snippet: String,
}

/// The pages, by path.
pub struct Docs(Vec<Page>);

static DOCS: LazyLock<Docs> = LazyLock::new(|| {
    Docs(
        crate::embedded::file("docs", "docs.json").map_or_else(Vec::new, |json| {
            serde_json::from_slice(json).expect("docs.json is the generator's")
        }),
    )
});

/// The docs this build shipped with.
pub fn docs() -> &'static Docs {
    &DOCS
}

impl Docs {
    /// Every page, by path.
    pub fn pages(&self) -> &[Page] {
        &self.0
    }

    /// The sections whose text holds every word of `query`, ignoring case, at most [`MAX_HITS`]. Pages whose title
    /// holds the query come first, then sections whose heading holds it, then the other sections of those titled pages,
    /// then every other section. The API pages come after all of those, in the same order, because their many
    /// headings would otherwise fill the hits. A query with the word "API" ranks them with the rest.
    pub fn search(&self, query: &str) -> Vec<Hit> {
        let mut words: Vec<String> = query.split_whitespace().map(str::to_lowercase).collect();
        // Anyone may search, and a query of one word repeated thousands of times would keep a serving thread busy.
        let mut seen = HashSet::new();
        words.retain(|word| seen.insert(word.clone()));
        if words.is_empty() {
            return Vec::new();
        }
        let asks_for_api = words.iter().any(|w| w == "api");
        let holds = |text: &str| words.iter().all(|w| text.contains(w.as_str()));
        let mut found = Vec::new();
        for page in self.pages() {
            let titled = holds(&page.title.to_lowercase());
            let last = !asks_for_api && page.path.starts_with("/docs/api");
            let mut id = "";
            for section in &page.sections {
                if !section.id.is_empty() {
                    id = &section.id;
                }
                let text = section.text.to_lowercase();
                if holds(&text) {
                    let rank = match (titled, section.level) {
                        (true, 1) => 0,
                        _ if holds(&section.heading.to_lowercase()) => 1,
                        (true, _) => 2,
                        (false, _) => 3,
                    };
                    found.push(((last, rank), page, id, section, text));
                }
            }
        }
        // Stable, so sections of one rank stay in page order.
        found.sort_by_key(|(rank, ..)| *rank);
        found.truncate(MAX_HITS);
        found
            .into_iter()
            .map(|(_, page, id, section, text)| Hit {
                path: page.path.clone(),
                title: page.title.clone(),
                section: id.into(),
                heading: section.heading.clone(),
                snippet: snippet(&section.text, &text, &words[0], SNIPPET),
            })
            .collect()
    }

    /// The page at `path`, `/docs/...`.
    pub fn page(&self, path: &str) -> Option<&Page> {
        self.pages().iter().find(|p| p.path == path)
    }

    /// One page's opening, or with `section` that heading's text and everything under it. `None` when there is no such
    /// page or heading.
    pub fn read(&self, path: &str, section: Option<&str>) -> Option<String> {
        let page = self.page(path)?;
        let sections = match section {
            None => &page.sections[..1],
            Some(id) => {
                let start = page.sections.iter().position(|s| s.id == id)?;
                let level = page.sections[start].level;
                let end = page.sections[start + 1..]
                    .iter()
                    .position(|s| s.level <= level)
                    .map_or(page.sections.len(), |n| start + 1 + n);
                &page.sections[start..end]
            }
        };
        Some(
            sections
                .iter()
                .map(|s| s.text.as_str())
                .collect::<Vec<_>>()
                .join("\n\n"),
        )
    }
}

/// Up to `reach` bytes of `text` either side of where `word` first occurs in `lower`, its lowercase, cut on whole
/// characters and marked with `…` at each cut.
pub fn snippet(text: &str, lower: &str, word: &str, reach: usize) -> String {
    // Lowercasing can change a character's length, so a position in `lower` may not be one in `text`; then quote the
    // text's start.
    let at = if lower.len() == text.len() {
        lower.find(word).unwrap_or(0)
    } else {
        0
    };
    let start = text.floor_char_boundary(at.saturating_sub(reach));
    let end = text.floor_char_boundary(at + word.len() + reach);
    let before = if start > 0 { "…" } else { "" };
    let after = if end < text.len() { "…" } else { "" };
    format!("{before}{}{after}", &text[start..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn docs() -> Docs {
        let section = |id: &str, level: u8, text: &str| Section {
            id: id.into(),
            level,
            heading: text.trim_start_matches('#').trim().into(),
            text: text.into(),
        };
        let page = |path: &str, sections: Vec<Section>| Page {
            path: path.into(),
            title: sections[0].heading.clone(),
            sections,
        };
        Docs(vec![
            page(
                "/docs/sources/kafka",
                vec![
                    section("", 1, "# Kafka\n\nReads topics."),
                    section("consumer", 2, "## Consumer group\n\nOne Kafka consumer per worker."),
                    section("offsets", 3, "### Offsets\n\nCommitted after a batch lands."),
                    section("tls", 2, "## TLS\n\nThe broker's certificate."),
                ],
            ),
            page(
                "/docs/sources/http",
                vec![section("", 1, "# HTTP\n\nThe consumer posts rows.")],
            ),
        ])
    }

    #[test]
    fn a_page_reads_its_opening_or_a_heading_with_what_is_under_it() {
        let docs = docs();
        let kafka = "/docs/sources/kafka";
        let consumer = docs.read(kafka, Some("consumer")).unwrap();
        assert!(consumer.starts_with("## Consumer group") && consumer.contains("### Offsets"));
        assert!(!consumer.contains("# Kafka") && !consumer.contains("## TLS"));
        assert_eq!(docs.read(kafka, None).unwrap(), "# Kafka\n\nReads topics.");
        assert_eq!(docs.read(kafka, Some("no-such-heading")), None);
        assert_eq!(docs.read("/docs/no-such-page", None), None);
    }

    #[test]
    fn a_search_finds_the_sections_holding_every_word() {
        let docs = docs();
        let found =
            |q: &str| -> Vec<(String, String)> { docs.search(q).into_iter().map(|h| (h.path, h.section)).collect() };
        assert_eq!(
            found("KAFKA consumer"),
            [("/docs/sources/kafka".into(), "consumer".into())]
        );
        assert_eq!(found("consumer").len(), 2);
        assert!(found("").is_empty());
        assert!(found("zzzz-no-such-word").is_empty());
    }

    #[test]
    fn a_search_of_a_repeated_word_finds_what_the_word_finds() {
        let docs = docs();
        let once = docs.search("consumer kafka");
        assert!(!once.is_empty());
        assert_eq!(docs.search("consumer Consumer consumer kafka consumer"), once);
    }

    #[test]
    fn a_search_puts_titles_then_headings_first() {
        let section = |id: &str, level: u8, heading: &str, text: &str| Section {
            id: id.into(),
            level,
            heading: heading.into(),
            text: text.into(),
        };
        let page = |path: &str, title: &str, sections: Vec<Section>| Page {
            path: path.into(),
            title: title.into(),
            sections,
        };
        let docs = Docs(vec![
            page("/a", "Delivery", vec![section("", 1, "Delivery", "Kafka too.")]),
            page(
                "/b",
                "Kafka",
                vec![
                    section("", 1, "Kafka", "# Kafka"),
                    section("start", 2, "Start", "Where Kafka starts."),
                    section("", 3, "Late", "Kafka's late records."),
                ],
            ),
            page("/c", "Secrets", vec![section("kafka", 2, "Kafka security", "Kafka's.")]),
        ]);
        let found: Vec<(String, String)> = docs.search("kafka").into_iter().map(|h| (h.path, h.section)).collect();
        let at = |path: &str, section: &str| (path.to_string(), section.to_string());
        assert_eq!(
            found,
            [
                at("/b", ""),
                at("/c", "kafka"),
                at("/b", "start"),
                at("/b", "start"),
                at("/a", "")
            ]
        );
    }

    #[test]
    fn a_search_puts_the_api_pages_last_unless_it_asks_for_the_api() {
        let page = |path: &str, text: &str| Page {
            path: path.into(),
            title: text.into(),
            sections: vec![Section {
                id: String::new(),
                level: 1,
                heading: text.into(),
                text: text.into(),
            }],
        };
        let docs = Docs(vec![
            page("/docs/api/routes", "API settings"),
            page("/docs/sources/http-api", "HTTP API settings"),
        ]);
        let found = |q: &str| -> Vec<String> { docs.search(q).into_iter().map(|h| h.path).collect() };
        assert_eq!(found("settings"), ["/docs/sources/http-api", "/docs/api/routes"]);
        assert_eq!(found("settings API"), ["/docs/api/routes", "/docs/sources/http-api"]);
    }

    #[test]
    fn a_snippet_quotes_around_the_word_on_char_boundaries() {
        let text = format!("{}needle{}", "é".repeat(100), "ü".repeat(100));
        let quoted = snippet(&text, &text, "needle", SNIPPET);
        assert!(quoted.starts_with('…') && quoted.ends_with('…') && quoted.contains("needle"));
        assert_eq!(
            snippet("short needle", "short needle", "needle", SNIPPET),
            "short needle"
        );
    }
}
