//! Which code under `src/` names a thing. Comments and `#[cfg(test)]` items are not read.

use std::fs;

use crate::{collect, repository};

/// Every file under `src/` whose code names `name`, by path from the checkout, with the lines that do (`naming`).
pub fn files_naming(name: &str) -> Vec<(String, Vec<usize>)> {
    let root = &repository();
    let mut files = Vec::new();
    collect(&root.join("src"), &["rs"], &mut files);
    files.sort();
    (files.iter())
        .filter_map(|path| {
            let lines = naming(&fs::read_to_string(path).ok()?, name);
            let shown = path.strip_prefix(root).unwrap_or(path).to_string_lossy();
            (!lines.is_empty()).then(|| (shown.replace('\\', "/"), lines))
        })
        .collect()
}

/// The lines of `text` that name `name`, 1-based, outside comments and `#[cfg(test)]` items. An item ends at
/// the first line that closes a brace at its attribute's indent, as rustfmt writes it.
fn naming(text: &str, name: &str) -> Vec<usize> {
    let lines: Vec<&str> = text.lines().collect();
    let mut found = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if line.trim() == "#[cfg(test)]" {
            let indent = &line[..line.len() - line.trim_start().len()];
            let mut j = i + 1;
            while lines.get(j).is_some_and(|l| l.trim_start().starts_with("#[")) {
                j += 1;
            }
            if lines.get(j).is_some_and(|l| !l.trim_end().ends_with(';')) {
                let close = format!("{indent}}}");
                while lines.get(j).is_some_and(|l| !l.starts_with(&close)) {
                    j += 1;
                }
            }
            i = j + 1;
            continue;
        }
        if code(line).contains(name) {
            found.push(i + 1);
        }
        i += 1;
    }
    found
}

/// `line` up to its comment: the first `//` outside a string.
fn code(line: &str) -> &str {
    let mut quoted = false;
    let bytes = line.as_bytes();
    for (i, b) in bytes.iter().enumerate() {
        match b {
            b'"' if i == 0 || bytes[i - 1] != b'\\' => quoted = !quoted,
            b'/' if !quoted && bytes.get(i + 1) == Some(&b'/') => return &line[..i],
            _ => {}
        }
    }
    line
}

#[test]
fn a_test_item_and_a_comment_name_nothing() {
    let text = "use serde_json::Value;\n// serde_json\n#[cfg(test)]\nuse serde_json::json;\n#[cfg(test)]\n\
                mod tests {\n    use serde_json::json;\n}\nfn f() {\n    #[cfg(test)]\n    #[allow(unused)]\n    \
                fn g() {\n        serde_json::json!({});\n    }\n    serde_json::to_string(&1);\n}\n";
    assert_eq!(naming(text, "serde_json"), [1, 15]);
    let text = "#[cfg(test)]\nconst X: u8 = {\n    1\n};\nfn f() { serde_json::to_string(&1); }\n\
                let u = \"http://x\"; serde_json::to_string(&u);\n";
    assert_eq!(naming(text, "serde_json"), [5, 6]);
    let text = "#[cfg(test)]\nfn h(\n    a: u8,\n) -> u8 {\n    serde_json::json!(a);\n}\nserde_json::json!(1);\n";
    assert_eq!(naming(text, "serde_json"), [7]);
}
