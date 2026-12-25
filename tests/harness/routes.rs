//! The leader's routes under `/api/`, as its sources register them, and those that need no session. Shared by the agent
//! catalog's test, which holds the catalog to them, and `gate-tests`, which holds the gate to them.

/// Routes that do not refuse a caller with no session: the public ones, and what workers and enrollment use.
pub const SESSIONLESS: &[(&str, &str)] = &[
    ("GET", "/api/auth/session"),
    ("POST", "/api/auth/login"),
    ("DELETE", "/api/auth/session"),
    ("POST", "/api/auth/session/activity"),
    ("PUT", "/api/auth/password"),
    ("GET", "/api/auth/oidc"),
    ("GET", "/api/auth/oidc/start"),
    ("GET", "/api/auth/oidc/callback"),
    ("GET", "/api/docs"),
    ("GET", "/api/health"),
    ("GET", "/api/docs/page"),
    ("POST", "/api/worker/heartbeat"),
    ("POST", "/api/worker/capture-report"),
    ("GET", "/api/worker/lookup-store/{oid}"),
    ("GET", "/api/worker/ledger"),
    ("POST", "/api/worker/enroll"),
    ("GET", "/api/worker/authority"),
    ("GET", "/api/worker/repo/{*path}"),
    ("POST", "/api/worker/repo/{*path}"),
];

/// Every `(method, path)` the sources under `src/` register under `/api/`, read from the sources: axum lists no
/// routes of a router.
pub fn registered() -> Vec<(String, String)> {
    let path = regex::Regex::new(r#"^\s*"(/api/[^"]+)""#).unwrap();
    let method = regex::Regex::new(r"(?:^|[\s.(:])(get|post|put|patch|delete)\(").unwrap();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    let mut dirs = vec![root.join("src")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                files.push(path);
            }
        }
    }
    // A module declared only for its parent's tests is a test, whatever it registers.
    let declared = regex::Regex::new(r"#\[cfg\(test\)\]\s*(?:pub\(crate\) )?mod (\w+);").unwrap();
    let tests: Vec<_> = (files.iter())
        .flat_map(|f| {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            // `x.rs` keeps its modules in `x/`; `mod.rs`, `lib.rs` and `main.rs` keep theirs beside them.
            let owns_dir = f
                .file_name()
                .is_some_and(|n| n == "mod.rs" || n == "lib.rs" || n == "main.rs");
            let dir = if owns_dir {
                f.parent().unwrap().to_path_buf()
            } else {
                f.with_extension("")
            };
            let names: Vec<_> = declared.captures_iter(&text).map(|c| c[1].to_string()).collect();
            names.into_iter().map(move |name| dir.join(name).with_extension("rs"))
        })
        .collect();
    files.retain(|f| !tests.contains(f));
    let mut found = Vec::new();
    for file in files.iter().filter(|f| f.extension().is_some_and(|e| e == "rs")) {
        // A test module's routes serve only its tests. rustfmt closes the module with a `}` alone on a line.
        let mut in_test_module = false;
        let mut after_cfg_test = false;
        let text: String = std::fs::read_to_string(file)
            .unwrap()
            .lines()
            .filter(|line| {
                let opens = after_cfg_test && line.starts_with("mod ") && line.ends_with('{');
                after_cfg_test = *line == "#[cfg(test)]";
                in_test_module = (in_test_module || opens) && *line != "}";
                !in_test_module && !opens
            })
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        // Each registration runs to the next, or to the end of its statement.
        for chunk in text.split(".route(").skip(1) {
            let chunk = chunk.split(";\n").next().unwrap_or_default();
            let Some(named) = path.captures(chunk) else {
                continue;
            };
            for verb in method.captures_iter(chunk) {
                found.push((verb[1].to_ascii_uppercase(), named[1].to_string()));
            }
        }
    }
    found.sort();
    found.dedup();
    assert!(found.len() > 100, "the routes were not found: {found:?}");
    found
}
