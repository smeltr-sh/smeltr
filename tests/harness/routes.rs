//! The leader's routes under `/api/`, as its sources register them, and those outside the gate. Shared by the agent
//! catalog's test, which holds the catalog to them, and `gate-tests`, which holds the gate to them.

/// Routes outside the gate: signing in, and what workers and enrollment use, each with its own credential.
pub const UNGATED: &[(&str, &str)] = &[
    ("GET", "/api/auth/session"),
    ("POST", "/api/auth/login"),
    ("DELETE", "/api/auth/session"),
    ("POST", "/api/auth/session/activity"),
    ("PUT", "/api/auth/password"),
    ("GET", "/api/auth/oidc"),
    ("GET", "/api/auth/oidc/start"),
    ("GET", "/api/auth/oidc/callback"),
    ("POST", "/api/worker/heartbeat"),
    ("POST", "/api/worker/capture-report"),
    ("GET", "/api/worker/lookup-store/:oid"),
    ("GET", "/api/worker/ledger"),
    ("POST", "/api/worker/enroll"),
    ("GET", "/api/worker/authority"),
    ("GET", "/api/worker/repo/*path"),
    ("POST", "/api/worker/repo/*path"),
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
    // A module `main.rs` declares only for its tests is a test, whatever it registers.
    let main = std::fs::read_to_string(root.join("src/bin/smeltr/main.rs")).unwrap();
    let declared = regex::Regex::new(r"#\[cfg\(test\)\]\s*mod (\w+);").unwrap();
    let tests: Vec<_> = declared.captures_iter(&main).map(|c| format!("{}.rs", &c[1])).collect();
    files.retain(|f| !tests.iter().any(|t| f.file_name().is_some_and(|n| n == t.as_str())));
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
            let chunk = chunk.split(';').next().unwrap_or_default();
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
