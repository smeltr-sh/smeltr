//! The website files the GUI imports reach every build of it. Two lists name them by hand: Vite's `fs.allow`
//! (`gui-frontend/vite.config.ts`) and the GUI's sources in `tools/frontends.json`, which build.rs uses to tell that
//! `dist` is stale; and `.dockerignore` must not keep them out of the image build. A file missing from one builds
//! everywhere else and breaks that one build.

use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};

use regex::Regex;

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: &str) -> String {
    std::fs::read_to_string(root().join(path)).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

/// `path` with its `..` resolved, `/`-separated.
fn normalize(path: &Path) -> String {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            c => out.push(c),
        }
    }
    out.to_string_lossy().replace('\\', "/")
}

/// Every `website/` file the GUI's own sources import, from the repository root. Its tests run only from the
/// checkout, so their imports are left out.
fn imports() -> BTreeSet<String> {
    let quoted = Regex::new(r#"['"]((?:\.\./)+website/[^'"]+)['"]"#).unwrap();
    let mut out = BTreeSet::new();
    let mut dirs = vec![root().join("gui-frontend/src")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                dirs.push(path);
            } else if !name.contains(".test.") {
                let Ok(text) = std::fs::read_to_string(&path) else {
                    continue;
                };
                for m in quoted.captures_iter(&text) {
                    let rel = dir.strip_prefix(root()).unwrap().join(&m[1]);
                    out.insert(normalize(&rel));
                }
            }
        }
    }
    out
}

/// The `website/` paths `text` names in quotes, with the prefix before `website/` dropped.
fn quoted_site_paths(text: &str) -> BTreeSet<String> {
    let quoted = Regex::new(r#"['"](?:\.\./)*(website/[^'"]+)['"]"#).unwrap();
    quoted
        .captures_iter(text)
        .map(|m| m[1].trim_end_matches('/').to_string())
        .collect()
}

/// What `.dockerignore` keeps out of `website/`.
fn dockerignored() -> Vec<String> {
    read(".dockerignore")
        .lines()
        .map(|l| l.trim().trim_end_matches('/'))
        .filter(|l| *l == "website" || l.starts_with("website/"))
        .map(str::to_string)
        .collect()
}

#[test]
fn every_build_of_the_gui_carries_the_website_files_it_imports() {
    let imports = imports();
    assert!(!imports.is_empty(), "found no website imports in gui-frontend/src");
    let lists = [
        (
            "gui-frontend/vite.config.ts fs.allow",
            quoted_site_paths(&read("gui-frontend/vite.config.ts")),
        ),
        ("tools/frontends.json", quoted_site_paths(&read("tools/frontends.json"))),
    ];
    let mut missing = Vec::new();
    let ignored = dockerignored();
    for import in &imports {
        if let Some(e) = ignored
            .iter()
            .find(|e| import == *e || import.starts_with(&format!("{e}/")))
        {
            missing.push(format!(
                "{import} is kept out of the image build by .dockerignore's {e}"
            ));
        }
        for (name, list) in &lists {
            if !list.iter().any(|e| import == e || import.starts_with(&format!("{e}/"))) {
                missing.push(format!("{import} is missing from {name}"));
            }
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

/// `just check` runs `check-frontend` and `website` beside the Rust checks, which embed `gui-frontend/dist` and
/// `website/leader-docs`. A build that emptied either folder would fail a compile that is reading it.
#[test]
fn the_frontend_checks_leave_the_embedded_outputs_alone() {
    let justfile = read("justfile");
    for (recipe, output) in [("check-frontend", "--outDir ../target/"), ("website", " -- ../target/")] {
        let builds: Vec<&str> = justfile
            .lines()
            .skip_while(|line| !line.starts_with(&format!("{recipe}:")))
            .skip(1)
            .take_while(|line| line.starts_with(' '))
            .filter(|line| line.contains("run build"))
            .collect();
        assert!(!builds.is_empty(), "{recipe} builds nothing");
        for build in builds {
            assert!(build.contains(output), "{recipe} builds into the checkout:{build}");
        }
    }
}
