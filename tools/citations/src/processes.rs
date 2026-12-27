//! The only process smeltr starts is a runtime.
//!
//! A worker reports the CPU and memory of its supervisor and its runtime (`resources::own_processes`), and counts no
//! other process.

use crate::source::files_naming;

/// Each place that may make a `Command`, once for each time it does.
const ALLOWED: &[&str] = &[
    // A test-only module.
    "src/fake.rs",
    // The runtime.
    "src/worker/child.rs",
];

#[test]
fn a_runtime_is_the_only_process_started() {
    let found: Vec<_> = (files_naming("Command::new").into_iter())
        .flat_map(|(file, lines)| lines.into_iter().map(move |line| (file.clone(), line)))
        .collect();
    let files: Vec<_> = found.iter().map(|(file, _)| file.as_str()).collect();
    assert_eq!(
        files, ALLOWED,
        "the code that starts a process has changed: {found:?}. A process started any other way than \
         through `process::Contained::spawn` is missing from the CPU and memory a worker reports, and makes its \
         container look shared. Start it that way, then list its file in ALLOWED."
    );
}
