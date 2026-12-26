//! `bench/bench-log.sh` on builds that are scripts printing a set speed: the order it runs them in, and which head
//! it calls slower than the log's previous one.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

fn sh(dir: &Path, script: &str) -> String {
    let out = Command::new("bash")
        .args(["-euc", script])
        .current_dir(dir)
        .output()
        .expect("bash runs");
    assert!(
        out.status.success(),
        "{script}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("the output is text")
}

fn executable(path: &Path, text: &str) {
    std::fs::write(path, text).expect("the script is written");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("the script is executable");
}

/// The shell line a stand-in build runs for a pipeline it times at `secs`.
fn takes(secs: &str) -> String {
    format!("echo 'BENCH rows=100 docs=100 bytes_in=100 bytes_out=100 secs={secs}'")
}

/// Logs a head over 2 rounds of pipelines `a` and `b`, where the reference takes 2 seconds, and the previous head and
/// the head run the shell lines `prev` and `head`. `logged` says whether the log has a row, which names the previous
/// head. Returns what the script printed, and each run it made as `pipeline build`.
fn log_a_head(logged: bool, prev: &str, head: &str) -> (String, Vec<String>) {
    static MADE: AtomicU32 = AtomicU32::new(0);
    let n = MADE.fetch_add(1, Ordering::Relaxed);
    let repo = &std::env::temp_dir().join(format!("smeltr-bench-log-{}-{n}", std::process::id()));
    std::fs::create_dir_all(repo).expect("a directory for the repository");
    sh(
        repo,
        "git init -q && git config user.name t && git config user.email t@example.com && git config commit.gpgsign false
         for side in ref prev head; do git commit -q --allow-empty -m $side; git tag $side; done
         mkdir -p bench target/bench-bins",
    );
    for file in ["bench-log.sh", "bench-plot.py"] {
        std::fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("bench").join(file),
            repo.join("bench").join(file),
        )
        .expect("the script is copied");
    }
    // No workload files here, so the id the script keeps builds under is that of an empty listing.
    let id = sh(repo, "sha1sum </dev/null | cut -c1-12");
    let commit = |side: &str| sh(repo, &format!("git rev-parse --short=8 {side}")).trim().to_string();
    for (side, run) in [("ref", takes("2").as_str()), ("prev", prev), ("head", head)] {
        executable(
            &repo.join(format!("target/bench-bins/{}-{}", commit(side), id.trim())),
            &format!(
                "#!/bin/sh\n[ -n \"$BENCH_PIPELINE\" ] || {{ echo 'NAMES a b'; exit; }}\n\
                 echo \"$BENCH_PIPELINE {side}\" >>runs\n{run}\n"
            ),
        );
    }
    // `perf stat -x, -e EVENTS -o FILE COMMAND...`
    executable(
        &repo.join("perf"),
        "#!/bin/sh\nprintf '100,,page-faults\\n100,,task-clock\\n' >\"$6\"\nshift 6\nexec \"$@\"\n",
    );
    if logged {
        sh(
            repo,
            &format!(
                "printf '| date | threads |\\n|---|---|\\n| 2026-01-01 | a | {} |\\n' >log.md",
                commit("prev")
            ),
        );
    }
    let printed = sh(
        repo,
        "BENCH_REF=ref BENCH_RUNS=2 BENCH_LOG=$PWD/log.md BENCH_PERF=$PWD/perf bash bench/bench-log.sh",
    );
    let runs = std::fs::read_to_string(repo.join("runs")).expect("the builds ran");
    std::fs::remove_dir_all(repo).expect("the repository is removed");
    (printed, runs.lines().map(str::to_string).collect())
}

#[test]
fn each_round_runs_every_pipeline_on_all_three_builds() {
    let round = ["a ref", "a prev", "a head", "b ref", "b prev", "b head"];
    assert_eq!(log_a_head(true, &takes("1"), &takes("1")).1, [round, round].concat());
}

#[test]
fn a_head_over_5_percent_slower_than_the_previous_one_is_called_slower() {
    let (printed, _) = log_a_head(true, &takes("1"), &takes("1.1"));
    assert!(printed.contains("| 1.82 |"), "the ratio is to the reference: {printed}");
    assert_eq!(printed.matches("0.909 of").count(), 2, "{printed}");
    assert_eq!(printed.matches(" SLOWER").count(), 2, "{printed}");
}

#[test]
fn a_head_within_5_percent_of_the_previous_one_is_not_called_slower() {
    let (printed, _) = log_a_head(true, &takes("1"), &takes("1.04"));
    assert_eq!(printed.matches("0.962 of").count(), 2, "{printed}");
    assert!(!printed.contains("SLOWER"), "{printed}");
}

#[test]
fn the_reference_stands_in_for_the_previous_head_of_an_empty_log() {
    let (printed, runs) = log_a_head(false, "exit 1", &takes("1"));
    assert_eq!(printed.matches("2.000 of").count(), 2, "{printed}");
    assert!(!runs.iter().any(|r| r.ends_with("prev")), "{runs:?}");
}

#[test]
fn a_pipeline_the_previous_head_fails_is_logged_without_a_comparison() {
    let (printed, _) = log_a_head(
        true,
        "[ \"$BENCH_PIPELINE\" = b ] || exit 1; echo BENCH docs=100 secs=1",
        &takes("1"),
    );
    assert_eq!(
        printed.matches("| 2.00 |").count(),
        2,
        "both pipelines log a ratio: {printed}"
    );
    assert!(!printed.contains("a: "), "{printed}");
    assert!(printed.contains("b: 1.000 of"), "{printed}");
}
