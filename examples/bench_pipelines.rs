//! Every reference pipeline maps its records to the documents it should,
//! and `log_run` is what `bench/bench-log.sh` times. A benchmark over a
//! pipeline that produces the wrong document measures nothing, so the
//! mapping checks run with the ordinary tests.

mod certs;
#[allow(dead_code)]
mod harness;
#[allow(dead_code)]
mod panos;
#[allow(dead_code)]
mod reference;

use reference::Pipeline;

const PANOS: Pipeline = Pipeline {
    name: "panos",
    line: panos::line,
    bundle: || panos::bundle(panos::Stage::Ecs),
    check: |rows, docs, kept| {
        assert_eq!(docs, rows, "every row should reach the destination");
        assert!(kept[0].pointer("/source/ip").is_some(), "source.ip");
    },
};

fn code(expr: &str) -> String {
    reference::bundle(vec![serde_json::json!({"id":"e","type":"eval","assignments":[{"target":"hit","expr":expr}]}),
        serde_json::json!({"id":"n","type":"eval","assignments":[{"target":"_raw","expr":"null"}]})], vec![])
}
const INCLUDES: Pipeline = Pipeline { name: "includes", line: reference::json_app::PIPELINE.line, bundle: || code(r#"_raw.includes("order placed")"#), check: |_, _, _| {} };
const LOWER: Pipeline = Pipeline { name: "lower", line: reference::json_app::PIPELINE.line, bundle: || code("_raw.toLowerCase()"), check: |_, _, _| {} };
const REGEX: Pipeline = Pipeline { name: "regex", line: reference::json_app::PIPELINE.line, bundle: || code("test(_raw, /order placed|stock reserved/)"), check: |_, _, _| {} };

const INT: Pipeline = Pipeline { name: "parseint", line: |i| (i * 7919).to_string(), bundle: || code("parseInt(_raw)"), check: |_, _, _| {} };

/// Every pipeline the benchmark log times, in the order it logs them.
const ALL: &[&Pipeline] = &[
    &reference::json_app::PIPELINE,
    &reference::k8s::PIPELINE,
    &reference::fortigate::PIPELINE,
    &PANOS,
    &INCLUDES,
    &LOWER,
    &REGEX,
    &INT,
    &reference::nginx::PIPELINE,
    &reference::cloudtrail::PIPELINE,
    &reference::asa::PIPELINE,
    &reference::suricata::PIPELINE,
];

fn maps(p: &Pipeline) {
    // Enough documents that each pipeline's rarer shapes are among them.
    let (r, sink) = reference::run(&(p.bundle)(), p.line, 2_000, 500, 300);
    let kept: Vec<serde_json::Value> = sink
        .kept()
        .iter()
        .map(|d| serde_json::from_slice(d).expect("the destination gets JSON"))
        .collect();
    assert!(!kept.is_empty(), "{}: no documents", p.name);
    (p.check)(r.rows, r.docs, &kept);
}

#[test]
fn json_app_maps() {
    maps(&reference::json_app::PIPELINE);
}

#[test]
fn k8s_maps() {
    maps(&reference::k8s::PIPELINE);
}

#[test]
fn fortigate_maps() {
    maps(&reference::fortigate::PIPELINE);
}

#[test]
fn panos_maps() {
    maps(&PANOS);
}

#[test]
fn nginx_maps() {
    maps(&reference::nginx::PIPELINE);
}

#[test]
fn cloudtrail_maps() {
    maps(&reference::cloudtrail::PIPELINE);
}

#[test]
fn asa_maps() {
    maps(&reference::asa::PIPELINE);
}

#[test]
fn suricata_maps() {
    maps(&reference::suricata::PIPELINE);
}

/// One run of the pipeline `BENCH_PIPELINE` names, printed as the line the
/// script parses, on a line of its own: the harness's `test log_run ...`
/// leaves the cursor mid-line. Unset, it prints the names instead, so the script runs
/// each in a process of its own and `perf stat` counts one pipeline.
///
/// `BENCH_THREADS` workers (1 unset) run it at once, each on a thread of its own with its own bundle, as a worker
/// process runs one per thread. Each loads its bundle on its own thread, since the lookup files sit in a directory
/// per thread, and all start together, so `secs` is the slowest one's wall time over every worker's documents.
#[test]
#[ignore = "a measurement, not an assertion: `just bench-log`"]
fn log_run() {
    let Ok(name) = std::env::var("BENCH_PIPELINE") else {
        let names: Vec<&str> = ALL.iter().map(|p| p.name).collect();
        println!("\nNAMES {}", names.join(" "));
        return;
    };
    let p = ALL.iter().find(|p| p.name == name).expect("a pipeline of that name");
    let threads: usize = std::env::var("BENCH_THREADS").map_or(1, |n| n.parse().expect("BENCH_THREADS is a count"));
    let start = std::sync::Barrier::new(threads);
    let runs: Vec<reference::Run> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let bundle = (p.bundle)();
                    start.wait();
                    reference::run(&bundle, p.line, 400_000, 5_000, 0).0
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().expect("a worker panicked"))
            .collect()
    });
    let sum = |f: fn(&reference::Run) -> u64| runs.iter().map(f).sum::<u64>();
    let secs = runs.iter().map(|r| r.wall.as_secs_f64()).fold(0.0, f64::max);
    println!(
        "\nBENCH rows={} docs={} bytes_in={} bytes_out={} secs={secs:.6}",
        sum(|r| r.rows),
        sum(|r| r.docs),
        sum(|r| r.bytes_in),
        sum(|r| r.bytes_out),
    );
}

/// The website demo replays what its staged fleet answered (`gui-frontend/src/demo/recorded.json`), and that
/// fleet's logs came from these generators (`reference::demo`). Once they write something else, the demo shows logs
/// they no longer make, so `just demo-fixtures` records it again, and their fingerprint beside it.
#[test]
fn the_demo_is_recorded_from_these_generators() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/gui-frontend/src/demo/recorded.fingerprint"
    );
    let recorded = std::fs::read_to_string(path).unwrap_or_default();
    assert_eq!(
        recorded.trim(),
        reference::demo::fingerprint(),
        "the generators changed since the demo was recorded: run `just demo-fixtures`"
    );
}
