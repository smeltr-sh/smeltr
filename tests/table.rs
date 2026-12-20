//! The one table every row of a sweep goes to, connector and engine rows alike: each subject at each thread count, the
//! median of its rounds and their spread, and the check that a subject's records per thread-second hold as threads
//! grow.

use super::*;

/// What a row timed: the engine, and what it ran.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Subject {
    pub engine: &'static str,
    /// The connector and its link, or the pipeline and its transport.
    pub ran: String,
    /// The most records a second the harness can supply this row's input; `None` when it was not measured.
    pub ceiling: Option<f64>,
}

/// How one round of a row ended.
pub(crate) enum Ended {
    Measured(Measured),
    /// The row's service is not running.
    Skipped,
    Failed(String),
    /// The engine's output was not what smeltr's is, so it was not timed.
    CheckFailed(String),
}

/// One round of a subject at a thread count.
pub(crate) struct Run {
    pub subject: Subject,
    pub threads: usize,
    pub ended: Ended,
}

/// How far a row's records per thread-second may differ, up or down, from the same subject's at its fewest threads
/// while only the engine saturates.
pub(crate) const SCALING_WITHIN: f64 = 0.2;

fn measured<'a>(runs: &'a [Run], subject: &'a Subject) -> impl Iterator<Item = &'a Measured> {
    (runs.iter()).filter_map(move |r| match &r.ended {
        Ended::Measured(m) if r.subject == *subject => Some(m),
        _ => None,
    })
}

/// Returns `m`'s records per thread-second as a share of the mean over the rounds at `subject`'s fewest threads.
pub(crate) fn of_fewest(runs: &[Run], subject: &Subject, m: &Measured) -> f64 {
    let fewest = measured(runs, subject).map(|b| b.threads).min();
    let base: Vec<f64> = (measured(runs, subject))
        .filter(|b| Some(b.threads) == fewest)
        .map(Measured::records_per_thread_sec)
        .collect();
    m.records_per_thread_sec() / (base.iter().sum::<f64>() / base.len() as f64)
}

/// Returns smeltr's rows that have more threads than the same subject's fewest and whose records per thread-second
/// differ by more than `SCALING_WITHIN` from the subject's at its fewest threads, unless, at the row's thread count or
/// a lower one, the peer or the harness's cores saturated or the row was harness-bound. Another engine's rows show
/// their scaling in the table and fail nothing: this project can change smeltr, not them.
pub(crate) fn unscaled(runs: &[Run]) -> Vec<String> {
    (runs.iter())
        .filter_map(|r| {
            let Ended::Measured(m) = &r.ended else { return None };
            if r.subject.engine != "smeltr" {
                return None;
            }
            let share = of_fewest(runs, &r.subject, m);
            let above = measured(runs, &r.subject).any(|o| o.threads < m.threads);
            let harness = |o: &Measured| {
                r.subject
                    .ceiling
                    .is_some_and(|c| o.rows_per_sec() / c > engines::HEADROOM)
            };
            let outside = measured(runs, &r.subject).any(|o| o.threads <= m.threads && (o.outside() || harness(o)));
            (above && (share - 1.0).abs() > SCALING_WITHIN && !outside).then(|| {
                format!(
                    "{} {}: {} threads give {:.0}% of the records per thread-second of its fewest threads",
                    r.subject.engine,
                    r.subject.ran,
                    m.threads,
                    share * 100.0
                )
            })
        })
        .collect()
}

/// Returns the rows that failed or failed their check.
pub(crate) fn failed(runs: &[Run]) -> usize {
    (runs.iter())
        .filter(|r| matches!(r.ended, Ended::Failed(_) | Ended::CheckFailed(_)))
        .count()
}

/// Returns the table as markdown: one line for each subject and thread count, in the order they first ran, the thread
/// counts from fewest: the median of its rounds, and their spread.
pub(crate) fn markdown(runs: &[Run]) -> String {
    let mut out = String::from(
        "| Engine | Ran | Threads | records/s | MB/s in | MB/s out | Spread | records/thread-s | vs fewest threads | \
         Cores used | Peak memory | Service cores | Harness busy | Of harness ceiling | Bound by |\n\
         |---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n",
    );
    let mut subjects: Vec<&Subject> = Vec::new();
    for r in runs {
        if !subjects.contains(&&r.subject) {
            subjects.push(&r.subject);
        }
    }
    // One line, so a reason with a pipe or a newline keeps the table's shape.
    let one_line = |why: &str| why.replace('|', "/").replace('\n', " ");
    for subject in subjects {
        let mine: Vec<&Run> = runs.iter().filter(|r| r.subject == *subject).collect();
        let mut threads: Vec<usize> = mine.iter().map(|r| r.threads).collect();
        threads.sort_unstable();
        threads.dedup();
        for n in threads {
            let at: Vec<&Ended> = (mine.iter()).filter(|r| r.threads == n).map(|r| &r.ended).collect();
            let head = format!("| {} | {} | {n} |", subject.engine, subject.ran);
            let blank = " | | | | | | | | | | | |\n";
            let mut ok: Vec<&Measured> = Vec::new();
            for ended in &at {
                match ended {
                    Ended::Measured(m) => ok.push(m),
                    Ended::Skipped => {}
                    Ended::Failed(why) => out.push_str(&format!("{head} failed: {}{blank}", one_line(why))),
                    Ended::CheckFailed(why) => out.push_str(&format!("{head} check failed: {}{blank}", one_line(why))),
                }
            }
            if at.iter().any(|e| matches!(e, Ended::Failed(_) | Ended::CheckFailed(_))) {
                continue;
            }
            if ok.is_empty() {
                out.push_str(&format!("{head} skipped: no service{blank}"));
                continue;
            }
            ok.sort_by(|a, b| a.rows_per_sec().total_cmp(&b.rows_per_sec()));
            let median = ok[ok.len() / 2];
            let spread = (ok[ok.len() - 1].rows_per_sec() - ok[0].rows_per_sec()) / median.rows_per_sec();
            // A harness-bound row says so where its speed would be: it is not the engine's.
            let share = subject.ceiling.map(|c| median.rows_per_sec() / c);
            let speed = match share {
                Some(s) if s > engines::HEADROOM => format!("harness-bound, {:.0}", median.rows_per_sec()),
                _ => format!("{:.0}", median.rows_per_sec()),
            };
            out.push_str(&format!(
                "{head} {speed} | {:.1} | {} | {:.0}% | {:.0} | {:.0}% | {:.2} | {:.0} MB | {:.1} | {:.0}% | {} | \
                 {} |\n",
                median.mb_in_per_sec(),
                median.mb_out_per_sec().map_or(String::new(), |mb| format!("{mb:.1}")),
                spread * 100.0,
                median.records_per_thread_sec(),
                of_fewest(runs, subject, median) * 100.0,
                median.cpu_cores(),
                median.peak as f64 / 1e6,
                median.service_cores(),
                median.rest * 100.0,
                share.map_or(String::new(), |s| format!("{:.0}%", s * 100.0)),
                median.bound()
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subject(ran: &str) -> Subject {
        Subject {
            engine: "smeltr",
            ran: ran.into(),
            ceiling: None,
        }
    }

    /// A round at `threads` that read `rows` records in 10 seconds, its peer's busiest thread using `peer` seconds.
    fn at(threads: usize, rows: u64, peer: f64) -> Measured {
        Measured {
            rows,
            bytes_in: rows * 100,
            wall: Duration::from_secs(10),
            threads,
            peer: ("peer", peer),
            service: peer,
            cores: 1.0,
            engine: "smeltr",
            ..Measured::default()
        }
    }

    fn run(ran: &str, ended: Ended) -> Run {
        let threads = match &ended {
            Ended::Measured(m) => m.threads,
            _ => 2,
        };
        Run {
            subject: subject(ran),
            threads,
            ended,
        }
    }

    /// A row's records per thread-second may differ from the same subject's at its fewest threads by up to
    /// `SCALING_WITHIN` while only the engine saturates, and is not checked from the first thread count at which the
    /// peer or the harness's cores saturate. Only smeltr's rows are checked.
    #[test]
    fn a_row_scales_while_only_the_engine_saturates() {
        // `bound` names the transform threads before the peer, and the row is still exempt because the peer saturated.
        let both = Measured {
            transform: 18.0,
            ..at(2, 1_000_000, 9.0)
        };
        let runs = [
            run("a", Ended::Measured(at(1, 1_000_000, 0.0))),
            run("a", Ended::Measured(at(2, 1_800_000, 0.0))),
            run("a", Ended::Measured(at(4, 3_080_000, 0.0))),
            run("a", Ended::Measured(at(1, 1_000_000, 0.0))),
            run("a", Ended::Measured(at(2, 1_700_000, 0.0))),
            run("a", Ended::Measured(at(4, 3_400_000, 0.0))),
            run("b", Ended::Measured(at(1, 1_000_000, 0.0))),
            run("b", Ended::Measured(both)),
            run("b", Ended::Measured(at(4, 1_000_000, 0.0))),
            run("b shaped", Ended::Skipped),
            run("c", Ended::Measured(at(1, 1_000_000, 0.0))),
            run("c", Ended::Measured(at(1, 2_000_000, 0.0))),
            // A row past `HEADROOM` of the harness's ceiling is harness-bound, and fails nothing.
            Run {
                subject: Subject {
                    ceiling: Some(100_000.0),
                    ..subject("e")
                },
                ..run("e", Ended::Measured(at(1, 500_000, 0.0)))
            },
            Run {
                subject: Subject {
                    ceiling: Some(100_000.0),
                    ..subject("e")
                },
                ..run("e", Ended::Measured(at(4, 900_000, 0.0)))
            },
            // Another engine that does not scale fails nothing.
            Run {
                subject: Subject {
                    engine: "vector",
                    ..subject("d")
                },
                ..run("d", Ended::Measured(at(1, 1_000_000, 0.0)))
            },
            Run {
                subject: Subject {
                    engine: "vector",
                    ..subject("d")
                },
                ..run("d", Ended::Measured(at(4, 1_000_000, 0.0)))
            },
        ];
        assert_eq!(
            unscaled(&runs),
            ["smeltr a: 4 threads give 77% of the records per thread-second of its fewest threads"]
        );
    }

    /// A line holds the median of a subject's rounds at a thread count and their spread, and MB/s out only when the
    /// harness counted it; a row near the harness's ceiling shows the harness's speed, not the engine's. A thread count
    /// whose rounds all skipped says so, and one with a failed round shows why.
    #[test]
    fn a_line_is_the_median_of_its_rounds() {
        let out = |m: Measured, mb: u64| Measured {
            bytes_out: Some(mb * 10_000_000),
            ..m
        };
        let near = Subject {
            ceiling: Some(120_000.0),
            ..subject("near")
        };
        let runs = [
            run("a", Ended::Measured(out(at(2, 1_000_000, 0.0), 1))),
            run("a", Ended::Measured(out(at(2, 1_100_000, 0.0), 2))),
            run("a", Ended::Measured(out(at(2, 1_300_000, 0.0), 3))),
            run("no out", Ended::Measured(at(2, 1_000_000, 0.0))),
            run("skipped", Ended::Skipped),
            run("failed", Ended::Measured(at(2, 1_000_000, 0.0))),
            run("failed", Ended::Failed("it | broke\nhere".into())),
            run("refused", Ended::CheckFailed("other records".into())),
            Run {
                subject: near,
                threads: 2,
                ended: Ended::Measured(at(2, 1_000_000, 0.0)),
            },
        ];
        let table = markdown(&runs);
        let line = |ran: &str| {
            (table.lines())
                .find(|l| l.starts_with(&format!("| smeltr | {ran} |")))
                .unwrap_or_else(|| panic!("no line for {ran} in\n{table}"))
                .to_string()
        };
        assert!(
            line("a").starts_with("| smeltr | a | 2 | 110000 | 11.0 | 2.0 | 27% |"),
            "a line is not the median round and its spread: {}",
            line("a")
        );
        assert!(
            line("no out").starts_with("| smeltr | no out | 2 | 100000 | 10.0 |  |"),
            "a line shows MB/s out the harness did not count: {}",
            line("no out")
        );
        assert!(
            line("skipped").contains("| skipped: no service |"),
            "{}",
            line("skipped")
        );
        assert!(
            line("failed").contains("| failed: it / broke here |"),
            "{}",
            line("failed")
        );
        assert!(
            line("refused").contains("| check failed: other records |"),
            "{}",
            line("refused")
        );
        assert!(line("near").contains("| harness-bound, 100000 |"), "{}", line("near"));
        assert_eq!(
            table.lines().count(),
            8,
            "a subject's failed rounds gave more than one line:\n{table}"
        );
    }
}
