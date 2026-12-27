# Conventions

You are responsible for maintaining the code base.

## Agents

A thread does its own work, in order. Threads already run side by side; agents within a thread would share its one
`target/`, queue on its lock and rebuild smeltr for each other. Use an agent only for work that builds nothing:
reading, searching, reviewing a diff.

## Judging a problem

Judge every problem by its likelihood and its impact, and say why.

Likelihood:

- **Likely**: normal use reaches it, restarts, upgrades and outages included.
- **Unlikely**: it takes an unusual setup or bad timing.
- **Almost never**: it takes several unrelated failures at once.

Impact is the worst it can lead to, second and third order effects included. Extra memory is usually harmless, but it
can get a worker killed, which is severe.

- **Severe**: it loses, corrupts or exposes data, stops delivery, or is difficult to resolve. Always fix it.
- **Moderate**: a feature fails or misleads. Fix it if it is likely or unlikely.
- **Mild**: it clears by itself, or an admin puts it right in minutes. Fix it only if it is likely.

Fix any other problem only with a change that makes the code and architecture simpler and removes the whole class of
bug. If there is no such change, leave the problem alone.

## Scoping a change

`docs/smeltr-design.md` tells what must be true. It carries no status. `docs/status.md` tells what is built. `src/` is the truth about what is.

A change needs a scoping plan first. Write it for a chief architect.

1. Say it in chat. Touch no files.
2. Say it is ready. Wait for agreement. A review is not agreement.
3. Then build it. In its own commit.

The plan says what must be true. Then what is already there. Then, and only then, what to build. Get the answers from the code. Always present multiple solutions, and evaluate each in the context of the overall design, a solution that uses existing architecture with small changes is better than a new mechanism with big changes.

Name the systems in `docs/smeltr-design.md` the change touches. Say what it costs.

Fixing or extending a mechanism that already exists is ordinary work and needs none of this.

## Writing

- Say what a thing is and what must hold. Do not list what it is not.
- One name for one thing. A second name makes it look like a second thing.
- Do not tell the document's own history. No "this used to say."
- A comment does not tell the code's history either. It says why the code is the way it is now.
- A picture is better than text. When the shape is the point — how it flows, what comes after what — draw it. Mermaid diagrams are our friend.
- Let the code say what it does. The comment says why, when why is not plain.
- A function's comment gives the caller what he needs to know. A line comment says why that line is the way it is.

### Architecture documents

- Open with the whole shape, in one paragraph, before any of its parts.
- Name each section for what it holds, not for the argument that got you there.
- Costs and trade-offs are facts. State them.
- Let the content set its own shape. Do not borrow another document's frame.
- Put your reasoning only where order is the point — what must come before what, and why.
- Say what must be true. A signature or a default value, copied into a design doc, goes stale the day the code changes, because code cannot go stale against itself. Name the thing. Let `src/` carry the detail.

## Code

- A `String` error is for a person to read. When a caller, a status code or a test needs to know which failure it
  was, return an enum that names it.
- An invariant lives in a type. When only one variant can reach a line, give that line a type that holds only that
  variant. `unreachable!` is for what the compiler cannot be told.
- An id is a type of its own, so one kind cannot be passed for another. A time or a duration that crosses a function
  boundary is a type too; a unit in a name, like `since_ms`, belongs where the value is stored or sent.
- A mutex's type decides what a poisoned lock means for the data it guards, so the policy is chosen where the mutex
  is declared.
- Every `unsafe` block has a `// SAFETY:` line that says why it is sound.
- Use `as` where it cannot lose bits. A cast that can uses `try_from`, or a comment says why the value fits.
- A test that expects something waits for it, up to a deadline, through the helper in `tests/harness`. A fixed sleep
  is for showing that nothing happens, and its length is a named constant.
- A function is private until another module needs it, then `pub(crate)`; it is `pub` only where `src/bin` or
  `tests/` calls it.

## Stored formats

What a leader stores and what builds send each other outlive the build that wrote them
(`docs/architecture/upgrades.md`).

- A change to a store's schema or meaning appends a step to it. Never edit a released step.
- A change to `system.json`'s format adds a converter from the old version to the new.
- A field added to a heartbeat or enrollment message is optional. Never refuse unknown fields there.
- A field leaving a stored format is retired, not deleted. It stays in the struct as `_<name>`, with `rename` to its
  stored key, the type `IgnoredAny`, no serialization, and a comment naming the release that retired it. Nothing reads
  or writes it. Every file written by a release of the same major still loads, and the next save drops the field from
  the file. The next major deletes the field, and its release notes tell the admin to save such a file first.
- Cutting a release runs `just cut-release <release>`, which records it, commits that and tags it.

## Checks

GitHub runs the checks. Each push to a pull request runs `just check` (`.github/workflows/check.yml`). A pull request
that changes only files in `.github/workflows/` runs no check. Each night that main has moved, GitHub runs the rest on
main (`.github/workflows/nightly.yml`): `just check-live`, as
`just check-all` and `just live-tests` on runners of their own, the whole of `just check-gui`, `just check-fuzz`,
`just check-kerberos`, `just check-tls`, and `just check-rust` on Windows. One thread watches that nightly run and
fixes a failure in a PR of its own before other work. John runs `just check-all` before a merge to main.

Every other thread tests only what it changed, once, before its push: the tests of the modules it touched
(`SMELTR_NO_GUI=1 cargo nextest run <module>::`, as the checks build them, so neither rebuilds for the other), and
after a change to the GUI or the API it calls, the specs it touched (`just check-gui specs/<name>.spec.ts`). It runs no `just check`, `just check-all` or whole `just check-gui`. A thread
that changes `Cargo.toml`, `Cargo.lock` or the Kerberos tests also runs `just check-kerberos`, which `just check`
leaves out.

A dependency change also needs `just notices`: nothing else keeps
`THIRD-PARTY-NOTICES.md` current.

`just check` runs what the files changed since origin/main can break, as `tools/check-scope` decides: a document,
the citation checks; the GUI or the site, their own checks; a Rust file, the tests of its module and of the
integration modules that use it. It can miss a test, and anything it cannot place runs `just check-all`, which is every
check but the fuzzers.

Live checks are expensive. Run one only when a change touches a live
integration directly and `just check` cannot cover it. Never run the whole
`just check-live`: run only the lines of its recipe the change affects, with
the `SMELTR_LIVE_TESTS=required` and service variables the recipe sets for
them. Start the Docker daemon first, then `just live-up`.

While building, run the app with `just build-dev` or `just run-dev`, and take screenshots from it. `just build` and
`just run` are for checking how an optimized build behaves.

A machine builds into one `target/`, the main checkout's. A worktree or second clone sets `CARGO_TARGET_DIR` to
it, so dependencies build once and a new checkout recompiles only smeltr. Cargo commands on one `target/` run one
at a time: a second waits on the first's lock, so a waiting build is queued, not hung. Clippy builds into
`target/clippy`, so it runs beside the tests rather than waiting on them. Disk is tight: free it by
removing checkouts you are done with, then stale binaries in `target/`, and never while a build runs.

## Fuzzers

Every source and destination has two fuzzers that exercise every option and config and try to break it: an
offline one, and a live one against the real system or its emulator wherever one can run. Both are seeded: they
draw from `src/fuzz.rs` (`crate::fuzz` in the crate's tests, `harness::fuzz` under `tests/`), run their seeds with
`fuzz::run`, and assert with `Coverage` that every option was reached. `SMELTR_FUZZ_SEED=n` replays a failing
seed.

The nightly check runs the same seeds each night. Each week `.github/workflows/extended-fuzz.yml` runs the offline
fuzzers on new seeds for five hours, set with `SMELTR_FUZZ_ROUND`. Fix what it finds with a test of the bug itself,
because a change to a fuzzer changes what its seeds draw.

The offline fuzzers run in `just check-fuzz`, which picks them by the `fuzz` in their test names, so a fuzzer's
module or file is named for it. They run in the nightly check on main, and after a change to anything a fuzzer exercises: a source, a destination, a parser or the
compiler. The live one is a live test like any other: it takes its service
from `tests/live`, so it skips without one, and it gets its own line in `just check-live`.

The GUI has three fuzzers, seeded the same way (`tests/gui/fuzz.ts` ports `src/fuzz.rs`), and each checks after every
step that what is on screen works (`tests/gui/onscreen.ts`). `tests/gui/specs/gui-fuzz.spec.ts` walks the GUI as
each kind of person, by what is on screen. `tests/gui/specs/journey-fuzz.spec.ts` takes an administrator from a
fresh install to records flowing and on, by moves (`tests/gui/moves/journey.ts`) each checked against the leader's API,
the workers and the records that arrive. A new thing an administrator does is a new move.
`tests/gui/specs/pipeline-fuzz.spec.ts` edits one pipeline's steps for many moves in a row
(`tests/gui/moves/pipeline.ts`), and after each the steps on screen must be its model's, and after a save the
leader's too. A new thing an author does to steps is a new move. `just check-gui` runs a seed for each kind of
person, one journey and one pipeline journey, which make only some of the moves; `just fuzz-gui`, `just fuzz-journey`
and `just fuzz-pipeline` run enough seeds to reach everything, and `just check-fuzz` runs them after the crate's
fuzzers.

## Release notes

A release's notes are in `website/src/lib/releases.json`. Each note names, in `prs`, the pull requests that made its
change, and the release page and the GitHub release link to them. A pull request that adds a note adds its own number
once it is open.

## Pull requests

Open one when the feature stands on its own. Watch it for reviews, do not trust the review. Discuss each non-trivial (>3 lines) fix with me before proceeding.
