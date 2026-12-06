//! Waiting for what a test expects, up to a deadline. It names only `std`, so the crate's own tests take it too.

use std::time::{Duration, Instant};

/// How long a waiting test leaves between two looks.
const LOOK_EVERY: Duration = Duration::from_millis(10);

/// What `look` finds, looking again every [`LOOK_EVERY`] until it finds something. Once `within` has passed, an error
/// naming `what`, so that a test that must clean up can do so before it fails.
pub fn wait_for<T>(what: &str, within: Duration, mut look: impl FnMut() -> Option<T>) -> Result<T, String> {
    let deadline = Instant::now() + within;
    loop {
        if let Some(found) = look() {
            return Ok(found);
        }
        if Instant::now() >= deadline {
            return Err(format!("gave up after {within:?} waiting for {what}"));
        }
        std::thread::sleep(LOOK_EVERY);
    }
}

/// Waits until `holds`, as [`wait_for`] does, and panics naming `what` once `within` has passed.
pub fn wait_until(what: &str, within: Duration, mut holds: impl FnMut() -> bool) {
    if let Err(late) = wait_for(what, within, || holds().then_some(())) {
        panic!("{late}");
    }
}
