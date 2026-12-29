//! A value the supervisor keeps for its runtime, handed over when it changes and when a runtime starts.

use super::child;
use crate::sync::Mutex;

/// A value that this worker keeps and its runtime needs too, and what the running runtime was last told of it:
/// `None` for one that has just started.
#[derive(Default)]
pub(super) struct Relayed<T>(Mutex<(T, Option<T>)>);

impl<T: Clone + PartialEq> Relayed<T> {
    fn held(&self) -> crate::sync::MutexGuard<'_, (T, Option<T>)> {
        self.0.lock()
    }

    /// What was last kept.
    pub(super) fn kept(&self) -> T {
        self.held().0.clone()
    }

    /// Keep `value`, for the runtime to be told. Returns whether it differs from what was kept.
    pub(super) fn follow(&self, value: &T) -> bool {
        let mut held = self.held();
        if held.0 == *value {
            return false;
        }
        held.0 = value.clone();
        true
    }

    /// A runtime has started, which holds nothing yet.
    pub(super) fn restarted(&self) {
        self.held().1 = None;
    }

    /// Hand the running runtime what was kept, with `send`, when it does not have it. Returns whether the control pipe
    /// has stopped taking frames, which ends the runtime; `what` names what it would not take.
    pub(super) fn route(
        &self,
        running: Option<&mut child::RuntimeHandle>,
        send: fn(&mut child::RuntimeHandle, T) -> std::io::Result<()>,
        what: &str,
    ) -> bool {
        let Some(handle) = running else { return false };
        let value = {
            let held = self.held();
            if held.1.as_ref() == Some(&held.0) {
                return false;
            }
            held.0.clone()
        };
        match send(handle, value.clone()) {
            Ok(()) => {
                self.held().1 = Some(value);
                false
            }
            Err(e) => {
                tracing::warn!(
                    name: "setting_not_forwarded", target: "processes",
                    error = %e,
                    "could not pass {what} to the runtime, so the runtime is being ended"
                );
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::tests::dead_pipe_runtime;
    use std::sync::Arc;

    /// A setting that arrives while the one before it is being sent is sent too.
    #[test]
    fn a_setting_that_changes_while_it_is_sent_is_sent_again() {
        static SETTING: Relayed<u32> = Relayed(Mutex::new((1, None)));
        static SENT: Mutex<Vec<u32>> = Mutex::new(Vec::new());
        fn send(_: &mut child::RuntimeHandle, value: u32) -> std::io::Result<()> {
            SENT.lock().push(value);
            // The leader's next answer, heard before the send returns.
            SETTING.follow(&2);
            Ok(())
        }
        let mut handle = dead_pipe_runtime(&Arc::new(child::RuntimeInbox::default()));
        for _ in 0..3 {
            assert!(!SETTING.route(Some(&mut handle), send, "the setting"));
        }
        assert_eq!(*SENT.lock(), [1, 2]);
    }
}
