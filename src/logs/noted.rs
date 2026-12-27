//! A failure a page shows, logged where it was recorded.
//!
//! What the leader stores for a page to show, such as why the last ACME order failed, must also be in the log, where it
//! is read later and beside everything else. A failure the leader keeps retrying, such as a push to the Git host, is
//! logged by [`super::Relog`] instead, and the page shows its latest message. Otherwise the page's text and the log
//! line are one event, so one construction makes both: [`noted!`] logs the sentence with its fields and the message as
//! `error`, and hands back the message as a [`Noted`]. Code has no other way to make one from a string, so a stored
//! failure that was never logged does not compile. Reading one back from a store is not a new failure, so deserializing
//! makes one silently: past the store, the guarantee holds by convention.

use std::fmt;

/// A failure message that was logged when it was recorded. Serializes as the string it holds.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct Noted(String);

impl Noted {
    /// The message [`noted!`] just logged. Only the macro calls this: it is public so the macro expands outside
    /// this crate's module tree, and is not a way around it.
    #[doc(hidden)]
    pub(crate) fn logged(message: String) -> Self {
        Noted(message)
    }

    /// A message nothing logged, for a test that needs a stored failure and not its line.
    #[cfg(test)]
    pub(crate) fn unlogged(message: &str) -> Self {
        Noted(message.to_string())
    }
}

impl std::ops::Deref for Noted {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for Noted {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl PartialEq<str> for Noted {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for Noted {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl fmt::Display for Noted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Logs a failure at warn, or at the level given, and keeps its message as a [`Noted`], for a page to show:
///
/// ```ignore
/// let message = noted!(name: "sync_failed", target: "git", "the remote could not be followed", why);
/// let message = noted!(name: "push_failed", target: "git", "a branch was not pushed", why, branch = %branch);
/// let message = noted!(level: INFO, name: "check_failed", target: "updates", "the list was not read", why);
/// ```
///
/// The type, class and sentence are constant per site, as every log line's are; the message goes in the `error` field,
/// after any fields given. A line at warn raises an issue in Status; a failure that is no issue is logged at info.
#[macro_export]
macro_rules! noted {
    (level: $level:ident, name: $name:literal, target: $target:literal, $sentence:literal, $message:expr $(, $($field:tt)+)?) => {{
        let message: String = $message;
        tracing::event!(name: $name, target: $target, tracing::Level::$level, $($($field)+,)? error = %message, $sentence);
        $crate::logs::Noted::logged(message)
    }};
    (name: $name:literal, target: $target:literal, $sentence:literal, $message:expr $(, $($field:tt)+)?) => {
        $crate::noted!(level: WARN, name: $name, target: $target, $sentence, $message $(, $($field)+)?)
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_noted_failure_is_logged_as_it_is_made() {
        let mut made = None;
        let seen = crate::logs::said(|| {
            made =
                Some(noted!(name: "noted", target: "test", "something failed", "it broke".to_string(), subject = "x"));
        });
        let made = made.unwrap();
        assert_eq!(made, "it broke");
        assert_eq!(seen.len(), 1, "{seen:?}");
        let (level, class, kind, fields) = &seen[0];
        assert_eq!(
            (*level, class.as_str(), kind.as_str()),
            (tracing::Level::WARN, "test", "noted")
        );
        let field = |k: &str| fields.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(field("subject"), Some("x"));
        assert_eq!(field("error"), Some("it broke"));
        assert_eq!(field("message"), Some("something failed"));
    }

    #[test]
    fn a_noted_failure_is_stored_and_read_back_as_its_text() {
        let made = noted!(name: "noted", target: "test", "something failed", "it broke".to_string());
        assert_eq!(serde_json::to_string(&made).unwrap(), r#""it broke""#);
        let back: Noted = serde_json::from_str(r#""it broke""#).unwrap();
        assert_eq!(back, made);
    }
}
