//! The caches of the regexes a worker matches records with. The `regex` crate keeps a cache in each regex for each
//! thread that matches with it, and frees one only with its regex. So a transform thread matches with copies of its
//! own, which share the compiled patterns. It charges what its caches use to a memory account, and empties them by
//! dropping its copies.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::core::buffer::thread_allocated_bytes;
use crate::memory_bank::{MemoryAccount, MemoryGrant};
use crate::sync::Mutex;

/// The copies of regexes one thread matches with, whose caches are charged together and emptied together.
#[derive(Debug)]
pub(crate) struct ThreadCaches {
    charged: MemoryGrant,
    /// By [`CachedRegex::id`]. A copy stays when its regex is dropped, until the caches are next emptied.
    copies: HashMap<u64, Box<dyn Any + Send>, foldhash::fast::FixedState>,
}

impl ThreadCaches {
    pub(crate) fn charged_to(account: &Arc<MemoryAccount>) -> Arc<Mutex<ThreadCaches>> {
        Arc::new(Mutex::new(ThreadCaches {
            charged: account.grant(),
            copies: HashMap::default(),
        }))
    }
}

thread_local! {
    /// What [`CachedRegex::matching`] charges on this thread. None on a thread whose caches nothing counts.
    static CHARGED: RefCell<Option<Arc<Mutex<ThreadCaches>>>> = const { RefCell::new(None) };
}

/// Charges to `account` the caches this thread fills from now on, except a regex table's.
pub(crate) fn charge_this_thread_to(account: &Arc<MemoryAccount>) {
    CHARGED.set(Some(ThreadCaches::charged_to(account)));
}

/// A compiled regex, or several that are matched together.
#[derive(Clone, Debug)]
pub struct CachedRegex<T> {
    id: u64,
    compiled: T,
}

impl<T: Clone + Send + 'static> CachedRegex<T> {
    pub fn new(compiled: T) -> CachedRegex<T> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        CachedRegex {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            compiled,
        }
    }

    /// The regex to ask what it has, such as its groups. Nothing counts the cache of a match made with it.
    pub(crate) fn compiled(&self) -> &T {
        &self.compiled
    }

    /// Matches with `f` as [`CachedRegex::matching_with`] does, with this thread's caches.
    pub(crate) fn matching<R>(&self, f: impl FnOnce(&T) -> (R, usize)) -> R {
        CHARGED.with_borrow(|caches| self.matching_with(caches.as_deref(), f))
    }

    /// Matches with `f`, which returns its answer and the bytes the answer has allocated. The rest of what it left
    /// allocated is the cache's: it is charged, and every cache in `caches` is emptied when there is no room for it.
    /// With no `caches`, nothing is charged.
    pub(crate) fn matching_with<R>(&self, caches: Option<&Mutex<ThreadCaches>>, f: impl FnOnce(&T) -> (R, usize)) -> R {
        let Some(caches) = caches else {
            return f(&self.compiled).0;
        };
        let ThreadCaches { charged, copies } = &mut *caches.lock();
        let before = thread_allocated_bytes();
        let copy = (copies.entry(self.id)).or_insert_with(|| Box::new(self.compiled.clone()));
        let (answer, allocated) = f(copy.downcast_ref().expect("an id is one regex's"));
        let grew = thread_allocated_bytes() - before - allocated.cast_signed();
        if grew != 0 && charged.resize(charged.bytes().saturating_add_signed(grew)).is_err() {
            copies.clear();
            drop(charged.split(charged.bytes()));
        }
        answer
    }
}

/// The bytes `captures` has allocated: where each group starts and ends.
pub(crate) fn captures_bytes(captures: &regex::Captures) -> usize {
    captures.len() * 2 * size_of::<usize>()
}

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::*;
    use crate::core::buffer::BufferPool;
    use crate::core::column::{Column, Scalar, StrBuilder, VarType};
    use crate::core::ctx::{CompiledPattern, Ctx};
    use crate::core::error::ErrorSink;
    use crate::memory_bank::{MemoryBank, ample};
    use crate::ops::{arrayops, stdfuncs, useragent};

    fn lines(pool: &mut BufferPool) -> Column {
        let mut lines = StrBuilder::new(pool, VarType::Str, 50);
        for i in 0..50 {
            let line =
                format!("GET /item/{i} user{i}@example.com from 10.0.0.{i} Mozilla/5.0 (X11; Linux) Firefox/{i}.0");
            lines.push_grow(pool, line.as_bytes());
        }
        lines.finish()
    }

    /// Whatever matches a regex, what is charged is the cache alone: the caches of a second pass over the same lines
    /// grow by nothing, though each pass returns as much as the last.
    #[test]
    fn what_a_match_returns_is_not_charged() {
        type Run<'a> = &'a dyn Fn(&mut Ctx, &Column) -> Column;
        let pattern = |source| CompiledPattern::new(Regex::new(source).unwrap());
        let [test, first, all, groups] = [0; 4].map(|_| pattern(r"(\w+)@(\w+)\.com"));
        let separators = pattern(r"[\s/]+");
        let replacement = Column::constant(Scalar::Str("<$1>".into()), 50);
        let runs: [(&str, Run); 6] = [
            ("test", &|ctx, v| stdfuncs::regex_test(ctx, v, &test)),
            ("replaceFirst", &|ctx, v| {
                stdfuncs::regex_replace(ctx, v, &first, &replacement, false)
            }),
            ("replaceAll", &|ctx, v| {
                stdfuncs::regex_replace(ctx, v, &all, &replacement, true)
            }),
            ("split", &|ctx, v| arrayops::regex_split(ctx, v, &separators)),
            ("match", &|ctx, v| arrayops::regex_match(ctx, v, &groups)),
            ("parseUserAgent", &|ctx, v| useragent::parse_user_agent(ctx, &[v])),
        ];
        let mut pool = BufferPool::new();
        let lines = lines(&mut pool);
        for (name, run) in runs {
            let account = ample();
            charge_this_thread_to(&account);
            let mut pass = || {
                let mut errors = ErrorSink::new();
                run(&mut Ctx::new(&mut pool, &mut errors), &lines).reclaim(&mut pool);
                account.held()
            };
            let filled = pass();
            assert!(filled > 0, "{name} charges its cache");
            assert_eq!(pass(), filled, "{name}");
        }
        replacement.reclaim(&mut pool);
        lines.reclaim(&mut pool);
    }

    #[test]
    fn what_a_grok_match_returns_is_not_charged() {
        let config = crate::plan::config::GrokConfig {
            patterns: vec!["%{INT:n}$".into(), "%{WORD:w} %{IP:ip} %{GREEDYDATA:rest}".into()],
            custom_patterns: Vec::new(),
            split_dots: false,
        };
        let matcher = crate::format::grok_scan::Matcher::compile(&config).unwrap();
        let account = ample();
        charge_this_thread_to(&account);
        let pass = || {
            let matched: Vec<_> = (0..50)
                .map(|i| {
                    matcher
                        .match_row("from 10.0.0.1 and more")
                        .unwrap_or_else(|| panic!("line {i}"))
                })
                .collect();
            (matched.len(), account.held())
        };
        let filled = pass();
        assert!(filled.1 > 0);
        assert_eq!(pass(), filled);
    }

    /// A thread with no room drops the copies of all its regexes, and then matches as before.
    #[test]
    fn a_thread_with_no_room_empties_all_its_caches() {
        const ROOM: usize = 1 << 20;
        let account = MemoryBank::new(ROOM).open(ROOM);
        charge_this_thread_to(&account);
        let regexes: Vec<_> = (0..40)
            .map(|i| CachedRegex::new(Regex::new(&format!(r"\w+ user{i}\d* .*from (\S+)")).unwrap()))
            .collect();
        let before = thread_allocated_bytes();
        let (mut last, mut emptied) = (0, 0);
        for _ in 0..3 {
            for (i, regex) in regexes.iter().enumerate() {
                let line = format!("login user{i}7 came from host{i}");
                assert!(regex.matching(|r| (r.is_match(&line), 0)));
                assert!(!regex.matching(|r| (r.is_match("nothing here"), 0)));
                let held = account.held();
                assert!(held <= ROOM);
                let really = usize::try_from(thread_allocated_bytes() - before).unwrap();
                assert!(really < held + (64 << 10), "holds {really} bytes, charged {held}");
                emptied += usize::from(held < last);
                last = held;
            }
        }
        assert!(emptied > 1, "emptied {emptied} times");
    }

    /// Each thread charges its own caches, and gives them back when it ends.
    #[test]
    fn a_thread_that_ends_gives_back_what_it_charged() {
        let account = ample();
        let regex = CachedRegex::new(Regex::new(r"\w+ user\d+").unwrap());
        let matches = || assert!(regex.matching(|r| (r.is_match("the user7"), 0)));
        matches();
        assert_eq!(account.held(), 0, "a thread with no account charges nothing");
        std::thread::scope(|s| {
            let thread = s.spawn(|| {
                charge_this_thread_to(&account);
                matches();
                assert!(account.held() > 0);
            });
            thread.join().unwrap();
        });
        assert_eq!(account.held(), 0);
    }
}
