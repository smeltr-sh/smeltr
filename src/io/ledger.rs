//! A source's ledger: what it has read, each key with its entry, a string that changes when what is read of the key
//! does. It is kept between reads so that a key read again unchanged is not read twice, and a key no longer there is
//! found gone. The owner is the source that holds the ledger.
//!
//! ```text
//!   a read's keys ──► stamp(key, entry, generation) ──► New / Changed: to keep once read
//!                                                       Same: nothing to read
//!                                                       Again: the read named the key twice
//!   keep(entries, grant) ── grant grown first ──► entries
//!   gone(generation) ──► every key that generation did not stamp, removed, its bytes given back
//! ```
//!
//! The rules:
//!
//! 1. A ledger holds, for each key, the entry last kept for it and the last generation that stamped it.
//! 2. The ledger measures what it takes: every key, every entry and the table they sit in, and holds that much of its
//!    owner's grant. The owner's grant also holds what the owner reads, so the bank sees both as one grant: a read
//!    that could never fit beside the ledger is [`TooLarge`] at once.
//! 3. An entry is kept only once room for it is held. If the room is refused, nothing is kept.
//! 4. A removed entry gives its bytes back, and so does each entry a generation did not stamp, when `gone` runs for that
//!    generation.

use std::collections::HashMap;

use crate::memory_bank::{MemoryGrant, TooLarge};

/// Names one read of a source: it stamps each key it finds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Generation(u64);

impl Generation {
    /// The generation after this one.
    pub(crate) fn next(self) -> Generation {
        Generation(self.0 + 1)
    }
}

/// What a read found for one key, against the ledger.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    /// The ledger has no entry for the key.
    New,
    /// The ledger has another entry for the key.
    Changed,
    /// The ledger has this entry for the key.
    Same,
    /// This generation stamped the key already.
    Again,
}

/// One key's entry, and the last generation that stamped it.
struct Kept {
    entry: String,
    stamped: Generation,
}

/// The bytes one slot of the table takes: the key's and the entry's `String`s, the generation, and the table's control
/// byte.
const SLOT: usize = std::mem::size_of::<(String, Kept)>() + 1;

/// What a source has read, by key; see the module doc.
pub(crate) struct Ledger {
    entries: HashMap<String, Kept>,
    /// The capacity in bytes of every key and entry it holds.
    strings: usize,
    /// The most slots its table has had. The table keeps them allocated after removals, though the capacity it reports
    /// then falls.
    slots: usize,
    /// The bytes of its owner's grant that it holds: what [`Ledger::measured`] counts.
    held: usize,
}

impl Ledger {
    /// An empty ledger, holding nothing yet of its owner's grant.
    pub(crate) fn new() -> Ledger {
        Ledger {
            entries: HashMap::new(),
            strings: 0,
            slots: 0,
            held: 0,
        }
    }

    /// The bytes of its owner's grant that it holds.
    pub(crate) fn held(&self) -> usize {
        self.held
    }

    /// Whether the ledger keeps `entry` for `key`.
    pub(crate) fn holds(&self, key: &str, entry: &str) -> bool {
        self.entries.get(key).is_some_and(|kept| kept.entry == entry)
    }

    /// What a read that finds `key` with `entry` finds against the ledger. Stamps `key` with `generation` if the ledger
    /// has an entry for it, so a key the ledger lacks is New each time it is found.
    pub(crate) fn stamp(&mut self, key: &str, entry: &str, generation: Generation) -> Seen {
        let Some(kept) = self.entries.get_mut(key) else {
            return Seen::New;
        };
        if kept.stamped == generation {
            return Seen::Again;
        }
        kept.stamped = generation;
        match kept.entry == entry {
            true => Seen::Same,
            false => Seen::Changed,
        }
    }

    /// Keeps each of `entries`, a key and its entry, stamped with `generation`, once the bytes they add are held. Grows
    /// `grant`, its owner's grant, by those bytes, and waits on this thread while the bank has no room. A key twice
    /// keeps its last entry. Err(`TooLarge`) keeps nothing.
    pub(crate) fn keep<'e>(
        &mut self,
        entries: impl Iterator<Item = (&'e str, &'e str)> + Clone,
        generation: Generation,
        grant: &mut MemoryGrant,
    ) -> Result<(), TooLarge> {
        let grow = |grant: &mut MemoryGrant, more| grant.grow_blocking(more).map(|()| true);
        self.keep_grown(entries, generation, grant, grow).map(|_| ())
    }

    /// Keeps `entries` as [`Ledger::keep`] does, but only if the bank has room for them now. Ok(false) keeps nothing.
    pub(crate) fn try_keep<'e>(
        &mut self,
        entries: impl Iterator<Item = (&'e str, &'e str)> + Clone,
        generation: Generation,
        grant: &mut MemoryGrant,
    ) -> Result<bool, TooLarge> {
        self.keep_grown(entries, generation, grant, MemoryGrant::try_grow)
    }

    /// Keeps `entries` once `grow` grows `grant` by the bytes they add. Ok(false), and nothing kept, when `grow` could not
    /// grow `grant`.
    fn keep_grown<'e>(
        &mut self,
        entries: impl Iterator<Item = (&'e str, &'e str)> + Clone,
        generation: Generation,
        grant: &mut MemoryGrant,
        grow: impl FnOnce(&mut MemoryGrant, usize) -> Result<bool, TooLarge>,
    ) -> Result<bool, TooLarge> {
        // At most what they add: an entry replaced gives its bytes back once kept. The strings are copied exactly, so
        // their lengths are their capacities.
        let mut most = self.strings;
        let mut added = 0;
        for (key, entry) in entries.clone() {
            most += entry.len();
            if !self.entries.contains_key(key) {
                most += key.len();
                added += 1;
            }
        }
        // The table is not grown before its bytes are held, so what it takes is bounded, not measured: a table that
        // grows takes at most twice the larger of the slots it needs and one more than it had, and never fewer than
        // four. It keeps its old slots until it has moved the entries.
        let needed = self.entries.len() + added;
        let tables = match needed <= self.entries.capacity() {
            true => Self::measure(self.slots, 0),
            false => Self::measure((2 * needed.max(self.slots + 1)).max(4), 0) + Self::measure(self.slots, 0),
        };
        let more = (tables + most).saturating_sub(self.held);
        if !grow(grant, more)? {
            return Ok(false);
        }
        self.held += more;
        self.entries.reserve(added);
        for (key, entry) in entries {
            let kept = Kept {
                entry: entry.to_string(),
                stamped: generation,
            };
            let bytes = kept.entry.capacity();
            match self.entries.get_mut(key) {
                Some(was) => {
                    self.strings = self.strings - was.entry.capacity() + bytes;
                    *was = kept;
                }
                None => {
                    let key = key.to_string();
                    self.strings += key.capacity() + bytes;
                    self.entries.insert(key, kept);
                }
            }
        }
        self.settle(grant);
        Ok(true)
    }

    /// Removes `key`'s entry, if it has one, and gives its bytes back from `grant`, its owner's grant.
    pub(crate) fn remove(&mut self, key: &str, grant: &mut MemoryGrant) {
        if let Some((key, kept)) = self.entries.remove_entry(key) {
            self.strings -= key.capacity() + kept.entry.capacity();
            self.settle(grant);
        }
    }

    /// Removes every key `generation` did not stamp, gives their bytes back from `grant`, its owner's grant, and
    /// returns them.
    pub(crate) fn gone(&mut self, generation: Generation, grant: &mut MemoryGrant) -> Vec<String> {
        let mut gone = Vec::new();
        let mut freed = 0;
        self.entries.retain(|key, kept| {
            let stamped = kept.stamped == generation;
            if !stamped {
                freed += key.capacity() + kept.entry.capacity();
                gone.push(key.clone());
            }
            stamped
        });
        self.strings -= freed;
        self.settle(grant);
        gone
    }

    /// The bytes a table and its keys and entries take. `capacity` is what the table fills before it grows, seven
    /// eighths of its slots, so it has a seventh more slots than `capacity`; `strings` is the bytes of its keys and
    /// entries.
    fn measure(capacity: usize, strings: usize) -> usize {
        (capacity + capacity / 7) * SLOT + strings
    }

    /// The bytes the ledger takes now.
    fn measured(&self) -> usize {
        Self::measure(self.slots, self.strings)
    }

    /// Gives back from `grant` the bytes it holds past [`Ledger::measured`].
    fn settle(&mut self, grant: &mut MemoryGrant) {
        self.slots = self.slots.max(self.entries.capacity());
        debug_assert!(self.held >= self.measured(), "a ledger took bytes it had not held");
        let surplus = self.held - self.measured();
        drop(grant.split(surplus));
        self.held -= surplus;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_bank::MemoryBank;

    const MIB: usize = 1024 * 1024;

    fn entries(n: usize, entry: &str) -> Vec<(String, String)> {
        (0..n).map(|i| (format!("key-{i}"), entry.to_string())).collect()
    }

    fn pairs(entries: &[(String, String)]) -> impl Iterator<Item = (&str, &str)> + Clone {
        entries.iter().map(|(key, entry)| (key.as_str(), entry.as_str()))
    }

    #[test]
    fn a_ledger_holds_what_it_measures_of_its_account() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        ledger
            .keep(pairs(&entries(1000, "abc")), Generation::default(), &mut grant)
            .unwrap();
        assert_eq!(
            grant.bytes(),
            ledger.held(),
            "the ledger's bytes are in its owner's grant"
        );
        assert_eq!(ledger.held(), ledger.measured());
        assert_eq!(account.held(), ledger.held());
        let strings: usize = (0..1000).map(|i| format!("key-{i}").len() + 3).sum();
        assert!(
            ledger.held() >= strings + 1000 * SLOT,
            "every key, entry and slot: {}",
            ledger.held()
        );
    }

    /// The ledger's bytes and what its owner reads are one grant, so a read that could never fit beside the ledger is
    /// refused at once rather than waiting for room the ledger will not give back.
    #[test]
    fn a_read_that_could_never_fit_beside_the_ledger_is_too_large() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        ledger
            .keep(pairs(&entries(1000, "a")), Generation::default(), &mut grant)
            .unwrap();
        let alone = MIB - ledger.held() / 2;
        let refused = grant.try_grow(alone).unwrap_err();
        assert_eq!((refused.bytes, refused.most), (ledger.held() + alone, MIB));
    }

    #[test]
    fn a_stamp_tells_new_same_changed_and_again() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        let first = Generation::default();
        ledger.keep(pairs(&entries(2, "a")), first, &mut grant).unwrap();
        let next = first.next();
        assert_eq!(ledger.stamp("key-0", "a", next), Seen::Same);
        assert_eq!(ledger.stamp("key-1", "b", next), Seen::Changed);
        assert_eq!(ledger.stamp("key-2", "a", next), Seen::New);
        assert_eq!(ledger.stamp("key-0", "a", next), Seen::Again);
    }

    #[test]
    fn keys_a_generation_did_not_stamp_are_gone_and_give_their_bytes_back() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        let first = Generation::default();
        ledger.keep(pairs(&entries(1000, "a")), first, &mut grant).unwrap();
        let full = ledger.held();
        let next = first.next();
        assert_eq!(ledger.stamp("key-7", "a", next), Seen::Same);
        let mut gone = ledger.gone(next, &mut grant);
        gone.sort();
        let mut expected: Vec<String> = (0..1000).filter(|i| *i != 7).map(|i| format!("key-{i}")).collect();
        expected.sort();
        assert_eq!(gone, expected);
        assert_eq!(
            ledger.stamp("key-7", "a", next.next()),
            Seen::Same,
            "a stamped key stays"
        );
        assert!(ledger.held() < full, "{} of {full}", ledger.held());
        assert_eq!(ledger.held(), ledger.measured());
        assert_eq!(account.held(), ledger.held());
    }

    #[test]
    fn a_tables_slots_stay_held_after_removals() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        let first = Generation::default();
        ledger.keep(pairs(&entries(1000, "a")), first, &mut grant).unwrap();
        let slots = ledger.entries.capacity();
        for i in 0..990 {
            ledger.remove(&format!("key-{i}"), &mut grant);
        }
        assert_eq!(ledger.slots, slots, "removed entries leave their slots allocated");
        let more: Vec<(String, String)> = (0..2000).map(|i| (format!("new-{i}"), "b".to_string())).collect();
        ledger.keep(pairs(&more), first.next(), &mut grant).unwrap();
        assert!(ledger.slots >= 2010, "the slots fit the 2,010 entries held");
        assert_eq!(account.held(), ledger.measured());
    }

    #[test]
    fn a_removed_entry_gives_its_bytes_back() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        ledger
            .keep(pairs(&entries(1, &"e".repeat(1000))), Generation::default(), &mut grant)
            .unwrap();
        let full = ledger.held();
        ledger.remove("key-0", &mut grant);
        ledger.remove("never kept", &mut grant);
        assert!(
            full - ledger.held() >= 1000 + "key-0".len(),
            "{} of {full}",
            ledger.held()
        );
        assert_eq!(account.held(), ledger.measured());
    }

    #[test]
    fn a_replaced_entry_is_measured_at_its_new_size() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        let first = Generation::default();
        ledger
            .keep(pairs(&entries(1, &"e".repeat(1000))), first, &mut grant)
            .unwrap();
        let long = ledger.held();
        ledger.keep(pairs(&entries(1, "e")), first.next(), &mut grant).unwrap();
        assert_eq!(long - ledger.held(), 999);
        assert_eq!(account.held(), ledger.measured());
    }

    #[test]
    fn a_key_kept_twice_at_once_is_measured_once() {
        let account = MemoryBank::new(MIB).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        let mut twice = entries(1, "a");
        twice.extend(entries(1, "b"));
        ledger.keep(pairs(&twice), Generation::default(), &mut grant).unwrap();
        assert_eq!(
            ledger.stamp("key-0", "b", Generation::default().next()),
            Seen::Same,
            "the last one kept"
        );
        assert_eq!(account.held(), ledger.measured());
    }

    #[test]
    fn a_ledger_that_could_never_be_held_keeps_nothing() {
        let account = MemoryBank::new(64 * 1024).open(0);
        let mut ledger = Ledger::new();
        let mut grant = account.grant();
        let first = Generation::default();
        ledger.keep(pairs(&entries(10, "a")), first, &mut grant).unwrap();
        let before = ledger.held();
        let capacity = ledger.entries.capacity();
        assert!(
            ledger
                .keep(pairs(&entries(10_000, "b")), first.next(), &mut grant)
                .is_err()
        );
        assert_eq!(grant.bytes(), before);
        assert_eq!(ledger.held(), before);
        assert_eq!(account.held(), before);
        assert_eq!(
            ledger.entries.capacity(),
            capacity,
            "the table did not grow before its room was held"
        );
        assert_eq!(
            ledger.stamp("key-0", "a", first.next().next()),
            Seen::Same,
            "the entry kept before stays"
        );
        assert_eq!(ledger.stamp("key-11", "b", first.next().next()), Seen::New);
    }
}
