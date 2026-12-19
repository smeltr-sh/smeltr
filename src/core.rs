pub mod batch;
pub mod bits;
pub mod buffer;
pub mod column;
pub mod ctx;
pub mod error;
pub mod id;
pub(crate) mod keys;
pub mod tally;
pub mod time;
pub mod variant;

/// A map for one batch, looked up once per row. Its hasher is foldhash's, which costs fewer instructions than std's
/// SipHash on the small keys a row looks up. It resists crafted collisions less than SipHash does. That is acceptable
/// here: the seed is random, and the map holds one batch's keys at most.
pub(crate) type RowMap<K, V> = std::collections::HashMap<K, V, foldhash::fast::RandomState>;

/// [`RowMap`]'s set: for one batch, added to once per row.
pub(crate) type RowSet<K> = std::collections::HashSet<K, foldhash::fast::RandomState>;

#[cfg(test)]
mod tests {
    /// Adding a key says whether it is new, as transform asks whether a row's bytes went to a destination yet.
    #[test]
    fn a_row_set_says_whether_a_key_is_new() {
        let mut set: super::RowSet<(usize, u32)> = super::RowSet::default();
        assert!(set.insert((3, 1)), "a first key was not new");
        assert!(!set.insert((3, 1)), "a repeated key was new");
        assert!(set.insert((3, 2)), "another key was not new");
    }

    /// A key stored owned is found by a borrowed form of it, as the JSON writer finds a pattern by a slice.
    #[test]
    fn a_row_map_finds_an_owned_key_by_a_borrowed_one() {
        let mut map: super::RowMap<Box<[u64]>, usize> = super::RowMap::default();
        map.insert(vec![1, 2].into(), 7);
        assert_eq!(
            map.get(&[1u64, 2][..]),
            Some(&7),
            "owned key not found by the slice it was made from"
        );
        assert_eq!(
            map.get(&[2u64, 1][..]),
            None,
            "another pattern was found as the same key"
        );
    }
}
