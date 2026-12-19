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

/// A map that lives for one batch and is looked up once per row of it. Its hasher is foldhash's, which is several times
/// cheaper than std's SipHash on the small keys a row looks up. It resists crafted collisions less than SipHash does,
/// but it is seeded at random per process, and a map that lives for one batch holds at most a batch's keys.
pub(crate) type RowMap<K, V> = std::collections::HashMap<K, V, foldhash::fast::RandomState>;

#[cfg(test)]
mod tests {
    /// A row's lookup borrows its key, as the JSON writer looks a pattern up by a slice of its patterns.
    #[test]
    fn a_row_map_finds_an_owned_key_by_a_borrowed_one() {
        let mut map: super::RowMap<Box<[u64]>, usize> = super::RowMap::default();
        map.insert(vec![1, 2].into(), 7);
        assert_eq!(map.get(&[1u64, 2][..]), Some(&7), "found by the slice it was made from");
        assert_eq!(map.get(&[2u64, 1][..]), None, "another pattern is another key");
    }
}
