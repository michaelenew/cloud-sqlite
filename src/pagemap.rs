//! A compact, cheaply copyable map from page number to location.
//!
//! Entries live in sorted runs of up to 256 neighbouring page numbers, each
//! run shared between copies until one of them changes it. About 20 bytes
//! per page, and copying the whole map copies only the run pointers.

use crate::format::Loc;
use std::collections::BTreeMap;
use std::sync::Arc;

const SHIFT: u32 = 8;

#[derive(Clone, Default, Debug)]
pub struct PageMap {
    runs: BTreeMap<u32, Arc<Vec<(u32, Loc)>>>,
    len: usize,
}

impl PageMap {
    pub fn new() -> PageMap {
        PageMap::default()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, p: u32) -> Option<&Loc> {
        let r = self.runs.get(&(p >> SHIFT))?;
        r.binary_search_by_key(&p, |e| e.0).ok().map(|i| &r[i].1)
    }

    pub fn insert(&mut self, p: u32, l: Loc) -> Option<Loc> {
        let r = Arc::make_mut(self.runs.entry(p >> SHIFT).or_default());
        match r.binary_search_by_key(&p, |e| e.0) {
            Ok(i) => Some(std::mem::replace(&mut r[i].1, l)),
            Err(i) => {
                r.insert(i, (p, l));
                self.len += 1;
                None
            }
        }
    }

    pub fn remove(&mut self, p: u32) -> Option<Loc> {
        let key = p >> SHIFT;
        let r = self.runs.get_mut(&key)?;
        let i = r.binary_search_by_key(&p, |e| e.0).ok()?;
        let r = Arc::make_mut(r);
        let (_, l) = r.remove(i);
        self.len -= 1;
        if r.is_empty() {
            self.runs.remove(&key);
        }
        Some(l)
    }

    /// Remove every page numbered above `n`.
    pub fn truncate_above(&mut self, n: u32) {
        let key = n >> SHIFT;
        for (_, r) in self.runs.split_off(&(key + 1)) {
            self.len -= r.len();
        }
        if let Some(r) = self.runs.get_mut(&key)
            && r.last().is_some_and(|e| e.0 > n)
        {
            let r = Arc::make_mut(r);
            let keep = r.partition_point(|e| e.0 <= n);
            self.len -= r.len() - keep;
            r.truncate(keep);
            if r.is_empty() {
                self.runs.remove(&key);
            }
        }
    }

    /// All entries, in page order.
    pub fn iter(&self) -> impl Iterator<Item = (u32, Loc)> + '_ {
        self.runs.values().flat_map(|r| r.iter().copied())
    }

    pub fn keys(&self) -> impl Iterator<Item = u32> + '_ {
        self.iter().map(|e| e.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::ObjRef;
    use rand::{Rng, SeedableRng};

    #[test]
    fn matches_a_btreemap() {
        let mut r = rand::rngs::StdRng::seed_from_u64(7);
        let mut m = PageMap::new();
        let mut want = BTreeMap::new();
        for step in 0..20_000 {
            let p = r.random_range(1..5000u32);
            match r.random_range(0..10) {
                0 => assert_eq!(m.remove(p), want.remove(&p)),
                1 if step % 50 == 0 => {
                    let n = r.random_range(0..5000);
                    m.truncate_above(n);
                    want.retain(|k, _| *k <= n);
                }
                _ => {
                    let l = Loc { obj: ObjRef::seg(step), off: p, len: 1 };
                    assert_eq!(m.insert(p, l), want.insert(p, l));
                }
            }
            if step % 997 == 0 {
                let copy = m.clone();
                m.insert(1, Loc::ZERO);
                want.insert(1, Loc::ZERO);
                assert_eq!(copy.get(1).is_some(), copy.iter().any(|e| e.0 == 1));
            }
            assert_eq!(m.len(), want.len());
        }
        assert!(m.iter().eq(want.iter().map(|(k, v)| (*k, *v))));
        for p in 0..5001 {
            assert_eq!(m.get(p), want.get(&p));
        }
    }
}
