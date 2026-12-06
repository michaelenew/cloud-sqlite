//! Reading pages stored in column groups (see `colgroup`).
//!
//! A page in a group is read whole by fetching its whole group in one
//! range read (all pages of the group then go into the cache), or
//! projected by fetching only the group's head and the parts of the
//! columns a query reads. Each part fetched is cached on its own, so a
//! later query reading other columns fetches only what it lacks.

use crate::cache::{Entry, Key};
use crate::colgroup::{self, Head, Start};
use crate::engine::{Database, Result};
use crate::format::{FormatError, Loc, ObjRef};
use crate::store::Store;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// First read of a group's head before any head length has been seen.
const HEAD_PROBE: u32 = 16 << 10;
/// Bytes not wanted that a first read may take to bring the wanted column
/// parts in the same request rather than a second one.
const SPARE: u32 = 32 << 10;
/// Projected groups kept ready to hand out pages: at most this many, and
/// in all at most an eighth of the cache's budget in bytes.
const PROJECTED_GROUPS: usize = 4096;

/// A group with the parts one column set needs, indexed by page.
pub struct Projected {
    head: Head,
    skel: Arc<[u8]>,
    cols: Vec<Option<Arc<[u8]>>>,
    starts: Vec<Start>,
    keep: Arc<[bool]>,
}

impl Projected {
    /// Memory it holds, roughly.
    fn bytes(&self) -> usize {
        let index: usize = self.starts.iter().map(|s| 48 + 8 * s.cols.len()).sum();
        self.skel.len() + self.cols.iter().flatten().map(|c| c.len()).sum::<usize>() + index
    }

    /// Page `pgno`, at index `slot` in the group, projected.
    pub fn page(&self, slot: u8, pgno: u32) -> Result<Vec<u8>> {
        let st = self.starts.get(slot as usize).filter(|st| st.pgno == pgno).ok_or_else(|| FormatError::Corrupt(format!("page {pgno} is not where its column group says")))?;
        let cols: Vec<Option<&[u8]>> = self.cols.iter().map(|c| c.as_deref()).collect();
        Ok(colgroup::build_page(&self.head, &self.skel, &cols, Some(&self.keep), st)?)
    }
}

type ProjKey = (u64, u32, Arc<[bool]>);
type BuiltKey = (u64, u32, u32, Arc<[bool]>);

#[derive(Default)]
pub struct GroupState {
    projected: Mutex<Option<lru::LruCache<ProjKey, Arc<Projected>>>>,
    /// Bytes held by `projected`.
    projected_bytes: std::sync::atomic::AtomicUsize,
    /// Projected pages already built, so a page read again (by the next
    /// statement, or again by this one) is not rebuilt. Keyed by where the
    /// page is stored, which never changes content, and the columns kept.
    built: Mutex<Option<lru::LruCache<BuiltKey, Arc<[u8]>>>>,
    built_bytes: std::sync::atomic::AtomicUsize,
    built_skips: std::sync::atomic::AtomicUsize,
    /// Sizes seen in the last group read, to size the first read of the
    /// next: the head's length, and per column set, where its last part
    /// ended and how many bytes its parts took. Groups of one table are
    /// alike, so these are good guesses.
    hints: Mutex<Hints>,
}

#[derive(Default)]
struct Hints {
    head: u32,
    want: HashMap<Arc<[bool]>, (u32, u32)>,
}

/// A leaf page as its header and cell pointers, then its cell content
/// (from the content start to the end), dropping the zeros between. Only
/// for pages whose unused middle is all zeros, as built pages are.
fn compact(page: &[u8]) -> Option<Arc<[u8]>> {
    let n = u16::from_be_bytes([*page.get(3)?, *page.get(4)?]) as usize;
    let head = 8 + 2 * n;
    let top = match u16::from_be_bytes([page[5], page[6]]) as usize {
        0 => 65536,
        t => t,
    };
    if head > top || top > page.len() || page[head..top].iter().any(|&b| b != 0) {
        return None;
    }
    let mut out = Vec::with_capacity(4 + head + page.len() - top);
    out.extend_from_slice(&(head as u32).to_le_bytes());
    out.extend_from_slice(&page[..head]);
    out.extend_from_slice(&page[top..]);
    Some(out.into())
}

/// The page `compact` made `c` from.
fn expand(c: &[u8], page_size: usize) -> Option<Box<[u8]>> {
    let head = u32::from_le_bytes(c.get(..4)?.try_into().ok()?) as usize;
    let rest = c.get(4 + head..)?;
    if head + rest.len() > page_size {
        return None;
    }
    let mut p = vec![0u8; page_size].into_boxed_slice();
    p[..head].copy_from_slice(&c[4..4 + head]);
    p[page_size - rest.len()..].copy_from_slice(rest);
    Some(p)
}

fn part_key(loc: &Loc, off: u32) -> Key {
    Key { obj: ObjRef::group_part(loc.obj.num()), off: loc.off + off }
}

impl Database {
    /// The head of the group `loc` is in, from cache or the bucket.
    /// The first read takes `probe` bytes; column parts it brings whole are
    /// cached too.
    fn group_head(&self, loc: &Loc, probe: u32) -> Result<(Head, Arc<[u8]>)> {
        let k = part_key(loc, 0);
        if let Some(Entry::Page(b)) = self.cache.get(&k) {
            return Ok((colgroup::parse_head(&b)?, b));
        }
        let key = self.key(&loc.obj.key());
        let span = loc.span();
        let mut b = self.store.get_range(&key, loc.off as u64, (loc.off + span.min(probe.max(64))) as u64)?;
        let head = colgroup::parse_head(&b)?;
        if head.total_len > span {
            return Err(FormatError::Corrupt("column group longer than its location says".into()).into());
        }
        if (b.len() as u32) < head.head_len {
            let rest = self.store.get_range(&key, loc.off as u64 + b.len() as u64, (loc.off + head.head_len) as u64)?;
            b.extend_from_slice(&rest);
        }
        // Column parts that came along whole: keep them.
        for p in &head.parts[1..] {
            if p.off + p.stored <= b.len() as u32 {
                let pk = part_key(loc, p.off);
                if !self.cache.contains(&pk)
                    && let Ok(raw) = colgroup::decode_part(p, &b[p.off as usize..(p.off + p.stored) as usize])
                {
                    self.cache.insert(pk, Entry::Page(raw.into()), false);
                }
            }
        }
        b.truncate(head.head_len as usize);
        let b: Arc<[u8]> = b.into();
        self.cache.insert(k, Entry::Page(b.clone()), true);
        Ok((head, b))
    }

    /// Decoded parts `want` (0: skeleton, 1 + j: column j) of the group at
    /// `loc`, fetching those not cached with one range read per run of
    /// neighbouring parts.
    fn group_parts(&self, loc: &Loc, head: &Head, head_bytes: &[u8], want: &[usize]) -> Result<HashMap<usize, Arc<[u8]>>> {
        let mut out = HashMap::new();
        let mut missing = vec![];
        for &i in want {
            let p = head.parts.get(i).ok_or_else(|| FormatError::Corrupt("no such column group part".into()))?;
            let k = part_key(loc, p.off);
            if let Some(Entry::Page(b)) = self.cache.get(&k) {
                out.insert(i, b);
            } else if i == 0 {
                let raw: Arc<[u8]> = colgroup::decode_part(p, &head_bytes[p.off as usize..(p.off + p.stored) as usize])?.into();
                self.cache.insert(k, Entry::Page(raw.clone()), true);
                out.insert(0, raw);
            } else {
                missing.push(i);
            }
        }
        missing.sort_unstable();
        // Runs of parts with at most 16 KiB between them.
        let mut runs: Vec<(u32, u32, Vec<usize>)> = vec![];
        for i in missing {
            let p = head.parts[i];
            match runs.last_mut() {
                Some((_, e, v)) if p.off >= *e && p.off - *e <= 16 << 10 => {
                    *e = p.off + p.stored;
                    v.push(i);
                }
                _ => runs.push((p.off, p.off + p.stored, vec![i])),
            }
        }
        let key = self.key(&loc.obj.key());
        let fetched = crate::engine::par_map(runs, self.cfg.fetch_threads.max(1), |(s, e, v)| -> Result<Vec<(usize, Arc<[u8]>)>> {
            let b = self.store.get_range(&key, (loc.off + s) as u64, (loc.off + e) as u64)?;
            let mut got = vec![];
            for i in v {
                let p = head.parts[i];
                let at = (p.off - s) as usize;
                let stored = b.get(at..at + p.stored as usize).ok_or_else(|| FormatError::Corrupt("short read of a column group".into()))?;
                let raw: Arc<[u8]> = colgroup::decode_part(&p, stored)?.into();
                self.cache.insert(part_key(loc, p.off), Entry::Page(raw.clone()), false);
                got.push((i, raw));
            }
            Ok(got)
        });
        for f in fetched {
            for (i, raw) in f? {
                out.insert(i, raw);
            }
        }
        Ok(out)
    }

    /// Every page of the group at `loc`, whole, fetched in one read. All of
    /// them go into the cache.
    pub fn group_whole(&self, loc: &Loc) -> Result<Vec<(u32, Arc<[u8]>)>> {
        self.stats.page_fetches.fetch_add(1, Relaxed);
        let b = self.store.get_range(&self.key(&loc.obj.key()), loc.off as u64, (loc.off + loc.span()) as u64)?;
        let pages = colgroup::decode_all(&b)?;
        let mut out = Vec::with_capacity(pages.len());
        for (slot, (pgno, page)) in pages.into_iter().enumerate() {
            let k = Key { obj: loc.obj, off: loc.off + slot as u32 };
            let page: Arc<[u8]> = page.into();
            self.cache.insert(k, Entry::Page(page.clone()), false);
            out.push((pgno, page));
        }
        Ok(out)
    }

    /// The page at `loc` projected to `keep`, if built before and still
    /// kept.
    pub fn built_page(&self, loc: &Loc, keep: &Arc<[bool]>, page_size: usize) -> Option<Box<[u8]>> {
        let k: BuiltKey = (loc.obj.0, loc.off, loc.len, keep.clone());
        let c = self.groups.built.lock().as_mut()?.get(&k).cloned()?;
        expand(&c, page_size)
    }

    /// Keep a projected leaf page for `built_page`, within a quarter of the
    /// cache's budget. Kept without the empty space in its middle.
    pub fn keep_built(&self, loc: &Loc, keep: &Arc<[bool]>, page: &[u8]) {
        let Some(page) = compact(page) else { return };
        let k: BuiltKey = (loc.obj.0, loc.off, loc.len, keep.clone());
        let limit = self.cache.budget() / 4;
        let held = &self.groups.built_bytes;
        let mut g = self.groups.built.lock();
        let l = g.get_or_insert_with(|| lru::LruCache::unbounded());
        let n = page.len();
        // Full: admit only now and then. A scan larger than the store would
        // otherwise evict each page just before it comes round again, and
        // nothing would ever be found; this way most of what is kept stays.
        if held.load(Relaxed) + n > limit {
            let c = self.groups.built_skips.fetch_add(1, Relaxed);
            if c % 16 != 0 {
                return;
            }
        }
        if let Some(old) = l.put(k, page) {
            held.fetch_sub(old.len(), Relaxed);
        }
        held.fetch_add(n, Relaxed);
        while held.load(Relaxed) > limit {
            match l.pop_lru() {
                Some((_, old)) => held.fetch_sub(old.len(), Relaxed),
                None => break,
            };
        }
    }

    /// Whether the group at `loc` is ready for `keep`.
    pub fn has_projected(&self, loc: &Loc, keep: &Arc<[bool]>) -> bool {
        let pk: ProjKey = (loc.obj.0, loc.off, keep.clone());
        self.groups.projected.lock().as_mut().is_some_and(|l| l.contains(&pk))
    }

    /// The group at `loc` ready to hand out pages with only the columns
    /// marked in `keep`.
    pub fn group_projected(&self, loc: &Loc, keep: &Arc<[bool]>) -> Result<Arc<Projected>> {
        let pk: ProjKey = (loc.obj.0, loc.off, keep.clone());
        {
            let mut g = self.groups.projected.lock();
            let l = g.get_or_insert_with(|| lru::LruCache::new(std::num::NonZeroUsize::new(PROJECTED_GROUPS).unwrap()));
            if let Some(p) = l.get(&pk) {
                return Ok(p.clone());
            }
        }
        // First read: the head with some room to spare, and the wanted
        // parts too if, going by the last group, they follow closely.
        let probe = {
            let h = self.groups.hints.lock();
            let head = if h.head == 0 { HEAD_PROBE } else { h.head + h.head / 8 };
            match h.want.get(keep) {
                Some(&(end, bytes)) if end <= head + bytes + SPARE => (end + end / 8).max(head),
                _ => head,
            }
        };
        let (head, head_bytes) = self.group_head(loc, probe)?;
        let want: Vec<usize> = std::iter::once(0).chain((0..head.columns()).filter(|&j| keep.get(j).copied().unwrap_or(false)).map(|j| j + 1)).collect();
        {
            let mut h = self.groups.hints.lock();
            h.head = head.head_len;
            let cols = want[1..].iter().map(|&i| head.parts[i]);
            let end = cols.clone().map(|p| p.off + p.stored).max().unwrap_or(head.head_len);
            let bytes = cols.map(|p| p.stored).sum();
            if h.want.len() >= 64 && !h.want.contains_key(keep) {
                h.want.clear();
            }
            h.want.insert(keep.clone(), (end, bytes));
        }
        let parts = self.group_parts(loc, &head, &head_bytes, &want)?;
        let skel = parts.get(&0).cloned().ok_or_else(|| FormatError::Corrupt("column group skeleton missing".into()))?;
        let cols: Vec<Option<Arc<[u8]>>> = (0..head.columns()).map(|j| parts.get(&(j + 1)).cloned()).collect();
        let refs: Vec<Option<&[u8]>> = cols.iter().map(|c| c.as_deref()).collect();
        let starts = colgroup::index(&head, &skel, &refs)?;
        let p = Arc::new(Projected { head, skel, cols, starts, keep: keep.clone() });
        let limit = (self.cache.budget() / 8).max(16 << 20);
        let size = p.bytes();
        let mut g = self.groups.projected.lock();
        let l = g.as_mut().unwrap();
        let held = &self.groups.projected_bytes;
        if let Some((_, old)) = l.push(pk, p.clone()) {
            held.fetch_sub(old.bytes(), Relaxed);
        }
        held.fetch_add(size, Relaxed);
        while held.load(Relaxed) > limit && l.len() > 1 {
            match l.pop_lru() {
                Some((_, old)) => held.fetch_sub(old.bytes(), Relaxed),
                None => break,
            };
        }
        Ok(p)
    }
}
