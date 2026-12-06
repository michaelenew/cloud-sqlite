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
/// A row read in a run at most this long reads from the group's head to
/// the run's end at once.
const WHOLE_PROBE: u32 = 2 << 20;
const BUILT_SHARDS: usize = 16;

fn built_shard(loc: &Loc) -> usize {
    ((loc.off as u64 ^ loc.obj.0 ^ (loc.len as u64 >> 24)) as usize).wrapping_mul(0x9E37_79B9) >> 7 & (BUILT_SHARDS - 1)
}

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

type ProjKey = (u64, u32, Cols);
type BuiltKey = (u64, u32, u32, Cols);

/// A set of columns as a cache key: hashed once (the same set is looked up
/// for every page of a scan), compared by content.
#[derive(Clone)]
struct Cols(u64, Arc<[bool]>);

impl Cols {
    fn of(keep: &Arc<[bool]>) -> Cols {
        thread_local! {
            static LAST: std::cell::Cell<(usize, usize, u64)> = const { std::cell::Cell::new((0, 0, 0)) };
        }
        let id = (Arc::as_ptr(keep) as *const bool as usize, keep.len());
        let h = LAST.with(|l| {
            let (p, n, h) = l.get();
            if (p, n) == id && p != 0 {
                return h;
            }
            let mut h = 0xcbf2_9ce4_8422_2325u64 ^ keep.len() as u64;
            for (i, &k) in keep.iter().enumerate() {
                if k {
                    h = (h ^ i as u64).wrapping_mul(0x100_0000_01b3);
                }
            }
            l.set((id.0, id.1, h));
            h
        });
        Cols(h, keep.clone())
    }
}

impl std::hash::Hash for Cols {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        state.write_u64(self.0);
    }
}

impl PartialEq for Cols {
    fn eq(&self, o: &Cols) -> bool {
        self.0 == o.0 && (Arc::ptr_eq(&self.1, &o.1) || self.1 == o.1)
    }
}

impl Eq for Cols {}

#[derive(Default)]
pub struct GroupState {
    projected: Mutex<Option<lru::LruCache<ProjKey, Arc<Projected>>>>,
    /// Bytes held by `projected`.
    projected_bytes: std::sync::atomic::AtomicUsize,
    /// Projected pages already built, so a page read again (by the next
    /// statement, or again by this one) is not rebuilt. Keyed by where the
    /// page is stored, which never changes content, and the columns kept.
    /// In shards, so read-ahead threads storing pages and the reader
    /// taking them do not wait on one lock; `built_bytes` per shard.
    built: [Mutex<Option<lru::LruCache<BuiltKey, Arc<[u8]>>>>; BUILT_SHARDS],
    built_bytes: [std::sync::atomic::AtomicUsize; BUILT_SHARDS],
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
    /// Length of the heads of the last run seen.
    heads: u32,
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
        let mut b = self.store.get_range(&key, loc.off as u64, (loc.off + loc.tail().min(probe.max(64))) as u64)?;
        let head = colgroup::parse_head(&b)?;
        if head.run.is_none() && head.total_len > span {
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
        if let Some(run) = head.run {
            self.keep_run_heads(loc.obj.num(), loc.off, &b, head.head_len as usize, loc.off - run.back + run.heads_len);
        }
        b.truncate(head.head_len as usize);
        let b: Arc<[u8]> = b.into();
        self.cache.insert(k, Entry::Page(b.clone()), true);
        Ok((head, b))
    }

    /// Cache the heads of a run found whole in `b` (read from offset `at`),
    /// from position `from` on, up to `end` (where the run's heads end).
    /// Returns the heads found, by offset.
    fn keep_run_heads(&self, num: u64, at: u32, b: &[u8], mut from: usize, end: u32) -> Vec<(u32, Head, Arc<[u8]>)> {
        let mut out = vec![];
        while at as u64 + (from as u64) < end as u64 && from < b.len() {
            let Ok(h) = colgroup::parse_head(&b[from..]) else { break };
            let len = h.head_len as usize;
            if h.run.is_none() || len == 0 || from + len > b.len() {
                break;
            }
            let off = at + from as u32;
            let k = Key { obj: ObjRef::group_part(num), off };
            let bytes: Arc<[u8]> = match self.cache.get(&k) {
                Some(Entry::Page(c)) => c,
                _ => {
                    let c: Arc<[u8]> = b[from..from + len].into();
                    self.cache.insert(k, Entry::Page(c.clone()), true);
                    c
                }
            };
            out.push((off, h, bytes));
            from += len;
        }
        out
    }

    /// Heads of groups in runs (`locs`, all in one object), from cache or
    /// the bucket. A run's heads lie back to back, so the heads of
    /// neighbouring groups come with one read.
    fn run_heads(&self, locs: &[Loc]) -> Result<Vec<(Head, Arc<[u8]>)>> {
        let mut out: Vec<Option<(Head, Arc<[u8]>)>> = vec![None; locs.len()];
        // For heads not read whole: where their run is, if seen.
        let mut runs: Vec<Option<colgroup::Run>> = vec![None; locs.len()];
        let mut missing = vec![];
        for (i, l) in locs.iter().enumerate() {
            match self.cache.get(&part_key(l, 0)) {
                Some(Entry::Page(b)) => out[i] = Some((colgroup::parse_head(&b)?, b)),
                _ => missing.push(i),
            }
        }
        if !missing.is_empty() {
            // Enough for one head, or a run's heads, going by the last run.
            let guess = {
                let h = self.groups.hints.lock();
                (if h.head == 0 { HEAD_PROBE } else { h.head + h.head / 8 }).max(h.heads.min(4 << 20))
            };
            missing.sort_by_key(|&i| (locs[i].obj.0, locs[i].off));
            // Stretches of heads to read: (object, start, end, which).
            let mut reads: Vec<(ObjRef, u32, u32, Vec<usize>)> = vec![];
            for i in missing {
                let l = locs[i];
                let e = l.off.saturating_add(guess);
                match reads.last_mut() {
                    Some((o, _, end, v)) if *o == l.obj && l.off <= *end + (64 << 10) => {
                        *end = (*end).max(e);
                        v.push(i);
                    }
                    _ => reads.push((l.obj, l.off, e, vec![i])),
                }
            }
            type Got = (usize, Option<(Head, Arc<[u8]>)>, Option<colgroup::Run>);
            let got = crate::engine::par_map(reads, self.cfg.fetch_threads.max(1), |(obj, s, e, which)| -> Result<Vec<Got>> {
                let b = self.store.get_range(&self.key(&obj.key()), s as u64, e as u64)?;
                let mut found: HashMap<u32, (Head, Arc<[u8]>)> = HashMap::new();
                let mut res = vec![];
                for i in which {
                    let off = locs[i].off;
                    if !found.contains_key(&off) {
                        let from = (off - s) as usize;
                        if let Ok(h) = colgroup::parse_head(b.get(from..).unwrap_or(&[]))
                            && let Some(run) = h.run
                        {
                            for (o, h, bytes) in self.keep_run_heads(obj.num(), s, &b, from, off - run.back + run.heads_len) {
                                found.insert(o, (h, bytes));
                            }
                        }
                    }
                    let run = colgroup::run_info(b.get((off - s) as usize..).unwrap_or(&[])).ok();
                    res.push((i, found.get(&off).cloned(), run));
                }
                Ok(res)
            });
            for g in got {
                for (i, h, run) in g? {
                    out[i] = h;
                    runs[i] = run;
                }
            }
        }
        // Heads not whole in what was read: the rest of their runs' heads,
        // one read per run (where a run's heads end is in any head's fixed
        // part, read now if need be).
        let left: Vec<usize> = (0..locs.len()).filter(|&i| out[i].is_none()).collect();
        if !left.is_empty() {
            let mut reads: Vec<(ObjRef, u32, u32, Vec<usize>)> = vec![];
            for i in left {
                let l = locs[i];
                match reads.last_mut() {
                    Some((o, _, e, v)) if *o == l.obj && l.off < *e => v.push(i),
                    _ => {
                        let run = match runs[i] {
                            Some(r) => r,
                            None => colgroup::run_info(&self.store.get_range(&self.key(&l.obj.key()), l.off as u64, (l.off as usize + colgroup::RUN_FIXED) as u64)?)?,
                        };
                        reads.push((l.obj, l.off, l.off - run.back + run.heads_len, vec![i]));
                    }
                }
            }
            let got = crate::engine::par_map(reads, self.cfg.fetch_threads.max(1), |(obj, s, e, which)| -> Result<Vec<(usize, (Head, Arc<[u8]>))>> {
                let b = self.store.get_range(&self.key(&obj.key()), s as u64, e as u64)?;
                let found: HashMap<u32, (Head, Arc<[u8]>)> = self.keep_run_heads(obj.num(), s, &b, 0, e).into_iter().map(|(o, h, b)| (o, (h, b))).collect();
                which.into_iter().map(|i| found.get(&locs[i].off).cloned().map(|h| (i, h)).ok_or_else(|| FormatError::Corrupt("column run head not where its location says".into()).into())).collect()
            });
            for g in got {
                for (i, h) in g? {
                    out[i] = Some(h);
                }
            }
        }
        let mut res = Vec::with_capacity(locs.len());
        for h in out {
            let (h, b) = h.unwrap();
            if h.run.is_none() {
                return Err(FormatError::Corrupt("column run head expected".into()).into());
            }
            res.push((h, b));
        }
        if let Some((h, _)) = res.last() {
            let mut hints = self.groups.hints.lock();
            hints.head = h.head_len;
            hints.heads = h.run.map_or(0, |r| r.heads_len);
        }
        Ok(res)
    }

    /// Parts `want[i]` of the run groups at `locs[i]` (heads in `heads`),
    /// decoded. Those not cached are fetched with one range read per
    /// stretch of neighbouring parts: the same column of neighbouring
    /// groups in a run is one stretch. With `keep_parts`, fetched parts are
    /// cached.
    fn run_parts(&self, locs: &[Loc], heads: &[(Head, Arc<[u8]>)], want: &[Vec<usize>], keep_parts: bool) -> Result<Vec<HashMap<usize, Arc<[u8]>>>> {
        let mut out: Vec<HashMap<usize, Arc<[u8]>>> = vec![HashMap::new(); locs.len()];
        // (absolute offset, group, part)
        let mut missing: Vec<(ObjRef, u32, usize, usize)> = vec![];
        for (g, ((l, (head, hb)), w)) in locs.iter().zip(heads).zip(want).enumerate() {
            for &i in w {
                let p = head.parts.get(i).ok_or_else(|| FormatError::Corrupt("no such column group part".into()))?;
                let k = part_key(l, p.off);
                if let Some(Entry::Page(b)) = self.cache.get(&k) {
                    out[g].insert(i, b);
                } else if i == 0 {
                    let raw: Arc<[u8]> = colgroup::decode_part(p, hb.get(p.off as usize..(p.off + p.stored) as usize).ok_or_else(|| FormatError::Corrupt("column run skeleton outside its head".into()))?)?.into();
                    self.cache.insert(k, Entry::Page(raw.clone()), true);
                    out[g].insert(0, raw);
                } else {
                    missing.push((l.obj, l.off + p.off, g, i));
                }
            }
        }
        missing.sort_unstable_by_key(|m| (m.0.0, m.1));
        missing.dedup_by_key(|m| (m.0.0, m.1));
        const GAP: u32 = 16 << 10;
        const MAX_READ: u32 = 16 << 20;
        let mut reads: Vec<(ObjRef, u32, u32, Vec<(u32, usize, usize)>)> = vec![];
        for (obj, off, g, i) in missing {
            let stored = heads[g].0.parts[i].stored;
            match reads.last_mut() {
                Some((o, s, e, v)) if *o == obj && off >= *e && off - *e <= GAP && off + stored - *s <= MAX_READ => {
                    *e = off + stored;
                    v.push((off, g, i));
                }
                _ => reads.push((obj, off, off + stored, vec![(off, g, i)])),
            }
        }
        // A row read wants every column of a group: one request per column,
        // all at once.
        let threads = self.cfg.fetch_threads.max(reads.len().min(256)).max(1);
        let fetched = crate::engine::par_map(reads, threads, |(obj, s, e, v)| -> Result<Vec<(usize, usize, Arc<[u8]>)>> {
            let b = self.store.get_range(&self.key(&obj.key()), s as u64, e as u64)?;
            let mut got = vec![];
            for (off, g, i) in v {
                let p = heads[g].0.parts[i];
                let at = (off - s) as usize;
                let stored = b.get(at..at + p.stored as usize).ok_or_else(|| FormatError::Corrupt("short read of a column run".into()))?;
                let raw: Arc<[u8]> = colgroup::decode_part(&p, stored)?.into();
                if keep_parts {
                    self.cache.insert(Key { obj: ObjRef::group_part(obj.num()), off }, Entry::Page(raw.clone()), false);
                }
                got.push((g, i, raw));
            }
            Ok(got)
        });
        for f in fetched {
            for (g, i, raw) in f? {
                out[g].insert(i, raw);
            }
        }
        // Parts shared by two entries of `locs` (the same group twice).
        for g in 0..locs.len() {
            for &i in &want[g] {
                if !out[g].contains_key(&i)
                    && let Some(h) = (0..locs.len()).find(|&h| locs[h].obj == locs[g].obj && locs[h].off == locs[g].off && out[h].contains_key(&i))
                {
                    let b = out[h][&i].clone();
                    out[g].insert(i, b);
                }
            }
        }
        Ok(out)
    }

    /// Groups in runs (`locs`) ready to hand out pages with only the
    /// columns in `keep`: their heads and the parts wanted are fetched
    /// together, one read per column for neighbouring groups.
    pub fn runs_projected(&self, locs: &[Loc], keep: &Arc<[bool]>) -> Result<Vec<Arc<Projected>>> {
        let mut out: Vec<Option<Arc<Projected>>> = locs.iter().map(|l| self.projected_cached(l, keep)).collect();
        let todo: Vec<usize> = (0..locs.len()).filter(|&i| out[i].is_none()).collect();
        if !todo.is_empty() {
            let mut tl: Vec<Loc> = todo.iter().map(|&i| locs[i]).collect();
            let mut heads = self.run_heads(&tl)?;
            // One group missed on its own (where a scan starts): fetch the
            // columns for the groups after it in the run too, in the same
            // reads; their heads came with its head.
            if let ([l], [(h, _)]) = (&tl[..], &heads[..])
                && let Some(run) = h.run
            {
                let (obj, end) = (l.obj, l.off - run.back + run.heads_len);
                let mut off = l.off + h.head_len;
                while off < end && tl.len() < 128 {
                    let next = Loc { obj, off, len: 0 };
                    match self.cache.get(&part_key(&next, 0)) {
                        Some(Entry::Page(b)) => {
                            let nh = colgroup::parse_head(&b)?;
                            off += nh.head_len;
                            tl.push(next);
                            heads.push((nh, b));
                        }
                        _ => break,
                    }
                }
            }
            let want: Vec<Vec<usize>> = heads.iter().map(|(h, _)| std::iter::once(0).chain((0..h.columns()).filter(|&j| keep.get(j).copied().unwrap_or(false)).map(|j| j + 1)).collect()).collect();
            let parts = self.run_parts(&tl, &heads, &want, true)?;
            for ((&i, (head, _)), parts) in todo.iter().zip(heads).zip(parts) {
                let skel = parts.get(&0).cloned().ok_or_else(|| FormatError::Corrupt("column group skeleton missing".into()))?;
                let cols: Vec<Option<Arc<[u8]>>> = (0..head.columns()).map(|j| parts.get(&(j + 1)).cloned()).collect();
                let refs: Vec<Option<&[u8]>> = cols.iter().map(|c| c.as_deref()).collect();
                let starts = colgroup::index(&head, &skel, &refs)?;
                let p = Arc::new(Projected { head, skel, cols, starts, keep: keep.clone() });
                self.keep_projected(&locs[i], p.clone());
                out[i] = Some(p);
            }
        }
        Ok(out.into_iter().map(|p| p.unwrap()).collect())
    }

    /// Build the pages of projected groups (`locs[i]` is a page of group
    /// `groups[i]`) and keep them for `built_page`, last group first: the
    /// reader builds from the front what it needs before this gets there,
    /// so the two rarely build the same page.
    pub fn prebuild(&self, locs: &[Loc], groups: &[Arc<Projected>]) {
        for (l, p) in locs.iter().zip(groups).rev() {
            let ps = p.head.page_size as usize;
            for (slot, st) in p.starts.iter().enumerate().rev() {
                let pl = Loc { obj: l.obj, off: l.off, len: ((slot as u32) << 24) | (l.len & 0x00ff_ffff) };
                if self.built_page(&pl, &p.keep, ps).is_none()
                    && let Ok(page) = p.page(slot as u8, st.pgno)
                {
                    self.keep_built(&pl, &p.keep, &page);
                }
            }
        }
    }

    /// Every page of the groups in runs at `locs`, whole. All go into the
    /// cache. Neighbouring groups' columns come one read per column.
    pub fn runs_whole(&self, locs: &[Loc]) -> Result<Vec<Vec<(u32, Arc<[u8]>)>>> {
        let mut uniq: Vec<Loc> = vec![];
        for l in locs {
            if !uniq.iter().any(|u| u.obj == l.obj && u.off == l.off) {
                uniq.push(*l);
            }
        }
        self.stats.page_fetches.fetch_add(uniq.len() as u64, Relaxed);
        // Every part of a group lies between its head and the end of its
        // run. If the groups wanted are most of that (a scan reading whole
        // pages), or it is small (a row read in a small run), read it in one
        // go: one round trip instead of heads first, then parts.
        let mut built: Vec<Option<Vec<(u32, Arc<[u8]>)>>> = vec![None; uniq.len()];
        if let Some(first) = uniq.iter().min_by_key(|l| l.off) {
            let tail = first.tail();
            let own: u64 = uniq.iter().filter(|l| l.obj == first.obj && l.off < first.off + tail).map(|l| l.span() as u64).sum();
            if tail <= WHOLE_PROBE || own * 2 >= tail as u64 {
                let b = self.get_range_par(&self.key(&first.obj.key()), first.off as u64, (first.off + tail) as u64)?;
                let head = colgroup::parse_head(&b)?;
                let run = head.run.ok_or_else(|| FormatError::Corrupt("column run head expected".into()))?;
                self.keep_run_heads(first.obj.num(), first.off, &b, 0, first.off - run.back + run.heads_len);
                // Every group whose head and parts came whole: the next
                // read of this run then finds them cached.
                let heads_end = (run.heads_len - run.back) as usize;
                let mut at = 0usize;
                while at < heads_end.min(b.len()) {
                    let Ok(h) = colgroup::parse_head(&b[at..]) else { break };
                    let off = first.off + at as u32;
                    let next = at + h.head_len as usize;
                    if at + h.total_len as usize <= b.len() {
                        let i = uniq.iter().position(|u| u.obj == first.obj && u.off == off);
                        if i.is_some() || !self.cache.contains(&Key { obj: first.obj, off }) {
                            let mut v = vec![];
                            for (slot, (pgno, page)) in colgroup::decode_at(&b, at)?.into_iter().enumerate() {
                                let page: Arc<[u8]> = page.into();
                                self.cache.insert(Key { obj: first.obj, off: off + slot as u32 }, Entry::Page(page.clone()), false);
                                v.push((pgno, page));
                            }
                            if let Some(i) = i {
                                built[i] = Some(v);
                            }
                        }
                    }
                    at = next;
                }
            }
        }
        let rest: Vec<Loc> = uniq.iter().zip(&built).filter(|(_, b)| b.is_none()).map(|(l, _)| *l).collect();
        if !rest.is_empty() {
            for (l, v) in rest.iter().zip(self.runs_whole_parts(&rest)?) {
                let i = uniq.iter().position(|u| u.obj == l.obj && u.off == l.off).unwrap();
                built[i] = Some(v);
            }
        }
        let built: Vec<Vec<(u32, Arc<[u8]>)>> = built.into_iter().map(|b| b.unwrap()).collect();
        Ok(locs.iter().map(|l| built[uniq.iter().position(|u| u.obj == l.obj && u.off == l.off).unwrap()].clone()).collect())
    }

    /// Range read of `[s, e)`, in pieces of at most 4 MiB fetched at once
    /// when larger: one stream from object storage is slower than several.
    fn get_range_par(&self, key: &str, s: u64, e: u64) -> Result<Vec<u8>> {
        const PIECE: u64 = 4 << 20;
        if e - s <= PIECE {
            return Ok(self.store.get_range(key, s, e)?);
        }
        let pieces: Vec<(u64, u64)> = (s..e).step_by(PIECE as usize).map(|a| (a, (a + PIECE).min(e))).collect();
        let mut out = Vec::with_capacity((e - s) as usize);
        for p in crate::engine::par_map(pieces, self.cfg.fetch_threads.max(1), |(a, b)| self.store.get_range(key, a, b)) {
            let p = p?;
            let short = (p.len() as u64) < PIECE;
            out.extend_from_slice(&p);
            // The object ended inside this piece.
            if short {
                break;
            }
        }
        Ok(out)
    }

    /// `runs_whole` for groups read from their heads and parts.
    fn runs_whole_parts(&self, uniq: &[Loc]) -> Result<Vec<Vec<(u32, Arc<[u8]>)>>> {
        let heads = self.run_heads(uniq)?;
        let want: Vec<Vec<usize>> = heads.iter().map(|(h, _)| (0..h.parts.len()).collect()).collect();
        let parts = self.run_parts(uniq, &heads, &want, false)?;
        let mut built: Vec<Vec<(u32, Arc<[u8]>)>> = vec![];
        for ((l, (head, _)), parts) in uniq.iter().zip(&heads).zip(parts) {
            let skel = parts.get(&0).ok_or_else(|| FormatError::Corrupt("column group skeleton missing".into()))?;
            let cols: Vec<Option<&[u8]>> = (0..head.columns()).map(|j| parts.get(&(j + 1)).map(|c| &c[..])).collect();
            let pages = colgroup::build(head, skel, &cols, None)?;
            let mut v = Vec::with_capacity(pages.len());
            for (slot, (pgno, page)) in pages.into_iter().enumerate() {
                let k = Key { obj: l.obj, off: l.off + slot as u32 };
                let page: Arc<[u8]> = page.into();
                self.cache.insert(k, Entry::Page(page.clone()), false);
                v.push((pgno, page));
            }
            built.push(v);
        }
        Ok(built)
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
        if loc.obj.is_run() {
            return Ok(self.runs_whole(std::slice::from_ref(loc))?.pop().unwrap());
        }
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
        let k: BuiltKey = (loc.obj.0, loc.off, loc.len, Cols::of(keep));
        let c = self.groups.built[built_shard(loc)].lock().as_mut()?.get(&k).cloned()?;
        expand(&c, page_size)
    }

    /// Keep a projected leaf page for `built_page`, within a quarter of the
    /// cache's budget. Kept without the empty space in its middle.
    pub fn keep_built(&self, loc: &Loc, keep: &Arc<[bool]>, page: &[u8]) {
        let Some(page) = compact(page) else { return };
        let k: BuiltKey = (loc.obj.0, loc.off, loc.len, Cols::of(keep));
        let sh = built_shard(loc);
        let limit = self.cache.budget() / 4 / BUILT_SHARDS;
        let held = &self.groups.built_bytes[sh];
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
        let mut g = self.groups.built[sh].lock();
        let l = g.get_or_insert_with(|| lru::LruCache::unbounded());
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
        let pk: ProjKey = (loc.obj.0, loc.off, Cols::of(keep));
        self.groups.projected.lock().as_mut().is_some_and(|l| l.contains(&pk))
    }

    /// The group at `loc` ready to hand out pages with only the columns
    /// marked in `keep`.
    pub fn group_projected(&self, loc: &Loc, keep: &Arc<[bool]>) -> Result<Arc<Projected>> {
        if let Some(p) = self.projected_cached(loc, keep) {
            return Ok(p);
        }
        if loc.obj.is_run() {
            return Ok(self.runs_projected(std::slice::from_ref(loc), keep)?.pop().unwrap());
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
        self.keep_projected(loc, p.clone());
        Ok(p)
    }

    fn projected_cached(&self, loc: &Loc, keep: &Arc<[bool]>) -> Option<Arc<Projected>> {
        let pk: ProjKey = (loc.obj.0, loc.off, Cols::of(keep));
        self.groups.projected.lock().as_mut()?.get(&pk).cloned()
    }

    /// Keep a projected group, within an eighth of the cache's budget.
    fn keep_projected(&self, loc: &Loc, p: Arc<Projected>) {
        let pk: ProjKey = (loc.obj.0, loc.off, Cols::of(&p.keep));
        let limit = (self.cache.budget() / 8).max(16 << 20);
        let size = p.bytes();
        let mut g = self.groups.projected.lock();
        let l = g.get_or_insert_with(|| lru::LruCache::new(std::num::NonZeroUsize::new(PROJECTED_GROUPS).unwrap()));
        let held = &self.groups.projected_bytes;
        if let Some((_, old)) = l.push(pk, p) {
            held.fetch_sub(old.bytes(), Relaxed);
        }
        held.fetch_add(size, Relaxed);
        while held.load(Relaxed) > limit && l.len() > 1 {
            match l.pop_lru() {
                Some((_, old)) => held.fetch_sub(old.bytes(), Relaxed),
                None => break,
            };
        }
    }
}
