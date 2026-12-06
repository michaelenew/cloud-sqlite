//! Column groups: a run of one table's leaf pages, stored column by column.
//!
//! In SQLite's own format a page holds whole rows, so reading one column
//! of a table means fetching every column. A column group stores up to
//! `MAX_PAGES` neighbouring leaf pages of a table (about 1 MiB of rows)
//! split in parts, each compressed on its own:
//!
//! - the *skeleton*: for each page its number and the shape of each row
//!   (its rowid and how many columns its record has);
//! - one part per column: that column's type code and value for every row
//!   of the group, in order.
//!
//! Any page of the group can be rebuilt from the skeleton and the column
//! parts, either whole (all parts) or projected (only the parts of the
//! columns a query reads, the rest left NULL; see `projection`). A scan of
//! one column fetches the skeleton and that column's part from each group;
//! a lookup of one row fetches the whole group in one read.
//!
//! A rebuilt page holds the same rows as the original, in the same order,
//! with the cells packed at the end of the page; it is not byte-identical
//! (free space is laid out differently), which SQLite does not care about.
//! Rows too big to fit on their page (which continue on overflow pages) are
//! kept exactly as they were, inside the skeleton.
//!
//! Layout, at some offset inside a segment object:
//!
//! ```text
//! head: [magic u8][version u8][pages u16][parts u16][page_size u32][reserve u8]
//!       parts x [stored_len u32][raw_len u32][crc32 u32][codec u8]
//!       skeleton (part 0, stored)
//! body: column 0 (part 1), column 1 (part 2), ...
//! ```
//!
//! The page map points each page at its group with the length of the head,
//! so the head is one exact read; it says where every part is.
//!
//! On a wide table a group holds few rows, so one column of one group is a
//! few KiB, and a scan of that column would make one small request per
//! group. Merging therefore lays neighbouring groups of a table out
//! together as a *run* (version 2 heads, see `lay_out_run`):
//!
//! ```text
//! head 0, head 1, ... head K-1   (each: directory with part offsets, skeleton)
//! column 0 of groups 0..K, column 1 of groups 0..K, ...
//! ```
//!
//! A scan of one column then reads the heads of the run in one request and
//! the column for the whole run in another, like a column chunk in Parquet.
//! Each group's parts are still compressed on their own, so a page is
//! rebuilt exactly as before; a row read fetches its group's parts (or the
//! rest of a small run in one read).

use crate::format::{FormatError, compress_with, decompress_to};
use crate::projection::{get_varint, put_varint};
use crc32fast::hash as crc32;

pub const MAGIC: u8 = 0xC7;
const VERSION: u8 = 1;
/// At most this many pages per group (the page map keeps the page's index
/// in the group in 8 bits).
pub const MAX_PAGES: usize = 256;
/// Groups are cut at about this many bytes of pages.
pub const TARGET_BYTES: usize = 1 << 20;
/// Groups laid out in a run (see `lay_out_run`).
const VERSION_RUN: u8 = 2;
const FIXED: usize = 11;
const PART: usize = 13;
/// Version 2 adds: head length (with padding), offset of the head in its
/// run, the run's length, and the length of its heads; parts carry their
/// offset.
const FIXED2: usize = 27;
const PART2: usize = 17;

type R<T> = Result<T, FormatError>;
fn corrupt<T>(s: impl Into<String>) -> R<T> {
    Err(FormatError::Corrupt(s.into()))
}

#[derive(Debug, Clone, Copy)]
pub struct Part {
    /// Offset from the start of the group.
    pub off: u32,
    pub stored: u32,
    pub raw: u32,
    pub crc: u32,
    pub codec: u8,
}

#[derive(Debug, Clone)]
pub struct Head {
    pub pages: u16,
    pub page_size: u32,
    pub reserve: u8,
    /// Part 0 is the skeleton; part 1 + j is column j.
    pub parts: Vec<Part>,
    /// Bytes of head, skeleton included.
    pub head_len: u32,
    /// From the head's start to the end of its last part.
    pub total_len: u32,
    /// For a group in a run: where it is in the run.
    pub run: Option<Run>,
}

/// A group's place in its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Run {
    /// Bytes from the run's start to this group's head.
    pub back: u32,
    /// The whole run's length.
    pub len: u32,
    /// Length of the run's heads, from its start: column parts follow.
    pub heads_len: u32,
}

impl Head {
    pub fn columns(&self) -> usize {
        self.parts.len() - 1
    }
}

fn serial_len(t: u64) -> usize {
    match t {
        0 | 8..=11 => 0,
        1..=4 => t as usize,
        5 => 6,
        6 | 7 => 8,
        t => ((t - 12) / 2) as usize,
    }
}

fn u16be(p: &[u8], i: usize) -> Option<usize> {
    Some(u16::from_be_bytes([*p.get(i)?, *p.get(i + 1)?]) as usize)
}

/// A cell of a table leaf page, split up.
enum Cell<'a> {
    /// Kept as stored (spills to overflow pages, or unusual).
    Raw(&'a [u8]),
    Rec { rowid: u64, fields: Vec<(u64, &'a [u8])> },
}

fn split_page(page: &[u8], usable: usize) -> Option<Vec<Cell<'_>>> {
    if page.first() != Some(&crate::projection::TABLE_LEAF) {
        return None;
    }
    let n = u16be(page, 3)?;
    let max_local = usable - 35;
    let min_local = (usable - 12) * 32 / 255 - 23;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let c = u16be(page, 8 + 2 * i)?;
        if c < 8 + 2 * n || c >= usable {
            return None;
        }
        let cell = &page[c..usable];
        let (size, a) = get_varint(cell)?;
        let (rowid, b) = get_varint(&cell[a..])?;
        let body = a + b;
        let size = size as usize;
        if size > max_local {
            let mut local = min_local + (size - min_local) % (usable - 4);
            if local > max_local {
                local = min_local;
            }
            out.push(Cell::Raw(cell.get(..body + local + 4)?));
            continue;
        }
        let payload = cell.get(body..body + size)?;
        let raw = Cell::Raw(cell.get(..body + size)?);
        let Some((hsize, h)) = get_varint(payload) else {
            out.push(raw);
            continue;
        };
        let hsize = hsize as usize;
        let mut fields = vec![];
        let (mut at, mut off, mut ok) = (h, hsize, hsize <= payload.len() && hsize >= h);
        while ok && at < hsize {
            let Some((t, k)) = get_varint(&payload[at..hsize]) else {
                ok = false;
                break;
            };
            at += k;
            let len = serial_len(t);
            if off + len > payload.len() {
                ok = false;
                break;
            }
            fields.push((t, &payload[off..off + len]));
            off += len;
        }
        // Rebuilding must give back exactly this record; if not, keep it.
        let rec = Cell::Rec { rowid, fields };
        if !ok || off != payload.len() || fields_of(&rec).is_empty() || record(fields_of(&rec), None).as_deref() != Some(payload) {
            out.push(raw);
        } else {
            out.push(rec);
        }
    }
    Some(out)
}

fn fields_of<'a, 'b>(c: &'b Cell<'a>) -> &'b [(u64, &'a [u8])] {
    match c {
        Cell::Rec { fields, .. } => fields,
        Cell::Raw(_) => &[],
    }
}

/// An SQLite record from `fields`. With `keep`, fields not kept become NULL
/// and trailing ones are dropped (at least one field stays).
fn record(fields: &[(u64, &[u8])], keep: Option<&[bool]>) -> Option<Vec<u8>> {
    let kept = |i: usize| keep.is_none_or(|k| k.get(i).copied().unwrap_or(false));
    let last = match keep {
        None => fields.len(),
        Some(_) => (0..fields.len()).rev().find(|&i| kept(i)).map_or(0, |i| i + 1).max(1).min(fields.len()),
    };
    let mut hdr = Vec::with_capacity(last + 2);
    let mut body_len = 0;
    for (i, (t, b)) in fields[..last].iter().enumerate() {
        if kept(i) {
            put_varint(&mut hdr, *t);
            body_len += b.len();
        } else {
            hdr.push(0);
        }
    }
    let mut k = 1;
    let mut size = Vec::new();
    loop {
        size.clear();
        put_varint(&mut size, (hdr.len() + k) as u64);
        if size.len() == k {
            break;
        }
        k = size.len();
    }
    let mut out = Vec::with_capacity(size.len() + hdr.len() + body_len);
    out.extend_from_slice(&size);
    out.extend_from_slice(&hdr);
    for (i, (_, b)) in fields[..last].iter().enumerate() {
        if kept(i) {
            out.extend_from_slice(b);
        }
    }
    Some(out)
}

/// One group's parts, compressed, before they are laid out.
pub struct Encoded {
    pub pages: u16,
    pub page_size: u32,
    pub reserve: u8,
    /// Part 0 is the skeleton; part 1 + j is column j.
    pub parts: Vec<EncPart>,
}

pub struct EncPart {
    pub raw: u32,
    pub crc: u32,
    pub codec: u8,
    pub stored: Vec<u8>,
}

impl Encoded {
    /// Stored bytes of its column parts.
    pub fn column_bytes(&self) -> usize {
        self.parts[1..].iter().map(|p| p.stored.len()).sum()
    }
    pub fn stored_bytes(&self) -> usize {
        self.parts.iter().map(|p| p.stored.len()).sum()
    }
}

/// Split leaf pages of one table (in tree order) into a group's parts and
/// compress them. `None` if a page is not a table leaf page (the caller
/// then stores pages one by one).
pub fn encode_parts(pages: &[(u32, &[u8])], usable: usize, level: i32) -> Option<Encoded> {
    if pages.is_empty() || pages.len() > MAX_PAGES {
        return None;
    }
    let page_size = pages[0].1.len();
    if usable > page_size || page_size - usable > 255 || pages.iter().any(|(p, b)| *p <= 1 || b.len() != page_size) {
        return None;
    }
    let mut skel = Vec::new();
    let mut cols: Vec<Vec<u8>> = vec![];
    for (pgno, page) in pages {
        let cells = split_page(page, usable)?;
        skel.extend_from_slice(&pgno.to_le_bytes());
        skel.extend_from_slice(&(cells.len() as u16).to_le_bytes());
        skel.extend_from_slice(&page[usable..]);
        for c in &cells {
            match c {
                Cell::Raw(b) => {
                    put_varint(&mut skel, 0);
                    put_varint(&mut skel, b.len() as u64);
                    skel.extend_from_slice(b);
                }
                Cell::Rec { rowid, fields } => {
                    put_varint(&mut skel, fields.len() as u64);
                    put_varint(&mut skel, *rowid);
                    if cols.len() < fields.len() {
                        cols.resize(fields.len(), vec![]);
                    }
                    for (j, (t, b)) in fields.iter().enumerate() {
                        put_varint(&mut cols[j], *t);
                        cols[j].extend_from_slice(b);
                    }
                }
            }
        }
    }
    let parts = std::iter::once(&skel)
        .chain(cols.iter())
        .map(|r| {
            let (codec, stored) = match compress_with(r, level) {
                Some(c) if c.len() < r.len() => (1, c),
                _ => (0, r.to_vec()),
            };
            EncPart { raw: r.len() as u32, crc: crc32(r), codec, stored }
        })
        .collect();
    Some(Encoded { pages: pages.len() as u16, page_size: page_size as u32, reserve: (page_size - usable) as u8, parts })
}

/// Encode leaf pages of one table (in tree order) as a group. Returns the
/// group's bytes and the length of its head, or `None` if a page is not a
/// table leaf page.
pub fn encode(pages: &[(u32, &[u8])], usable: usize, level: i32) -> Option<(Vec<u8>, u32)> {
    lay_out(&encode_parts(pages, usable, level)?)
}

/// A group on its own (version 1): head, then its parts in order.
pub fn lay_out(e: &Encoded) -> Option<(Vec<u8>, u32)> {
    let mut out = Vec::new();
    out.push(MAGIC);
    out.push(VERSION);
    out.extend_from_slice(&e.pages.to_le_bytes());
    out.extend_from_slice(&(e.parts.len() as u16).to_le_bytes());
    out.extend_from_slice(&e.page_size.to_le_bytes());
    out.push(e.reserve);
    for p in &e.parts {
        out.extend_from_slice(&(p.stored.len() as u32).to_le_bytes());
        out.extend_from_slice(&p.raw.to_le_bytes());
        out.extend_from_slice(&p.crc.to_le_bytes());
        out.push(p.codec);
    }
    for p in &e.parts {
        out.extend_from_slice(&p.stored);
    }
    let head_len = (FIXED + PART * e.parts.len() + e.parts[0].stored.len()) as u32;
    if head_len >= 1 << 24 {
        return None;
    }
    Some((out, head_len))
}

/// Several neighbouring groups of one table laid out as a run (version 2):
/// first every group's head, back to back, then column 0 of every group,
/// column 1 of every group, and so on. A scan of one column then reads it
/// for the whole run in one range read.
///
/// Returns the run's bytes and, for each group, where its head is in the
/// run and how many bytes are its own (head and parts).
pub fn lay_out_run(groups: &[Encoded]) -> Option<(Vec<u8>, Vec<(u32, u32)>)> {
    if groups.is_empty() {
        return None;
    }
    // Heads, each at least 256 bytes: keys of a group's pages are its
    // head's offset plus their index.
    let lens: Vec<usize> = groups.iter().map(|g| (FIXED2 + PART2 * g.parts.len() + g.parts[0].stored.len()).max(MAX_PAGES)).collect();
    let heads_len: usize = lens.iter().sum();
    let mut at = vec![0usize; groups.len()];
    for i in 1..groups.len() {
        at[i] = at[i - 1] + lens[i - 1];
    }
    // Where each column part goes.
    let columns = groups.iter().map(|g| g.parts.len() - 1).max().unwrap_or(0);
    let mut pos = heads_len;
    let mut part_at: Vec<Vec<usize>> = groups.iter().map(|g| vec![0; g.parts.len()]).collect();
    for j in 0..columns {
        for (i, g) in groups.iter().enumerate() {
            if let Some(p) = g.parts.get(1 + j) {
                part_at[i][1 + j] = pos;
                pos += p.stored.len();
            }
        }
    }
    let run_len = pos;
    if run_len >= u32::MAX as usize / 2 {
        return None;
    }
    let mut out = vec![0u8; run_len];
    let mut shares = vec![];
    for (i, g) in groups.iter().enumerate() {
        let h = at[i];
        part_at[i][0] = h + FIXED2 + PART2 * g.parts.len();
        let mut w = Vec::with_capacity(lens[i]);
        w.push(MAGIC);
        w.push(VERSION_RUN);
        w.extend_from_slice(&g.pages.to_le_bytes());
        w.extend_from_slice(&(g.parts.len() as u16).to_le_bytes());
        w.extend_from_slice(&g.page_size.to_le_bytes());
        w.push(g.reserve);
        w.extend_from_slice(&(lens[i] as u32).to_le_bytes());
        w.extend_from_slice(&(h as u32).to_le_bytes());
        w.extend_from_slice(&(run_len as u32).to_le_bytes());
        w.extend_from_slice(&(heads_len as u32).to_le_bytes());
        for (k, p) in g.parts.iter().enumerate() {
            w.extend_from_slice(&((part_at[i][k] - h) as u32).to_le_bytes());
            w.extend_from_slice(&(p.stored.len() as u32).to_le_bytes());
            w.extend_from_slice(&p.raw.to_le_bytes());
            w.extend_from_slice(&p.crc.to_le_bytes());
            w.push(p.codec);
        }
        w.extend_from_slice(&g.parts[0].stored);
        out[h..h + w.len()].copy_from_slice(&w);
        for (k, p) in g.parts.iter().enumerate().skip(1) {
            out[part_at[i][k]..part_at[i][k] + p.stored.len()].copy_from_slice(&p.stored);
        }
        shares.push((h as u32, (lens[i] + g.column_bytes()) as u32));
    }
    Some((out, shares))
}

/// Read the head at the start of `b` (at least the fixed part and the
/// directory; the skeleton need not be there).
pub fn parse_head(b: &[u8]) -> R<Head> {
    if b.len() < FIXED || b[0] != MAGIC || (b[1] != VERSION && b[1] != VERSION_RUN) {
        return corrupt("bad column group header");
    }
    let pages = u16::from_le_bytes([b[2], b[3]]);
    let n = u16::from_le_bytes([b[4], b[5]]) as usize;
    let page_size = u32::from_le_bytes(b[6..10].try_into().unwrap());
    let reserve = b[10];
    let u32at = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
    if b[1] == VERSION_RUN {
        if n == 0 || pages == 0 || b.len() < FIXED2 + PART2 * n {
            return corrupt("truncated column group header");
        }
        let (head_len, back, run_len, heads_len) = (u32at(11), u32at(15), u32at(19), u32at(23));
        if back >= heads_len || heads_len > run_len || head_len as u64 + back as u64 > heads_len as u64 {
            return corrupt("bad column run header");
        }
        // Parts must lie inside the run.
        let room = run_len - back;
        let mut parts = Vec::with_capacity(n);
        let mut total = head_len;
        for i in 0..n {
            let q = FIXED2 + PART2 * i;
            let p = Part { off: u32at(q), stored: u32at(q + 4), raw: u32at(q + 8), crc: u32at(q + 12), codec: b[q + 16] };
            let end = p.off.checked_add(p.stored).filter(|&e| e <= room).ok_or_else(|| FormatError::Corrupt("column part outside its run".into()))?;
            if i == 0 && (p.off as usize != FIXED2 + PART2 * n || end > head_len) {
                return corrupt("bad column run skeleton");
            }
            total = total.max(end);
            parts.push(p);
        }
        return Ok(Head { pages, page_size, reserve, parts, head_len, total_len: total, run: Some(Run { back, len: run_len, heads_len }) });
    }
    if n == 0 || pages == 0 || b.len() < FIXED + PART * n {
        return corrupt("truncated column group header");
    }
    let mut parts = Vec::with_capacity(n);
    let mut off = (FIXED + PART * n) as u32;
    for i in 0..n {
        let p = &b[FIXED + PART * i..FIXED + PART * (i + 1)];
        let stored = u32::from_le_bytes(p[0..4].try_into().unwrap());
        parts.push(Part { off, stored, raw: u32::from_le_bytes(p[4..8].try_into().unwrap()), crc: u32::from_le_bytes(p[8..12].try_into().unwrap()), codec: p[12] });
        off = off.checked_add(stored).ok_or_else(|| FormatError::Corrupt("column group too large".into()))?;
    }
    let head_len = parts[0].off + parts[0].stored;
    Ok(Head { pages, page_size, reserve, parts, head_len, total_len: off, run: None })
}

/// Where the group whose head starts `b` is in its run, from the head's
/// fixed part alone (`RUN_FIXED` bytes).
pub fn run_info(b: &[u8]) -> R<Run> {
    if b.len() < FIXED2 || b[0] != MAGIC || b[1] != VERSION_RUN {
        return corrupt("not a column run head");
    }
    let u32at = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
    let (back, len, heads_len) = (u32at(15), u32at(19), u32at(23));
    if back >= heads_len || heads_len > len {
        return corrupt("bad column run header");
    }
    Ok(Run { back, len, heads_len })
}

pub const RUN_FIXED: usize = FIXED2;

/// Decompress part `p` from its stored bytes, checking it.
pub fn decode_part(p: &Part, stored: &[u8]) -> R<Vec<u8>> {
    if stored.len() != p.stored as usize {
        return corrupt("column group part has the wrong length");
    }
    let raw = match p.codec {
        0 => stored.to_vec(),
        1 => decompress_to(stored, p.raw as usize).map_err(|e| FormatError::Corrupt(e.to_string()))?,
        c => return corrupt(format!("unknown codec {c}")),
    };
    if raw.len() != p.raw as usize || crc32(&raw) != p.crc {
        return corrupt("checksum mismatch in column group");
    }
    Ok(raw)
}

/// Where page `i` of a group starts in the skeleton and in each column
/// part (only for parts that are present).
#[derive(Debug, Clone)]
pub struct Start {
    pub pgno: u32,
    pub skel: usize,
    /// Where the page's first value is in each column part present, in
    /// column order (columns whose part is missing are skipped).
    pub cols: Vec<usize>,
}

/// The columns whose parts are in `cols`.
fn present(cols: &[Option<&[u8]>]) -> Vec<usize> {
    cols.iter().enumerate().filter(|(_, c)| c.is_some()).map(|(j, _)| j).collect()
}

fn bad() -> FormatError {
    FormatError::Corrupt("bad column group skeleton".into())
}

#[inline]
fn varint_at(b: &[u8], at: usize) -> R<(u64, usize)> {
    // Most values (serial types, small lengths) fit in one byte.
    match b.get(at) {
        Some(&x) if x < 0x80 => return Ok((x as u64, 1)),
        None => return Err(bad()),
        _ => {}
    }
    get_varint(&b[at..]).ok_or_else(bad)
}

/// Find where each page of the group starts, walking the skeleton and the
/// column parts present in `cols`.
pub fn index(head: &Head, skel: &[u8], cols: &[Option<&[u8]>]) -> R<Vec<Start>> {
    let present = present(cols);
    let parts: Vec<&[u8]> = present.iter().map(|&j| cols[j].unwrap()).collect();
    let mut pos = vec![0usize; present.len()];
    let mut at = 0usize;
    let mut out = Vec::with_capacity(head.pages as usize);
    for _ in 0..head.pages {
        let pgno = u32::from_le_bytes(skel.get(at..at + 4).ok_or_else(bad)?.try_into().unwrap());
        let n = u16::from_le_bytes(skel.get(at + 4..at + 6).ok_or_else(bad)?.try_into().unwrap()) as usize;
        out.push(Start { pgno, skel: at, cols: pos.clone() });
        at += 6 + head.reserve as usize;
        for _ in 0..n {
            let (tag, k) = varint_at(skel, at)?;
            at += k;
            if tag == 0 {
                let (len, k) = varint_at(skel, at)?;
                at += k + len as usize;
                continue;
            }
            let (_, k) = varint_at(skel, at)?;
            at += k;
            for (i, &j) in present.iter().enumerate() {
                if j as u64 >= tag {
                    break;
                }
                let (t, k) = varint_at(parts[i], pos[i])?;
                pos[i] += k + serial_len(t);
            }
        }
    }
    Ok(out)
}

/// Rebuild one page of a group from where it starts (see `index`). Column
/// `j` must be in `cols` unless `keep` says it is not needed; without
/// `keep` the page is whole.
pub fn build_page(head: &Head, skel: &[u8], cols: &[Option<&[u8]>], keep: Option<&[bool]>, st: &Start) -> R<Vec<u8>> {
    let page_size = head.page_size as usize;
    let usable = page_size - head.reserve as usize;
    let need = |j: usize| keep.is_none_or(|k| k.get(j).copied().unwrap_or(false));
    let present = present(cols);
    let parts: Vec<&[u8]> = present.iter().map(|&j| cols[j].unwrap()).collect();
    if st.cols.len() != present.len() {
        return Err(bad());
    }
    // Column -> its index among the parts present.
    let mut slot_of = vec![usize::MAX; cols.len()];
    for (i, &j) in present.iter().enumerate() {
        slot_of[j] = i;
    }
    // For a record of `t` columns, how many it keeps: through the last one
    // needed among them, if only some are.
    let last_below: Option<Vec<usize>> = keep.map(|_| {
        let mut v = vec![0usize; cols.len() + 1];
        for t in 1..v.len() {
            v[t] = if need(t - 1) { t } else { v[t - 1] };
        }
        v
    });
    let mut pos = st.cols.clone();
    let mut at = st.skel;
    let n = u16::from_le_bytes(skel.get(at + 4..at + 6).ok_or_else(bad)?.try_into().unwrap()) as usize;
    let tail = skel.get(at + 6..at + 6 + head.reserve as usize).ok_or_else(bad)?;
    at += 6 + head.reserve as usize;
    let mut page = vec![0u8; page_size];
    page[usable..].copy_from_slice(tail);
    page[0] = crate::projection::TABLE_LEAF;
    page[3..5].copy_from_slice(&(n as u16).to_be_bytes());
    let mut top = usable;
    let ptrs_end = 8 + 2 * n;
    let mut cell = Vec::new();
    let mut vals: Vec<(u64, &[u8])> = vec![(0, &[]); present.len()];
    let mut hdr = Vec::new();
    let mut size = Vec::new();
    for i in 0..n {
        let (tag, k) = varint_at(skel, at)?;
        at += k;
        cell.clear();
        if tag == 0 {
            let (len, k) = varint_at(skel, at)?;
            at += k;
            cell.extend_from_slice(skel.get(at..at + len as usize).ok_or_else(bad)?);
            at += len as usize;
        } else {
            let (rowid, k) = varint_at(skel, at)?;
            at += k;
            let tag = tag as usize;
            // This record's values in the parts present.
            for (x, &j) in present.iter().enumerate() {
                if j >= tag {
                    break;
                }
                let c = parts[x];
                let (t, k) = varint_at(c, pos[x])?;
                let len = serial_len(t);
                vals[x] = (t, c.get(pos[x] + k..pos[x] + k + len).ok_or_else(bad)?);
                pos[x] += k + len;
            }
            // Its record: needed columns, NULL for others, and none past
            // the last needed one (but never no column at all).
            let last = match &last_below {
                None => tag,
                Some(v) => v.get(tag).copied().unwrap_or_else(|| *v.last().unwrap()).max(1).min(tag),
            };
            hdr.clear();
            let mut body_len = 0;
            for j in 0..last {
                if need(j) {
                    let x = slot_of.get(j).copied().filter(|&x| x != usize::MAX).ok_or_else(|| FormatError::Corrupt(format!("column {j} of a group is needed but missing")))?;
                    put_varint(&mut hdr, vals[x].0);
                    body_len += vals[x].1.len();
                } else {
                    hdr.push(0);
                }
            }
            let mut k = 1;
            loop {
                size.clear();
                put_varint(&mut size, (hdr.len() + k) as u64);
                if size.len() == k {
                    break;
                }
                k = size.len();
            }
            put_varint(&mut cell, (size.len() + hdr.len() + body_len) as u64);
            put_varint(&mut cell, rowid);
            cell.extend_from_slice(&size);
            cell.extend_from_slice(&hdr);
            for j in 0..last {
                if need(j) {
                    cell.extend_from_slice(vals[slot_of[j]].1);
                }
            }
            while cell.len() < 4 {
                cell.push(0);
            }
        }
        if top < ptrs_end + cell.len() {
            return Err(bad());
        }
        top -= cell.len();
        page[top..top + cell.len()].copy_from_slice(&cell);
        page[8 + 2 * i..10 + 2 * i].copy_from_slice(&(top as u16).to_be_bytes());
    }
    page[5..7].copy_from_slice(&((top & 0xffff) as u16).to_be_bytes());
    Ok(page)
}

/// Rebuild every page of a group. `cols[j]` is column j's decoded part, or
/// `None` if not fetched; then `keep` must say the column is not needed
/// (`keep[j]` false). Without `keep`, all columns are needed and the pages
/// are whole. Returns (page number, page) in the group's order.
pub fn build(head: &Head, skel: &[u8], cols: &[Option<&[u8]>], keep: Option<&[bool]>) -> R<Vec<(u32, Vec<u8>)>> {
    index(head, skel, cols)?.iter().map(|st| Ok((st.pgno, build_page(head, skel, cols, keep, st)?))).collect()
}

/// Decode a whole group held in `b` (from its first byte). Every page whole.
pub fn decode_all(b: &[u8]) -> R<Vec<(u32, Vec<u8>)>> {
    decode_at(b, 0)
}

/// Decode the group whose head is at `h` in `b`; its parts are at their
/// offsets from `h`.
pub fn decode_at(b: &[u8], h: usize) -> R<Vec<(u32, Vec<u8>)>> {
    let head = parse_head(b.get(h..).unwrap_or(&[]))?;
    if head.run.is_some_and(|r| r.back as usize != h) {
        return corrupt("column group not where its run says");
    }
    if b.len() < h + head.total_len as usize {
        return corrupt("truncated column group");
    }
    let part = |p: &Part| decode_part(p, &b[h + p.off as usize..h + (p.off + p.stored) as usize]);
    let skel = part(&head.parts[0])?;
    let cols: Vec<Vec<u8>> = head.parts[1..].iter().map(part).collect::<R<_>>()?;
    let refs: Vec<Option<&[u8]>> = cols.iter().map(|c| Some(c.as_slice())).collect();
    build(&head, &skel, &refs, None)
}

/// Decode every group of the run held in `b` (from the run's first byte).
/// Returns, for each group, its head's offset in the run and its pages.
pub fn decode_run(b: &[u8]) -> R<Vec<(u32, Vec<(u32, Vec<u8>)>)>> {
    let first = parse_head(b)?;
    let Some(run) = first.run else { return corrupt("not a column run") };
    if run.back != 0 || b.len() < run.len as usize {
        return corrupt("truncated column run");
    }
    let mut out = vec![];
    let mut h = 0usize;
    while h < run.heads_len as usize {
        let head = parse_head(&b[h..])?;
        if head.run.map(|r| (r.back as usize, r.len, r.heads_len)) != Some((h, run.len, run.heads_len)) {
            return corrupt("column run heads disagree");
        }
        out.push((h as u32, decode_at(b, h)?));
        h += head.head_len as usize;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let f: Vec<(u64, &[u8])> = vec![(1, &[5]), (0, &[]), (13, &[b'x']), (9, &[])];
        let r = record(&f, None).unwrap();
        assert_eq!(r, vec![5, 1, 0, 13, 9, 5, b'x']);
        let p = record(&f, Some(&[false, false, true])).unwrap();
        assert_eq!(p, vec![4, 0, 0, 13, b'x']);
        let none = record(&f, Some(&[false])).unwrap();
        assert_eq!(none, vec![2, 0]);
    }
}
