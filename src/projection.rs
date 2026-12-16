//! Projected pages: table pages with only the columns a statement reads.
//!
//! A table in SQLite is a tree of pages; its rows sit in the bottom
//! ("leaf") pages, each row one record: a short header listing each
//! column's type and length, then the column values back to back. A query
//! that reads two columns of a 200-column table still has SQLite read
//! whole pages, so all 200 columns have to be fetched.
//!
//! A projected page is a valid leaf page whose records keep the columns
//! the running statement reads and have every other column set to NULL
//! (which takes no bytes); trailing unread columns are dropped from the
//! record altogether, which SQLite also allows. SQLite reads such a page
//! like any other, and since the statement never looks at the other
//! columns, its results are the same.
//!
//! SQLite is handed projected pages only through `xFetch`, its interface
//! for memory-mapped files. Pages obtained that way never enter SQLite's
//! own page cache, so a projected page cannot be seen by a later statement
//! that reads more columns: each statement gets its pages afresh. When a
//! projected page would not be safe, the VFS returns no page from `xFetch`
//! and SQLite falls back to an ordinary, whole-page read. The rules for
//! when it is safe are in `cloudvfs` (`MainFile::fetch`) and `hints`.
//!
//! This module only rewrites pages.

use std::collections::HashMap;

/// The columns one statement reads, per table, by the page number of the
/// table's root. Columns are numbered as stored in the record (generated
/// VIRTUAL columns are not stored; tables with them are never projected).
#[derive(Debug, Default)]
pub struct Projection {
    /// The schema cookie the plan was made under.
    pub cookie: u32,
    /// Root page -> for each stored column, whether it is read.
    pub tables: HashMap<u32, std::sync::Arc<[bool]>>,
}

/// Page type bytes.
pub const TABLE_INTERIOR: u8 = 0x05;
pub const TABLE_LEAF: u8 = 0x0d;

/// Read an SQLite variable-length integer at `p`. Returns the value and its
/// length in bytes.
#[inline]
pub fn get_varint(p: &[u8]) -> Option<(u64, usize)> {
    let mut v: u64 = 0;
    for i in 0..9 {
        let b = *p.get(i)?;
        if i == 8 {
            return Some(((v << 8) | b as u64, 9));
        }
        v = (v << 7) | (b & 0x7f) as u64;
        if b & 0x80 == 0 {
            return Some((v, i + 1));
        }
    }
    None
}

#[inline]
pub fn put_varint(out: &mut Vec<u8>, v: u64) {
    if v < 0x80 {
        out.push(v as u8);
        return;
    }
    if v > 0x00ff_ffff_ffff_ffff {
        let mut b = [0u8; 9];
        b[8] = v as u8;
        let mut x = v >> 8;
        for i in (0..8).rev() {
            b[i] = (x as u8 & 0x7f) | 0x80;
            x >>= 7;
        }
        out.extend_from_slice(&b);
        return;
    }
    let mut b = [0u8; 9];
    let mut n = 0;
    let mut x = v;
    loop {
        b[n] = (x as u8 & 0x7f) | 0x80;
        n += 1;
        x >>= 7;
        if x == 0 {
            break;
        }
    }
    b[0] &= 0x7f;
    b[..n].reverse();
    out.extend_from_slice(&b[..n]);
}

/// Length in bytes of a value of serial type `t`.
fn serial_len(t: u64) -> u64 {
    match t {
        0 | 8 | 9 | 10 | 11 => 0,
        1..=4 => t,
        5 => 6,
        6 | 7 => 8,
        t => (t - 12) / 2,
    }
}

fn get_u16(p: &[u8], at: usize) -> Option<usize> {
    Some(u16::from_be_bytes([*p.get(at)?, *p.get(at + 1)?]) as usize)
}

/// The largest payload a table leaf cell keeps on its page (SQLite's
/// `maxLocal` for intkey leaves): larger ones spill to overflow pages.
fn max_local(usable: usize) -> usize {
    usable - 35
}

/// The children of a table interior page (not page 1), or `None` if the
/// page is not one.
pub fn interior_children(page: &[u8]) -> Option<Vec<u32>> {
    if page.first() != Some(&TABLE_INTERIOR) {
        return None;
    }
    let n = get_u16(page, 3)?;
    let mut out = Vec::with_capacity(n + 1);
    for i in 0..n {
        let c = get_u16(page, 12 + 2 * i)?;
        let b = page.get(c..c + 4)?;
        out.push(u32::from_be_bytes([b[0], b[1], b[2], b[3]]));
    }
    let r = page.get(8..12)?;
    out.push(u32::from_be_bytes([r[0], r[1], r[2], r[3]]));
    Some(out)
}

/// Rewrite a table leaf page (not page 1) so that its records keep only the
/// columns marked in `keep`; columns past the end of `keep` are dropped.
/// `usable` is the page size less the reserved bytes at its end. Returns
/// `None` for any page that is not a well-formed table leaf, and cells that
/// spill to overflow pages are kept whole.
pub fn project_leaf(page: &[u8], usable: usize, keep: &[bool]) -> Option<Vec<u8>> {
    if page.first() != Some(&TABLE_LEAF) || usable > page.len() || usable < 480 {
        return None;
    }
    let n = get_u16(page, 3)?;
    let ptrs_end = 8 + 2 * n;
    if ptrs_end > usable {
        return None;
    }
    let max_local = max_local(usable);
    let mut cells: Vec<Vec<u8>> = Vec::with_capacity(n);
    let mut rec = Vec::new();
    let mut hdr = Vec::new();
    for i in 0..n {
        let c = get_u16(page, 8 + 2 * i)?;
        if c < ptrs_end || c >= usable {
            return None;
        }
        let cell = &page[c..usable];
        let (size, a) = get_varint(cell)?;
        let (rowid, b) = get_varint(&cell[a..])?;
        let body = a + b;
        if size as usize > max_local {
            // Spills to overflow pages: keep the cell exactly as it is.
            let min_local = (usable - 12) * 32 / 255 - 23;
            let mut local = min_local + (size as usize - min_local) % (usable - 4);
            if local > max_local {
                local = min_local;
            }
            cells.push(cell.get(..body + local + 4)?.to_vec());
            continue;
        }
        let payload = cell.get(body..body + size as usize)?;
        let (hsize, h) = get_varint(payload)?;
        let hsize = hsize as usize;
        if hsize > payload.len() || hsize < h {
            return None;
        }
        // Walk the header: column i has serial type t_i, body at off_i.
        let mut types = Vec::new();
        let (mut at, mut off) = (h, hsize);
        while at < hsize {
            let (t, k) = get_varint(&payload[at..hsize])?;
            at += k;
            let len = serial_len(t) as usize;
            if off + len > payload.len() {
                return None;
            }
            types.push((t, off, len));
            off += len;
        }
        let last = types.iter().enumerate().rposition(|(i, _)| keep.get(i).copied().unwrap_or(false)).map_or(0, |i| i + 1)
            // SQLite cannot read a record with no columns at all.
            .max(1)
            .min(types.len());
        hdr.clear();
        rec.clear();
        for (i, &(t, o, len)) in types[..last].iter().enumerate() {
            if keep[i] {
                put_varint(&mut hdr, t);
                rec.extend_from_slice(&payload[o..o + len]);
            } else {
                hdr.push(0);
            }
        }
        // The header's size counts its own varint.
        let mut tmp = Vec::new();
        let mut k = 1;
        loop {
            tmp.clear();
            put_varint(&mut tmp, (hdr.len() + k) as u64);
            if tmp.len() == k {
                break;
            }
            k = tmp.len();
        }
        let mut out = Vec::with_capacity(18 + tmp.len() + hdr.len() + rec.len());
        put_varint(&mut out, (tmp.len() + hdr.len() + rec.len()) as u64);
        put_varint(&mut out, rowid);
        out.extend_from_slice(&tmp);
        out.extend_from_slice(&hdr);
        out.extend_from_slice(&rec);
        // SQLite never makes a cell shorter than 4 bytes.
        while out.len() < 4 {
            out.push(0);
        }
        cells.push(out);
    }
    // Lay the cells out from the end of the usable area, in order.
    let mut p = vec![0u8; page.len()];
    p[usable..].copy_from_slice(&page[usable..]);
    p[0] = TABLE_LEAF;
    p[3..5].copy_from_slice(&(n as u16).to_be_bytes());
    let mut top = usable;
    for (i, c) in cells.iter().enumerate() {
        if top < ptrs_end + c.len() {
            return None;
        }
        top -= c.len();
        p[top..top + c.len()].copy_from_slice(c);
        p[8 + 2 * i..10 + 2 * i].copy_from_slice(&(top as u16).to_be_bytes());
    }
    // Content start of 65536 is written as 0.
    p[5..7].copy_from_slice(&((top & 0xffff) as u16).to_be_bytes());
    Some(p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_round_trip() {
        for v in [0u64, 1, 127, 128, 240, 16383, 16384, 1 << 35, 0x00ff_ffff_ffff_ffff, 0x0100_0000_0000_0000, u64::MAX] {
            let mut b = Vec::new();
            put_varint(&mut b, v);
            assert_eq!(get_varint(&b), Some((v, b.len())), "{v}");
        }
    }
}
