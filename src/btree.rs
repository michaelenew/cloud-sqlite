//! Just enough of SQLite's file format to find b-tree roots and walk the
//! upper (interior) levels of each tree. Used to warm the cache so a cold
//! lookup costs one round trip instead of one per tree level.
//! Format reference: https://www.sqlite.org/fileformat2.html

pub const INTERIOR_INDEX: u8 = 0x02;
pub const INTERIOR_TABLE: u8 = 0x05;
pub const LEAF_INDEX: u8 = 0x0a;
pub const LEAF_TABLE: u8 = 0x0d;

fn hdr(pgno: u32) -> usize {
    if pgno == 1 { 100 } else { 0 }
}

pub fn page_type(pgno: u32, p: &[u8]) -> u8 {
    p.get(hdr(pgno)).copied().unwrap_or(0)
}

pub fn is_interior(pgno: u32, p: &[u8]) -> bool {
    matches!(page_type(pgno, p), INTERIOR_INDEX | INTERIOR_TABLE)
}

fn u16be(p: &[u8], i: usize) -> Option<usize> {
    Some(u16::from_be_bytes([*p.get(i)?, *p.get(i + 1)?]) as usize)
}

fn u32be(p: &[u8], i: usize) -> Option<u32> {
    Some(u32::from_be_bytes(p.get(i..i + 4)?.try_into().ok()?))
}

/// SQLite variable-length integer. Returns (value, bytes used).
pub fn varint(b: &[u8]) -> Option<(u64, usize)> {
    let mut v: u64 = 0;
    for i in 0..9 {
        let x = *b.get(i)?;
        if i == 8 {
            return Some(((v << 8) | x as u64, 9));
        }
        v = (v << 7) | (x & 0x7f) as u64;
        if x & 0x80 == 0 {
            return Some((v, i + 1));
        }
    }
    None
}

fn cells(pgno: u32, p: &[u8]) -> Option<Vec<usize>> {
    let h = hdr(pgno);
    let n = u16be(p, h + 3)?;
    let ptrs = h + if is_interior(pgno, p) { 12 } else { 8 };
    (0..n).map(|i| u16be(p, ptrs + 2 * i)).collect()
}

/// Child page numbers of an interior page, left to right.
pub fn children(pgno: u32, p: &[u8]) -> Option<Vec<u32>> {
    if !is_interior(pgno, p) {
        return None;
    }
    let mut out: Vec<u32> = cells(pgno, p)?.into_iter().map(|c| u32be(p, c)).collect::<Option<_>>()?;
    out.push(u32be(p, hdr(pgno) + 8)?);
    Some(out)
}

/// The locally stored part of each record on a table leaf page.
fn table_leaf_payloads(pgno: u32, p: &[u8], usable: usize) -> Option<Vec<&[u8]>> {
    if page_type(pgno, p) != LEAF_TABLE {
        return None;
    }
    let mut out = vec![];
    for c in cells(pgno, p)? {
        let (size, a) = varint(p.get(c..)?)?;
        let (_rowid, b) = varint(p.get(c + a..)?)?;
        let size = size as usize;
        let x = usable - 35;
        let local = if size <= x {
            size
        } else {
            let m = ((usable - 12) * 32 / 255) - 23;
            let k = m + (size - m) % (usable - 4);
            if k <= x { k } else { m }
        };
        out.push(p.get(c + a + b..c + a + b + local)?);
    }
    Some(out)
}

/// Integer value of column `col` of a record, if it is stored locally.
fn record_int(rec: &[u8], col: usize) -> Option<i64> {
    let (hlen, mut i) = varint(rec)?;
    let mut body = hlen as usize;
    for k in 0..=col {
        if i >= hlen as usize {
            return None;
        }
        let (t, n) = varint(rec.get(i..)?)?;
        i += n;
        let size = match t {
            0 | 8 | 9 => 0,
            1..=4 => t as usize,
            5 => 6,
            6 | 7 => 8,
            t if t >= 12 => ((t - 12) / 2) as usize,
            _ => return None,
        };
        if k == col {
            return match t {
                8 => Some(0),
                9 => Some(1),
                1..=6 => {
                    let b = rec.get(body..body + size)?;
                    let mut v: i64 = if b[0] & 0x80 != 0 { -1 } else { 0 };
                    for x in b {
                        v = (v << 8) | *x as i64;
                    }
                    Some(v)
                }
                _ => None,
            };
        }
        body += size;
    }
    None
}

/// Root pages listed in an `sqlite_schema` leaf page (column 3, "rootpage").
pub fn schema_roots(pgno: u32, p: &[u8], usable: usize) -> Vec<u32> {
    table_leaf_payloads(pgno, p, usable)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|rec| record_int(rec, 3))
        .filter(|r| *r > 0)
        .map(|r| r as u32)
        .collect()
}

/// Usable bytes per page, from the database header on page 1.
pub fn usable_size(page1: &[u8]) -> usize {
    let ps = match u16be(page1, 16) {
        Some(1) => 65536,
        Some(n) => n,
        None => page1.len(),
    };
    ps - page1.get(20).copied().unwrap_or(0) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints() {
        assert_eq!(varint(&[0x05]), Some((5, 1)));
        assert_eq!(varint(&[0x81, 0x00]), Some((128, 2)));
        assert_eq!(varint(&[0xff; 9]), Some((u64::MAX, 9)));
    }
}
