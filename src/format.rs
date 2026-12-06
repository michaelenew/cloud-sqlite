//! The on-bucket format. Every object is immutable once written.
//!
//! ```text
//! {db}/log/{version:020}           one per commit (created only-if-absent)
//! {db}/ckpt/{version:020}-{id:016x} full page map for a version (root)
//! {db}/leaf/{id:016x}              packed manifest leaves, range-read
//! {db}/seg/{id:016x}               page data uploaded before its commit
//! {db}/latest                      best-effort hint: newest version number
//! ```
//!
//! A database state ("version") is: a checkpoint root, plus the log entries
//! after it. A log entry holds that commit's page-map changes in a header,
//! followed by the bytes of the pages it carries inline.

use crc32fast::hash as crc32;

pub const FORMAT_VERSION: u32 = 1;
const LOG_MAGIC: &[u8; 8] = b"CSQLLOG1";
const CKPT_MAGIC: &[u8; 8] = b"CSQLCKP1";
const BLOB_MAGIC: u8 = 0xB1;
pub const BLOB_HEADER: usize = 18;

#[derive(Debug, thiserror::Error)]
pub enum FormatError {
    #[error("corrupt object: {0}")]
    Corrupt(String),
}
type R<T> = Result<T, FormatError>;
fn corrupt<T>(s: impl Into<String>) -> R<T> {
    Err(FormatError::Corrupt(s.into()))
}

/// Which object a page lives in. Top 4 bits: kind; low 60 bits: number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjRef(pub u64);

const KIND_SHIFT: u32 = 60;
const NUM_MASK: u64 = (1 << KIND_SHIFT) - 1;

impl ObjRef {
    /// "An all-zero page": no object at all.
    pub const ZERO: ObjRef = ObjRef(0);
    /// Inside a log entry: "the object this entry is in".
    pub const SELF_: ObjRef = ObjRef(u64::MAX);
    pub fn log(v: u64) -> ObjRef {
        ObjRef((1 << KIND_SHIFT) | (v & NUM_MASK))
    }
    pub fn seg(id: u64) -> ObjRef {
        ObjRef((2 << KIND_SHIFT) | (id & NUM_MASK))
    }
    pub fn leaf(id: u64) -> ObjRef {
        ObjRef((3 << KIND_SHIFT) | (id & NUM_MASK))
    }
    /// A column group inside `seg/{id}` (see `colgroup`): pages located in
    /// it carry their index in the group.
    pub fn group(id: u64) -> ObjRef {
        ObjRef((4 << KIND_SHIFT) | (id & NUM_MASK))
    }
    /// Cache key space for the parts of column groups in `seg/{id}`.
    pub fn group_part(id: u64) -> ObjRef {
        ObjRef((5 << KIND_SHIFT) | (id & NUM_MASK))
    }
    /// A column group inside a run of groups in `seg/{id}` (see
    /// `colgroup::lay_out_run`): its parts are not next to its head.
    pub fn run(id: u64) -> ObjRef {
        ObjRef((6 << KIND_SHIFT) | (id & NUM_MASK))
    }
    /// A column group, on its own or in a run.
    pub fn is_group(self) -> bool {
        matches!(self.kind(), 4 | 6)
    }
    pub fn is_run(self) -> bool {
        self.kind() == 6
    }
    pub fn kind(self) -> u64 {
        self.0 >> KIND_SHIFT
    }
    pub fn num(self) -> u64 {
        self.0 & NUM_MASK
    }
    /// Object key relative to the database prefix.
    pub fn key(self) -> String {
        match self.kind() {
            1 => log_key(self.num()),
            2 | 4 | 5 | 6 => format!("seg/{:016x}", self.num()),
            3 => format!("leaf/{:016x}", self.num()),
            _ => panic!("ObjRef {:#x} has no object", self.0),
        }
    }
}

pub fn new_id() -> u64 {
    rand::random::<u64>() & NUM_MASK
}

pub fn log_key(v: u64) -> String {
    format!("log/{v:020}")
}

pub fn ckpt_key(r: CkptRef) -> String {
    format!("ckpt/{:020}-{:016x}", r.version, r.id)
}

/// Runs start and end at multiples of this many bytes in their object.
pub const RUN_UNIT: u32 = 1024;

/// Where one page's bytes are: `len` bytes at `off` inside `obj`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Loc {
    pub obj: ObjRef,
    pub off: u32,
    pub len: u32,
}

impl Loc {
    pub const ZERO: Loc = Loc { obj: ObjRef::ZERO, off: 0, len: 0 };
    /// Page `slot` of the column group of `bytes` bytes at `off` in
    /// `seg/{id}`.
    pub fn in_group(id: u64, off: u32, bytes: u32, slot: u8) -> Loc {
        assert!(bytes < 1 << 24);
        Loc { obj: ObjRef::group(id), off, len: ((slot as u32) << 24) | bytes }
    }
    /// Page `slot` of the group whose head is at `off` in a run in
    /// `seg/{id}`. The run starts at `start` (a multiple of `RUN_UNIT`) and
    /// takes `len` bytes (also a multiple, padding included); both are kept
    /// in units of `RUN_UNIT`, so a run is under 4 MiB.
    pub fn in_run(id: u64, off: u32, start: u32, len: u32, slot: u8) -> Loc {
        assert!(start % RUN_UNIT == 0 && len % RUN_UNIT == 0 && off >= start && off < start + len);
        let back = (off - start).div_ceil(RUN_UNIT);
        assert!(back < 1 << 12 && len / RUN_UNIT < 1 << 12);
        Loc { obj: ObjRef::run(id), off, len: ((slot as u32) << 24) | (back << 12) | (len / RUN_UNIT) }
    }
    /// Bytes of the object this page's range covers: for a page in a
    /// column group, the whole group; in a run, the whole run.
    pub fn span(&self) -> u32 {
        match self.obj.kind() {
            4 => self.len & 0x00ff_ffff,
            6 => (self.len & 0xfff) * RUN_UNIT,
            _ => self.len,
        }
    }
    /// For a page in a run: where the run starts.
    pub fn run_start(&self) -> u32 {
        // `off` less the stored distance (rounded up) is at most RUN_UNIT - 1
        // bytes before the start, which is a multiple of RUN_UNIT.
        let back = (((self.len >> 12) & 0xfff) * RUN_UNIT) as u64;
        ((self.off as u64 + RUN_UNIT as u64 - 1 - back) / RUN_UNIT as u64 * RUN_UNIT as u64) as u32
    }
    /// For a page in a run: bytes from its group's head to the end of the
    /// run, where all the group's parts are.
    pub fn tail(&self) -> u32 {
        if self.obj.is_run() { self.run_start() + self.span() - self.off } else { self.span() }
    }
    /// Index of the page in its column group (0 if not in one).
    pub fn slot(&self) -> u8 {
        if self.obj.is_group() { (self.len >> 24) as u8 } else { 0 }
    }
    pub fn is_zero(&self) -> bool {
        self.obj == ObjRef::ZERO
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct CkptRef {
    pub version: u64,
    pub id: u64,
}

impl CkptRef {
    pub const NONE: CkptRef = CkptRef { version: 0, id: 0 };
    pub fn is_none(&self) -> bool {
        self.version == 0 && self.id == 0
    }
}

// ---------------------------------------------------------------------------
// Little-endian helpers
// ---------------------------------------------------------------------------

struct Rd<'a> {
    b: &'a [u8],
    p: usize,
}
impl<'a> Rd<'a> {
    fn new(b: &'a [u8]) -> Self {
        Rd { b, p: 0 }
    }
    fn take(&mut self, n: usize) -> R<&'a [u8]> {
        if self.p + n > self.b.len() {
            return corrupt("truncated");
        }
        let s = &self.b[self.p..self.p + n];
        self.p += n;
        Ok(s)
    }
    fn u32(&mut self) -> R<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> R<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn u128(&mut self) -> R<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn loc(&mut self) -> R<Loc> {
        Ok(Loc { obj: ObjRef(self.u64()?), off: self.u32()?, len: self.u32()? })
    }
}

fn put_loc(v: &mut Vec<u8>, l: &Loc) {
    v.extend_from_slice(&l.obj.0.to_le_bytes());
    v.extend_from_slice(&l.off.to_le_bytes());
    v.extend_from_slice(&l.len.to_le_bytes());
}

// ---------------------------------------------------------------------------
// Page blobs
// ---------------------------------------------------------------------------
//
// [magic u8][codec u8][pgno u32][raw_len u32][stored_len u32][crc32 u32][payload]
// The crc covers the uncompressed page, so it also checks decompression.

thread_local! {
    // Creating a zstd context costs more than compressing one page: reuse.
    static COMP: std::cell::RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { std::cell::RefCell::new(None) };
    static DECOMP: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { std::cell::RefCell::new(None) };
}

fn compress(page: &[u8], level: i32) -> Option<Vec<u8>> {
    COMP.with(|c| {
        let mut c = c.borrow_mut();
        if c.as_ref().is_none_or(|(l, _)| *l != level) {
            *c = Some((level, zstd::bulk::Compressor::new(level).ok()?));
        }
        c.as_mut().unwrap().1.compress(page).ok()
    })
}

pub(crate) fn compress_with(b: &[u8], level: i32) -> Option<Vec<u8>> {
    if level > 0 { compress(b, level) } else { None }
}

pub(crate) fn decompress_to(b: &[u8], cap: usize) -> std::io::Result<Vec<u8>> {
    decompress(b, cap)
}

fn decompress(b: &[u8], cap: usize) -> std::io::Result<Vec<u8>> {
    DECOMP.with(|d| {
        let mut d = d.borrow_mut();
        if d.is_none() {
            *d = Some(zstd::bulk::Decompressor::new()?);
        }
        d.as_mut().unwrap().decompress(b, cap)
    })
}

pub fn encode_page(pgno: u32, page: &[u8], level: i32, out: &mut Vec<u8>) {
    let crc = crc32(page);
    let compressed = if level > 0 { compress(page, level) } else { None };
    let (codec, payload): (u8, &[u8]) = match &compressed {
        Some(c) if c.len() + 64 < page.len() => (1, c),
        _ => (0, page),
    };
    out.push(BLOB_MAGIC);
    out.push(codec);
    out.extend_from_slice(&pgno.to_le_bytes());
    out.extend_from_slice(&(page.len() as u32).to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
}

/// Decode the blob at the start of `b`. Returns (pgno, page, bytes consumed).
pub fn decode_page(b: &[u8]) -> R<(u32, Vec<u8>, usize)> {
    if b.len() < BLOB_HEADER || b[0] != BLOB_MAGIC {
        return corrupt("bad page blob header");
    }
    let mut r = Rd::new(&b[2..]);
    let pgno = r.u32()?;
    let raw_len = r.u32()? as usize;
    let stored = r.u32()? as usize;
    let crc = r.u32()?;
    let total = BLOB_HEADER + stored;
    if b.len() < total {
        return corrupt("truncated page blob");
    }
    let payload = &b[BLOB_HEADER..total];
    let page = match b[1] {
        0 => payload.to_vec(),
        1 => decompress(payload, raw_len).map_err(|e| FormatError::Corrupt(e.to_string()))?,
        c => return corrupt(format!("unknown codec {c}")),
    };
    if page.len() != raw_len || crc32(&page) != crc {
        return corrupt(format!("checksum mismatch in page {pgno}"));
    }
    Ok((pgno, page, total))
}

/// Length of the blob starting at `b`, if its header is complete.
pub fn blob_len(b: &[u8]) -> Option<usize> {
    if b.len() < BLOB_HEADER || b[0] != BLOB_MAGIC {
        return None;
    }
    Some(BLOB_HEADER + u32::from_le_bytes(b[10..14].try_into().unwrap()) as usize)
}

// ---------------------------------------------------------------------------
// Log entries
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct LogHeader {
    pub version: u64,
    /// Random id of the transaction that wrote this entry. Lets a writer whose
    /// put timed out find out whether it was in fact the one that succeeded.
    pub txn_id: u128,
    pub page_size: u32,
    pub db_pages: u32,
    /// Checkpoint readers should start from to rebuild this version.
    pub ckpt: CkptRef,
    pub timestamp_ms: u64,
    /// Page-map changes. `ObjRef::SELF_` means "inside this object".
    pub delta: Vec<(u32, Loc)>,
}

pub const LOG_PREFIX_LEN: usize = 16; // magic + header_len + crc

impl LogHeader {
    /// Encode header + delta. `body_len` page bytes follow it; offsets of
    /// inline pages in `delta` must already be relative to the body start
    /// and are shifted here to absolute offsets.
    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(96 + self.delta.len() * 20);
        v.extend_from_slice(LOG_MAGIC);
        v.extend_from_slice(&[0; 8]); // header_len, crc: filled below
        v.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        v.extend_from_slice(&self.version.to_le_bytes());
        v.extend_from_slice(&self.txn_id.to_le_bytes());
        v.extend_from_slice(&self.page_size.to_le_bytes());
        v.extend_from_slice(&self.db_pages.to_le_bytes());
        v.extend_from_slice(&self.ckpt.version.to_le_bytes());
        v.extend_from_slice(&self.ckpt.id.to_le_bytes());
        v.extend_from_slice(&self.timestamp_ms.to_le_bytes());
        v.extend_from_slice(&(self.delta.len() as u32).to_le_bytes());
        let fixed = v.len() + self.delta.len() * 20;
        for (pgno, loc) in &self.delta {
            v.extend_from_slice(&pgno.to_le_bytes());
            let mut l = *loc;
            if l.obj == ObjRef::SELF_ {
                l.off += fixed as u32;
            }
            put_loc(&mut v, &l);
        }
        let hlen = v.len() as u32;
        v[8..12].copy_from_slice(&hlen.to_le_bytes());
        let crc = crc32(&v[LOG_PREFIX_LEN..]);
        v[12..16].copy_from_slice(&crc.to_le_bytes());
        v
    }

    /// Total header length, from the first 16 bytes.
    pub fn header_len(prefix: &[u8]) -> R<usize> {
        if prefix.len() < LOG_PREFIX_LEN || &prefix[..8] != LOG_MAGIC {
            return corrupt("not a log entry");
        }
        Ok(u32::from_le_bytes(prefix[8..12].try_into().unwrap()) as usize)
    }

    /// Decode; `SELF_` references are resolved to `ObjRef::log(version)`.
    pub fn decode(b: &[u8]) -> R<LogHeader> {
        let hlen = Self::header_len(b)?;
        if b.len() < hlen {
            return corrupt("truncated log header");
        }
        let crc = u32::from_le_bytes(b[12..16].try_into().unwrap());
        if crc32(&b[LOG_PREFIX_LEN..hlen]) != crc {
            return corrupt("log header checksum mismatch");
        }
        let mut r = Rd::new(&b[LOG_PREFIX_LEN..hlen]);
        let fv = r.u32()?;
        if fv != FORMAT_VERSION {
            return corrupt(format!("unsupported format version {fv}"));
        }
        let version = r.u64()?;
        let txn_id = r.u128()?;
        let page_size = r.u32()?;
        let db_pages = r.u32()?;
        let ckpt = CkptRef { version: r.u64()?, id: r.u64()? };
        let timestamp_ms = r.u64()?;
        let n = r.u32()? as usize;
        let mut delta = Vec::with_capacity(n);
        for _ in 0..n {
            let pgno = r.u32()?;
            let mut l = r.loc()?;
            if l.obj == ObjRef::SELF_ {
                l.obj = ObjRef::log(version);
            }
            delta.push((pgno, l));
        }
        Ok(LogHeader { version, txn_id, page_size, db_pages, ckpt, timestamp_ms, delta })
    }
}

// ---------------------------------------------------------------------------
// Checkpoints: a root listing leaves; each leaf maps `span` consecutive pages
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CkptRoot {
    pub r: CkptRef,
    pub page_size: u32,
    pub db_pages: u32,
    pub leaf_span: u32,
    /// Where each leaf is stored; `len == 0` means "every page absent".
    pub leaves: Vec<Loc>,
}

impl CkptRoot {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(48 + self.leaves.len() * 16);
        v.extend_from_slice(CKPT_MAGIC);
        v.extend_from_slice(&[0; 8]);
        v.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        v.extend_from_slice(&self.r.version.to_le_bytes());
        v.extend_from_slice(&self.r.id.to_le_bytes());
        v.extend_from_slice(&self.page_size.to_le_bytes());
        v.extend_from_slice(&self.db_pages.to_le_bytes());
        v.extend_from_slice(&self.leaf_span.to_le_bytes());
        v.extend_from_slice(&(self.leaves.len() as u32).to_le_bytes());
        for l in &self.leaves {
            put_loc(&mut v, l);
        }
        let n = v.len() as u32;
        v[8..12].copy_from_slice(&n.to_le_bytes());
        let crc = crc32(&v[16..]);
        v[12..16].copy_from_slice(&crc.to_le_bytes());
        v
    }

    pub fn decode(b: &[u8]) -> R<CkptRoot> {
        if b.len() < 16 || &b[..8] != CKPT_MAGIC {
            return corrupt("not a checkpoint");
        }
        let n = u32::from_le_bytes(b[8..12].try_into().unwrap()) as usize;
        if b.len() < n || crc32(&b[16..n]) != u32::from_le_bytes(b[12..16].try_into().unwrap()) {
            return corrupt("checkpoint checksum mismatch");
        }
        let mut r = Rd::new(&b[16..n]);
        if r.u32()? != FORMAT_VERSION {
            return corrupt("unsupported checkpoint format");
        }
        let cr = CkptRef { version: r.u64()?, id: r.u64()? };
        let page_size = r.u32()?;
        let db_pages = r.u32()?;
        let leaf_span = r.u32()?;
        let nl = r.u32()? as usize;
        let mut leaves = Vec::with_capacity(nl);
        for _ in 0..nl {
            leaves.push(r.loc()?);
        }
        Ok(CkptRoot { r: cr, page_size, db_pages, leaf_span, leaves })
    }
}

/// A leaf: `span` page locations, zstd-compressed, with a crc of the raw form.
pub fn encode_leaf(entries: &[Loc]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(entries.len() * 16);
    for l in entries {
        put_loc(&mut raw, l);
    }
    let mut out = Vec::new();
    out.extend_from_slice(&crc32(&raw).to_le_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    out.extend_from_slice(&zstd::bulk::compress(&raw, 3).expect("zstd"));
    out
}

pub fn decode_leaf(b: &[u8]) -> R<Vec<Loc>> {
    if b.len() < 8 {
        return corrupt("truncated leaf");
    }
    let crc = u32::from_le_bytes(b[..4].try_into().unwrap());
    let n = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
    let raw = decompress(&b[8..], n * 16).map_err(|e| FormatError::Corrupt(e.to_string()))?;
    if raw.len() != n * 16 || crc32(&raw) != crc {
        return corrupt("leaf checksum mismatch");
    }
    let mut r = Rd::new(&raw);
    (0..n).map(|_| r.loc()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_roundtrip_both_codecs() {
        let compressible = vec![7u8; 4096];
        let random: Vec<u8> = (0..4096).map(|_| rand::random()).collect();
        for p in [&compressible, &random] {
            let mut b = vec![];
            encode_page(42, p, 1, &mut b);
            assert_eq!(blob_len(&b), Some(b.len()));
            let (pg, d, n) = decode_page(&b).unwrap();
            assert_eq!((pg, &d, n), (42, p, b.len()));
            // Any single-bit corruption is detected.
            let mut bad = b.clone();
            let i = b.len() - 1;
            bad[i] ^= 1;
            assert!(decode_page(&bad).is_err());
        }
    }

    #[test]
    fn log_header_roundtrip() {
        let h = LogHeader {
            version: 9,
            txn_id: 123456789,
            page_size: 4096,
            db_pages: 3,
            ckpt: CkptRef { version: 4, id: 77 },
            timestamp_ms: 1,
            delta: vec![(1, Loc { obj: ObjRef::SELF_, off: 0, len: 50 }), (2, Loc { obj: ObjRef::seg(5), off: 9, len: 10 })],
        };
        let enc = h.encode();
        let d = LogHeader::decode(&enc).unwrap();
        assert_eq!(d.delta[0].1.obj, ObjRef::log(9));
        assert_eq!(d.delta[0].1.off as usize, enc.len());
        assert_eq!(d.delta[1].1, h.delta[1].1);
        assert_eq!(d.ckpt, h.ckpt);
    }

    #[test]
    fn ckpt_and_leaf_roundtrip() {
        let leaf = vec![Loc { obj: ObjRef::log(3), off: 100, len: 20 }, Loc::ZERO];
        assert_eq!(decode_leaf(&encode_leaf(&leaf)).unwrap(), leaf);
        let root = CkptRoot { r: CkptRef { version: 5, id: 6 }, page_size: 4096, db_pages: 2, leaf_span: 2, leaves: vec![Loc { obj: ObjRef::leaf(1), off: 0, len: 30 }] };
        let d = CkptRoot::decode(&root.encode()).unwrap();
        assert_eq!(d.leaves, root.leaves);
        assert_eq!(d.r, root.r);
    }
}

#[cfg(test)]
mod run_loc_tests {
    use super::*;

    #[test]
    fn run_locations_round_trip() {
        for start in [0u32, 1024, 7 * 1024, 1 << 20] {
            for len in [1024u32, 5 * 1024, (4 << 20) - 1024] {
                for off in [start, start + 1, start + 1023, start + 1024, start + len / 2, start + len - 1] {
                    if off >= start + len {
                        continue;
                    }
                    let l = Loc::in_run(9, off, start, len, 3);
                    assert_eq!((l.run_start(), l.span(), l.slot(), l.tail()), (start, len, 3, start + len - off), "start {start} len {len} off {off}");
                }
            }
        }
    }
}
