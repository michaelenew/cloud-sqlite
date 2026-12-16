//! The readers tracker.
//!
//! Every machine that opens a database keeps one small object in the bucket,
//! `readers/{machine id}`, rewritten every few seconds. It says which is the
//! oldest version (and checkpoint) that machine may still read, and how long
//! its oldest unfinished write transaction has been running. The writer's
//! garbage collection reads these records and deletes only what no live
//! machine can need. A record not rewritten within the lease is a machine
//! that died or lost its connection; it stops protecting anything.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Weak;
use std::time::Instant;

/// What one machine reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Oldest version this machine may read. 0 while it is starting up and
    /// does not know yet: then nothing at all may be collected.
    pub oldest_version: u64,
    /// Oldest checkpoint its snapshots are built on.
    pub oldest_ckpt: u64,
    /// Age of its oldest unfinished write transaction, if any. Objects that
    /// transaction uploaded are not referenced by any version yet.
    pub write_txn_age_ms: Option<u64>,
    /// Every checkpoint (version, id) its snapshots are built on. Several
    /// checkpoints can share a version (a merge rewrites one), so the
    /// version alone does not say which one is in use.
    pub ckpts: Vec<(u64, u64)>,
}

impl Record {
    pub const STARTING: Record = Record { oldest_version: 0, oldest_ckpt: 0, write_txn_age_ms: None, ckpts: vec![] };

    pub fn encode(&self) -> String {
        let ckpts: Vec<String> = self.ckpts.iter().map(|(v, id)| format!("{v}:{id:016x}")).collect();
        format!(
            "cloudsqlite-reader v1 {} {} {} {}",
            self.oldest_version,
            self.oldest_ckpt,
            self.write_txn_age_ms.map(|a| a.to_string()).unwrap_or_else(|| "-".into()),
            if ckpts.is_empty() { "-".to_string() } else { ckpts.join(",") }
        )
    }

    pub fn parse(s: &str) -> Option<Record> {
        let mut it = s.split_whitespace();
        if it.next()? != "cloudsqlite-reader" || it.next()? != "v1" {
            return None;
        }
        Some(Record {
            oldest_version: it.next()?.parse().ok()?,
            oldest_ckpt: it.next()?.parse().ok()?,
            write_txn_age_ms: match it.next()? {
                "-" => None,
                a => Some(a.parse().ok()?),
            },
            ckpts: match it.next() {
                None | Some("-") => vec![],
                Some(list) => list
                    .split(',')
                    .map(|c| {
                        let (v, id) = c.split_once(':')?;
                        Some((v.parse().ok()?, u64::from_str_radix(id, 16).ok()?))
                    })
                    .collect::<Option<Vec<_>>>()?,
            },
        })
    }
}

/// In-process bookkeeping of what this machine's connections are using.
#[derive(Default)]
pub struct Usage {
    /// (version, checkpoint version, checkpoint id) of every pinned
    /// snapshot, counted.
    pins: Mutex<BTreeMap<(u64, u64, u64), usize>>,
    /// Start times of unfinished write transactions, by id.
    txns: Mutex<BTreeMap<u64, Instant>>,
    next: std::sync::atomic::AtomicU64,
}

impl Usage {
    /// Oldest pinned (version, checkpoint), if any.
    pub fn oldest_pin(&self) -> Option<(u64, u64)> {
        let p = self.pins.lock();
        let v = p.keys().next()?.0;
        let c = p.keys().map(|k| k.1).min()?;
        Some((v, c))
    }

    /// Every pinned checkpoint (version, id).
    pub fn pinned_ckpts(&self) -> Vec<(u64, u64)> {
        let mut v: Vec<(u64, u64)> = self.pins.lock().keys().map(|k| (k.1, k.2)).collect();
        v.sort_unstable();
        v.dedup();
        v
    }

    pub fn oldest_txn_age_ms(&self) -> Option<u64> {
        self.txns.lock().values().min().map(|t| t.elapsed().as_millis() as u64)
    }

    pub fn has_pins(&self) -> bool {
        !self.pins.lock().is_empty()
    }
}

/// Keeps one snapshot registered as in use while it lives.
pub struct PinGuard {
    usage: Weak<Usage>,
    key: (u64, u64, u64),
}

impl PinGuard {
    pub fn new(usage: &std::sync::Arc<Usage>, version: u64, ckpt: (u64, u64)) -> PinGuard {
        let key = (version, ckpt.0, ckpt.1);
        *usage.pins.lock().entry(key).or_default() += 1;
        PinGuard { usage: std::sync::Arc::downgrade(usage), key }
    }
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        if let Some(u) = self.usage.upgrade() {
            let mut p = u.pins.lock();
            if let Some(n) = p.get_mut(&self.key) {
                *n -= 1;
                if *n == 0 {
                    p.remove(&self.key);
                }
            }
        }
    }
}

/// Keeps one write transaction registered as running while it lives.
pub struct TxnGuard {
    usage: Weak<Usage>,
    id: u64,
}

impl TxnGuard {
    pub fn new(usage: &std::sync::Arc<Usage>) -> TxnGuard {
        let id = usage.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        usage.txns.lock().insert(id, Instant::now());
        TxnGuard { usage: std::sync::Arc::downgrade(usage), id }
    }
}

impl Drop for TxnGuard {
    fn drop(&mut self) {
        if let Some(u) = self.usage.upgrade() {
            u.txns.lock().remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_roundtrip() {
        for r in [
            Record::STARTING,
            Record { oldest_version: 42, oldest_ckpt: 40, write_txn_age_ms: Some(1234), ckpts: vec![(40, 7), (41, u64::MAX)] },
        ] {
            assert_eq!(Record::parse(&r.encode()), Some(r));
        }
        assert_eq!(Record::parse("garbage"), None);
    }
}
