//! In-process implementation of SQLite's five lock levels.
//!
//! Only connections inside one process share these locks. Across machines
//! there is no lock at all: the object store's conditional create is the
//! only arbiter between writers (see `engine`).

use crate::vfs::{LOCK_EXCLUSIVE, LOCK_NONE, LOCK_PENDING, LOCK_RESERVED, LOCK_SHARED, SQLITE_BUSY, SQLITE_OK};
use parking_lot::Mutex;
use std::ffi::c_int;

#[derive(Default)]
struct State {
    shared: u32,
    reserved: bool,
    pending: bool,
    exclusive: bool,
}

#[derive(Default)]
pub struct LockTable {
    s: Mutex<State>,
}

impl LockTable {
    /// Move a handle currently at `cur` up to `want`. Returns the SQLite
    /// result code and the level actually reached.
    pub fn lock(&self, cur: c_int, want: c_int) -> (c_int, c_int) {
        if want <= cur {
            return (SQLITE_OK, cur);
        }
        let mut s = self.s.lock();
        match want {
            LOCK_SHARED => {
                if s.pending || s.exclusive {
                    return (SQLITE_BUSY, cur);
                }
                s.shared += 1;
                (SQLITE_OK, LOCK_SHARED)
            }
            LOCK_RESERVED => {
                debug_assert_eq!(cur, LOCK_SHARED);
                if s.reserved || s.pending || s.exclusive {
                    return (SQLITE_BUSY, cur);
                }
                s.reserved = true;
                (SQLITE_OK, LOCK_RESERVED)
            }
            LOCK_EXCLUSIVE | LOCK_PENDING => {
                // We must already hold SHARED. Taking PENDING stops new readers.
                if cur < LOCK_PENDING {
                    if cur == LOCK_SHARED && (s.reserved || s.pending || s.exclusive) {
                        return (SQLITE_BUSY, cur);
                    }
                    if s.pending && cur < LOCK_RESERVED {
                        return (SQLITE_BUSY, cur);
                    }
                    s.pending = true;
                    if cur == LOCK_SHARED {
                        s.reserved = true;
                    }
                }
                if want == LOCK_PENDING {
                    return (SQLITE_OK, LOCK_PENDING);
                }
                if s.shared > 1 {
                    return (SQLITE_BUSY, LOCK_PENDING);
                }
                s.exclusive = true;
                (SQLITE_OK, LOCK_EXCLUSIVE)
            }
            _ => (SQLITE_OK, cur),
        }
    }

    pub fn unlock(&self, cur: c_int, want: c_int) -> c_int {
        if want >= cur {
            return cur;
        }
        let mut s = self.s.lock();
        if cur >= LOCK_RESERVED {
            s.reserved = false;
            s.pending = false;
            s.exclusive = false;
        }
        if want == LOCK_NONE && cur >= LOCK_SHARED {
            s.shared -= 1;
        }
        want
    }

    pub fn reserved(&self) -> bool {
        let s = self.s.lock();
        s.reserved || s.pending || s.exclusive
    }
}
