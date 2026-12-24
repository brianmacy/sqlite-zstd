//! A limit on compressed tables that read or write each other.

use std::cell::Cell;

use rusqlite::{Error, Result};

/// A compressed table over an ordinary one is one level. More levels need triggers, or compressed tables over
/// compressed tables; a table defined over itself never ends.
const MAX_DEPTH: u32 = 16;

thread_local! {
    static DEPTH: Cell<u32> = const { Cell::new(0) };
}

/// One statement on an underlying table, running inside whatever statements this thread already runs. Every level uses
/// the thread's stack, whichever table or connection it belongs to, so the count is per thread.
pub(super) struct Nested;

impl Nested {
    pub(super) fn enter() -> Result<Self> {
        let depth = DEPTH.get();
        if depth == MAX_DEPTH {
            return Err(Error::ModuleError(
                "compressed tables are nested too deeply; is one defined over itself?".to_string(),
            ));
        }
        DEPTH.set(depth + 1);
        Ok(Self)
    }
}

impl Drop for Nested {
    fn drop(&mut self) {
        DEPTH.set(DEPTH.get() - 1);
    }
}
