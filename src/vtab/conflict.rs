//! ON CONFLICT mode detection for virtual table operations.
//!
//! This module provides safe wrappers around the sqlite3_vtab_on_conflict()
//! function to detect which conflict resolution mode is active during
//! INSERT or UPDATE operations.

use rusqlite::{Error, Result, ffi};

/// ON CONFLICT resolution modes supported by SQLite
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictMode {
    /// ROLLBACK - abort the SQL statement with an error and roll back the transaction
    Rollback,
    /// ABORT - abort the current SQL statement with an error (default)
    Abort,
    /// FAIL - abort the current SQL statement with an error but don't roll back
    Fail,
    /// IGNORE - skip the row that caused the constraint violation
    Ignore,
    /// REPLACE - delete pre-existing rows that cause the constraint violation
    Replace,
}

impl ConflictMode {
    /// The clause for the statement on the underlying table.
    ///
    /// It is the clause of the outer statement, except that only SQLite may roll back the transaction: it does so
    /// for the outer statement when told of the conflict.
    pub fn inner_clause(self) -> &'static str {
        match self {
            // ABORT is also what SQLite reports for no clause, and then one in the table definition applies
            ConflictMode::Abort => "",
            ConflictMode::Rollback => "OR ABORT",
            ConflictMode::Fail => "OR FAIL",
            ConflictMode::Ignore => "OR IGNORE",
            ConflictMode::Replace => "OR REPLACE",
        }
    }
}

/// What `insert` or `update` reports to SQLite, given the number of rows the inner statement wrote.
///
/// SQLite treats a constraint error by the mode of the outer statement: it skips the row (IGNORE), keeps the rows
/// before it (FAIL) or rolls back the transaction (ROLLBACK).
///
/// `extended_code` is the connection's extended error code. The one in the error is only the general code when the
/// program has not turned extended result codes on.
pub(crate) fn outer_result(
    written: Result<usize>,
    extended_code: i32,
    mode: ConflictMode,
) -> Result<()> {
    match written {
        // Skipped: reported as a conflict so that SQLite does not count the row as changed
        Ok(0) if mode == ConflictMode::Ignore => Err(Error::SqliteFailure(
            ffi::Error::new(ffi::SQLITE_CONSTRAINT),
            None,
        )),
        // Foreign keys, triggers and STRICT types abort the statement in every mode, as any other error does
        Err(Error::SqliteFailure(e, message))
            if e.code == ffi::ErrorCode::ConstraintViolation
                && mode != ConflictMode::Abort
                && !matches!(
                    extended_code,
                    ffi::SQLITE_CONSTRAINT_UNIQUE
                        | ffi::SQLITE_CONSTRAINT_PRIMARYKEY
                        | ffi::SQLITE_CONSTRAINT_ROWID
                        | ffi::SQLITE_CONSTRAINT_NOTNULL
                        | ffi::SQLITE_CONSTRAINT_CHECK
                ) =>
        {
            Err(Error::ModuleError(message.unwrap_or_else(|| e.to_string())))
        }
        // With the extended code, so that a compressed table whose statement led to this one can tell what it was
        Err(Error::SqliteFailure(e, message)) if e.code == ffi::ErrorCode::ConstraintViolation => {
            Err(Error::SqliteFailure(
                ffi::Error::new(extended_code),
                message,
            ))
        }
        written => written.map(|_| ()),
    }
}

/// Get the ON CONFLICT resolution mode for the current INSERT/UPDATE operation.
///
/// # Safety
/// Must be called from within UpdateVTab::insert() or UpdateVTab::update()
/// with a valid database handle.
///
/// # Arguments
/// * `db` - Valid SQLite database handle (from within a virtual table operation)
///
/// # Returns
/// The current conflict resolution mode, defaults to Abort if unknown
pub unsafe fn get_conflict_mode(db: *mut ffi::sqlite3) -> ConflictMode {
    let code = unsafe { ffi::sqlite3_vtab_on_conflict(db) };
    match code {
        ffi::SQLITE_ROLLBACK => ConflictMode::Rollback,
        ffi::SQLITE_ABORT => ConflictMode::Abort,
        ffi::SQLITE_FAIL => ConflictMode::Fail,
        ffi::SQLITE_IGNORE => ConflictMode::Ignore,
        ffi::SQLITE_REPLACE => ConflictMode::Replace,
        _ => ConflictMode::Abort, // Default to ABORT for unknown codes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_conflict_mode_equality() {
        assert_eq!(ConflictMode::Replace, ConflictMode::Replace);
        assert_ne!(ConflictMode::Replace, ConflictMode::Ignore);
    }
}
