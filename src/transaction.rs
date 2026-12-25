//! The transaction that `zstd_enable` and `zstd_disable` work in.

use rusqlite::{Connection, Result};

use crate::CONFIG_TABLE;

/// Oldest SQLite with a RETURNING clause
const RETURNING_VERSION: i32 = 3_035_000;

/// Runs `work` in a transaction, and rolls it back if anything fails, also the COMMIT. The program that called us does
/// not know about the transaction: left open, it would take in everything the program writes later.
///
/// After `sqlite3_interrupt`, no statement starts until the program's own statement has ended, so ROLLBACK fails too. But
/// SQLite itself rolls back when it interrupts a statement that writes. One such statement is therefore under way at
/// every moment that the transaction is open.
///
/// The configuration table must exist.
pub(crate) fn in_transaction<T>(
    conn: &Connection,
    work: impl FnOnce() -> std::result::Result<T, String>,
) -> std::result::Result<T, String> {
    let begin_failed = |e| format!("failed to begin transaction: {e}");
    let commit_failed = |e| format!("failed to commit: {e}");
    if !conn.is_autocommit() {
        return Err(
            "failed to begin transaction: cannot start a transaction within a transaction"
                .to_string(),
        );
    }

    // It has written its row, and stays under way until it is asked for a second result
    let mut writing = conn.prepare(&writing_sql()).map_err(begin_failed)?;
    let mut writing = writing.query([]).map_err(begin_failed)?;
    writing.next().map_err(begin_failed)?;

    let result = (conn.execute("BEGIN TRANSACTION", []))
        .map_err(begin_failed)
        .and_then(|_| work())
        .and_then(|done| {
            let ready = prepare_commit(conn).map_err(commit_failed)?;
            Ok((done, ready))
        });
    let (done, mut ready) = match result {
        Ok(result) => result,
        Err(error) => return Err(rolled_back(conn, error, || writing.next().map(|_| ()))),
    };

    // SQLite does not commit while a statement writes
    drop(writing);
    match conn.execute("COMMIT", []) {
        Ok(_) => Ok(done),
        Err(e) => Err(rolled_back(conn, commit_failed(e), || {
            ready.execute([]).map(|_| ())
        })),
    }
}

/// A statement that writes and then has a result to give. The row is gone before the transaction ends.
fn writing_sql() -> String {
    if rusqlite::version_number() < RETURNING_VERSION {
        return "SELECT 1".to_string();
    }
    format!(
        "INSERT OR REPLACE INTO {CONFIG_TABLE} (table_name, column_name) VALUES ('', '') RETURNING 1"
    )
}

/// Removes that row, and returns a statement that takes over while COMMIT runs. A change of the schema would make it
/// unusable, so this comes last.
fn prepare_commit(conn: &Connection) -> Result<rusqlite::Statement<'_>> {
    conn.execute(
        &format!("DELETE FROM {CONFIG_TABLE} WHERE table_name = ''"),
        [],
    )?;
    conn.prepare(&format!("DELETE FROM {CONFIG_TABLE} WHERE 0"))
}

/// Rolls back after `error` and returns it. `write` runs the statement that SQLite rolls back when interrupted.
fn rolled_back(conn: &Connection, error: String, write: impl FnOnce() -> Result<()>) -> String {
    if conn.is_autocommit() || conn.execute("ROLLBACK", []).is_err() {
        // Its result is that it was interrupted; whether that worked is checked below
        let _ = write();
    }
    if conn.is_autocommit() {
        error
    } else {
        format!("{error}; the transaction is still open, run ROLLBACK")
    }
}
