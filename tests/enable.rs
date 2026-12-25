//! What `zstd_enable` compresses and what it refuses.

use std::ffi::{CStr, c_char, c_int, c_void};

use rusqlite::{Connection, Result, ffi};
use sqlite_zstd::register_functions;

const LONG: &str =
    "a long value that is well over the sixty-four byte threshold, so it is stored compressed";

fn connection(schema: &str) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn.execute_batch(schema).unwrap();
    conn
}

fn text(conn: &Connection, sql: &str) -> Result<String> {
    conn.query_row(sql, [], |row| row.get(0))
}

/// Tables whose column `k` must stay unique. An index cannot compare compressed values in the column's collation, or
/// with the plain text of rows from before.
const KEYS: [&str; 7] = [
    "k TEXT COLLATE NOCASE PRIMARY KEY, note TEXT)",
    "k TEXT PRIMARY KEY, note TEXT) WITHOUT ROWID",
    "k TEXT UNIQUE, note TEXT)",
    "id INTEGER PRIMARY KEY, n INTEGER, k CLOB, note TEXT, UNIQUE (n, k))",
    "id INTEGER, k TEXT, note TEXT, PRIMARY KEY (id, k))",
    "k TEXT, note TEXT); CREATE UNIQUE INDEX [an \"index\"] ON t (k COLLATE NOCASE)",
    "k TEXT, note TEXT); CREATE UNIQUE INDEX some ON t (k) WHERE note IS NOT NULL",
];

#[test]
fn a_named_key_column_is_refused() {
    for columns in KEYS {
        for call in ["zstd_enable('t', 'k')", "zstd_enable('t', 'note', 'k')"] {
            let conn = connection(&format!("CREATE TABLE t ({columns};"));
            let before = text(&conn, "SELECT group_concat(sql) FROM sqlite_master").unwrap();
            let error = text(&conn, &format!("SELECT {call}"))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("column 'k' is part of a primary key or unique index"),
                "{columns}: {error}"
            );
            let after = text(&conn, "SELECT group_concat(sql) FROM sqlite_master").unwrap();
            assert_eq!(after, before, "{columns}");
        }
    }
}

#[test]
fn key_columns_are_skipped_when_none_are_named() {
    for columns in KEYS {
        let conn = connection(&format!("CREATE TABLE t ({columns};"));
        assert_eq!(
            text(&conn, "SELECT zstd_enable('t')").unwrap(),
            "Enabled compression on 1 column(s): note; not compressed, as part of a primary key or unique index: k",
            "{columns}"
        );
        assert_eq!(text(&conn, "SELECT zstd_columns('t')").unwrap(), "note");
        let insert = format!("INSERT INTO t (k, note) VALUES ('{LONG}', '{LONG}')");
        conn.execute_batch(&insert).unwrap();
        let stored = "SELECT typeof(k) || typeof(note) FROM _zstd_t";
        assert_eq!(text(&conn, stored).unwrap(), "textblob", "{columns}");
        if !columns.contains("id INTEGER") {
            assert!(conn.execute_batch(&insert).is_err(), "{columns}");
        }
    }
}

#[test]
fn a_table_with_only_key_columns_is_refused() {
    let conn = connection("CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT UNIQUE);");
    let error = text(&conn, "SELECT zstd_enable('t')")
        .unwrap_err()
        .to_string();
    assert!(error.contains("no TEXT/CLOB columns outside"), "{error}");
    conn.execute_batch("INSERT INTO t VALUES (1, 'a')").unwrap();
    assert!(conn.execute_batch("INSERT INTO t VALUES (2, 'a')").is_err());
}

/// An ordinary index does not have to hold the text.
#[test]
fn a_column_with_an_ordinary_index_is_compressed() {
    let conn = connection("CREATE TABLE t (a TEXT, b TEXT); CREATE INDEX i ON t (a);");
    let message = text(&conn, "SELECT zstd_enable('t')").unwrap();
    assert_eq!(message, "Enabled compression on 2 column(s): a, b");
}

/// The steps in KNOWN_ISSUES.md for a table from an earlier version.
#[test]
fn a_key_compressed_by_an_earlier_version_can_be_made_plain() {
    let conn = connection(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT UNIQUE, note TEXT); INSERT INTO t VALUES (1, 'a', 'x');
         SELECT zstd_enable('t', 'note'); DROP TABLE t; INSERT INTO _zstd_config VALUES ('t', 'k', 3);
         CREATE VIRTUAL TABLE t USING zstd(_zstd_t, k|note, id:INTEGER:PK|k:TEXT|note:TEXT);
         INSERT INTO t VALUES (2, 'a', 'y');",
    );
    assert!(text(&conn, "SELECT zstd_disable('t', 'k')").is_err());
    let twice = "SELECT k || count(*) FROM t GROUP BY k HAVING count(*) > 1";
    assert_eq!(text(&conn, twice).unwrap(), "a2");
    conn.execute_batch("DELETE FROM t WHERE id = 2; SELECT zstd_disable('t', 'k');")
        .unwrap();
    assert!(
        conn.execute_batch("INSERT INTO t VALUES (2, 'a', 'y')")
            .is_err()
    );
    assert_eq!(text(&conn, "SELECT zstd_columns('t')").unwrap(), "note");
}

const STRICT: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT) STRICT;";

/// A table in the file cannot stand in for the list of tables.
#[test]
fn a_strict_table_is_found_whatever_the_file_holds() {
    let conn = connection(&format!(
        "{STRICT} CREATE TABLE pragma_table_list (name TEXT, schema TEXT);"
    ));
    let error = text(&conn, "SELECT zstd_enable('t')")
        .unwrap_err()
        .to_string();
    assert!(error.contains("is STRICT"), "{error}");
}

/// Refuses the action `table_list`, or lets it do nothing, as the value that `result` points to says.
unsafe extern "C" fn hide_table_list(
    result: *mut c_void,
    action: c_int,
    name: *const c_char,
    _: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    // SAFETY: SQLite passes the name of the pragma for this action
    if action == ffi::SQLITE_PRAGMA && unsafe { CStr::from_ptr(name) } == c"table_list" {
        // SAFETY: a number of the test, which outlives the hook
        unsafe { *result.cast::<c_int>() }
    } else {
        ffi::SQLITE_OK
    }
}

#[test]
fn a_failed_check_for_strict_is_an_error() {
    for mut result in [ffi::SQLITE_DENY, ffi::SQLITE_IGNORE] {
        let conn = connection(STRICT);
        // SAFETY: `result` lives longer than the connection uses it
        unsafe {
            let result = (&raw mut result).cast();
            ffi::sqlite3_set_authorizer(conn.handle(), Some(hide_table_list), result);
        }
        let enabled = text(&conn, "SELECT zstd_enable('t')");
        // SAFETY: removes the hook
        unsafe { ffi::sqlite3_set_authorizer(conn.handle(), None, std::ptr::null_mut()) };
        let error = enabled.unwrap_err().to_string();
        assert!(error.contains("whether table 't' is STRICT"), "{error}");
        conn.execute_batch("INSERT INTO t VALUES (1, 'a')").unwrap();
    }
}

/// `legacy_alter_table` is on in the SQLite of macOS. Foreign keys, views and triggers still follow the table.
#[test]
fn enable_and_disable_do_not_depend_on_legacy_alter_table() {
    for legacy in [0, 1] {
        let conn = Connection::open_in_memory().unwrap();
        register_functions(&conn).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA legacy_alter_table = {legacy};
             CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT); INSERT INTO t VALUES (1, 'a');
             CREATE TABLE child (id INTEGER REFERENCES t (id)); CREATE VIEW v AS SELECT note FROM t;"
        ))
        .unwrap();
        for call in ["zstd_enable('t', 'note')", "zstd_disable('t')"] {
            // With foreign keys on, SQLite would move them in any case
            conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
            conn.query_row(&format!("SELECT {call}"), [], |_| Ok(()))
                .unwrap();
            conn.execute_batch("PRAGMA foreign_keys = ON; INSERT INTO child VALUES (1);")
                .unwrap();
            let orphan = conn.execute_batch("INSERT INTO child VALUES (2)");
            let error = orphan.unwrap_err().to_string();
            assert!(error.contains("FOREIGN KEY constraint failed"), "{error}");
            let read = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, String>(0));
            assert_eq!(read("SELECT note FROM v").unwrap(), "a", "{call}");
            let setting: i64 = conn
                .query_row("PRAGMA legacy_alter_table", [], |row| row.get(0))
                .unwrap();
            assert_eq!(setting, legacy);
        }
    }
}
