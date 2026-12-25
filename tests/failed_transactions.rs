//! `zstd_enable` and `zstd_disable` run in a transaction of their own. However they fail, it must be closed: the program
//! does not know about it, and would lose everything it writes later.

use std::cell::Cell;
use std::ffi::{c_char, c_int, c_void};
use std::time::Duration;

use rusqlite::{Connection, InterruptHandle, ffi};
use sqlite_zstd::register_functions;

const SCHEMA: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, tag TEXT);
     INSERT INTO t VALUES (1, 'one', 'a'), (2, 'two', 'b');
     CREATE VIEW v AS SELECT note FROM t;
     CREATE TRIGGER added AFTER INSERT ON t BEGIN UPDATE t SET tag = 'new' WHERE id = new.id; END;
     CREATE TABLE plain (n INTEGER);";

/// Each call, and what has to run before it.
const CALLS: [(&str, &str); 4] = [
    ("SELECT zstd_enable('t')", ""),
    ("SELECT zstd_disable('t')", "SELECT zstd_enable('t')"),
    ("SELECT zstd_disable('t', 'tag')", "SELECT zstd_enable('t')"),
    (
        "SELECT zstd_disable('t', 'note')",
        "SELECT zstd_enable('t', 'note')",
    ),
];

fn open(path: &str, before: &str) -> Connection {
    let conn = Connection::open(path).unwrap();
    register_functions(&conn).unwrap();
    conn.execute_batch(&format!("{SCHEMA} {before};")).unwrap();
    conn
}

fn call(conn: &Connection, sql: &str) -> rusqlite::Result<String> {
    conn.query_row(sql, [], |row| row.get(0))
}

/// The whole schema, the configuration and the rows.
fn state(conn: &Connection) -> String {
    let schema = "SELECT group_concat(type || name || sql) FROM
                  (SELECT * FROM sqlite_master WHERE sql IS NOT NULL AND name <> '_zstd_config' ORDER BY type, name)";
    let rows =
        "SELECT group_concat(id || note || tag) || (SELECT group_concat(note) FROM v) FROM t";
    let config = "SELECT group_concat(table_name || '.' || column_name) FROM
                  (SELECT * FROM _zstd_config ORDER BY column_name)";
    let config = conn.query_row(config, [], |row| row.get::<_, Option<String>>(0));
    let config = config.ok().flatten().unwrap_or_default();
    format!(
        "{} {} {config}",
        call(conn, schema).unwrap(),
        call(conn, rows).unwrap()
    )
}

#[test]
fn a_commit_that_another_reader_blocks_is_rolled_back() {
    for (sql, before) in CALLS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let conn = open(path.to_str().unwrap(), before);
        conn.busy_timeout(Duration::ZERO).unwrap();
        let unchanged = state(&conn);

        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM plain;").unwrap();
        let error = call(&conn, sql).unwrap_err().to_string();
        assert!(error.contains("locked"), "{sql}: {error}");
        assert!(conn.is_autocommit(), "{sql}");
        reader.execute_batch("COMMIT").unwrap();

        assert_eq!(state(&conn), unchanged, "{sql}");
        conn.execute_batch("INSERT INTO plain VALUES (1)").unwrap();
        drop(conn);
        let kept: i64 = reader
            .query_row("SELECT count(*) FROM plain", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, 1, "{sql}");
        call(&open_again(&path), sql).unwrap();
    }
}

fn open_again(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    register_functions(&conn).unwrap();
    conn
}

/// Interrupts the connection at the given call of a hook.
struct InterruptAt {
    handle: InterruptHandle,
    calls_left: Cell<u32>,
}

impl InterruptAt {
    fn count(&self) {
        let left = self.calls_left.get();
        if left == 1 {
            self.handle.interrupt();
        }
        self.calls_left.set(left.saturating_sub(1));
    }
}

/// Called before each instruction of a running statement.
unsafe extern "C" fn on_progress(at: *mut c_void) -> c_int {
    // SAFETY: the `InterruptAt` of the test, which outlives the hook
    unsafe { (*at.cast::<InterruptAt>()).count() };
    0
}

/// Called for each action while a statement is prepared.
unsafe extern "C" fn on_prepare(
    at: *mut c_void,
    _: c_int,
    _: *const c_char,
    _: *const c_char,
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    // SAFETY: as above
    unsafe { (*at.cast::<InterruptAt>()).count() };
    ffi::SQLITE_OK
}

/// Runs `sql`, interrupting it at every point in turn. It has to do nothing or everything.
fn interrupt_everywhere(sql: &str, before: &str, while_preparing: bool) {
    let done = {
        let conn = open(":memory:", before);
        call(&conn, sql).unwrap();
        state(&conn)
    };
    let mut interrupted = 0;
    for point in 1.. {
        let conn = open(":memory:", before);
        let unchanged = state(&conn);
        let at = InterruptAt {
            handle: conn.get_interrupt_handle(),
            calls_left: Cell::new(point),
        };
        let data = (&raw const at).cast_mut().cast();
        let hooks = |on: bool| unsafe {
            if while_preparing {
                ffi::sqlite3_set_authorizer(conn.handle(), on.then_some(on_prepare), data);
            } else {
                ffi::sqlite3_progress_handler(conn.handle(), 1, on.then_some(on_progress), data);
            }
        };
        hooks(true);
        let result = call(&conn, sql);
        hooks(false);
        assert!(conn.is_autocommit(), "{sql}, point {point}: {result:?}");
        let expected = if result.is_ok() { &done } else { &unchanged };
        assert_eq!(&state(&conn), expected, "{sql}, point {point}: {result:?}");
        if at.calls_left.get() > 0 {
            break; // it finished before this point
        }
        interrupted += u32::from(result.is_err());
    }
    assert!(interrupted > 20, "{sql}: {interrupted}");
}

#[test]
fn an_interrupted_call_leaves_no_transaction_open() {
    for (sql, before) in CALLS {
        for while_preparing in [false, true] {
            interrupt_everywhere(sql, before, while_preparing);
        }
    }
}

#[test]
fn a_call_inside_a_transaction_leaves_it_open() {
    for (sql, before) in CALLS {
        let conn = open(":memory:", before);
        conn.execute_batch("BEGIN; INSERT INTO plain VALUES (1);")
            .unwrap();
        let unchanged = state(&conn);
        let error = call(&conn, sql).unwrap_err().to_string();
        assert!(error.contains("within a transaction"), "{error}");
        assert!(!conn.is_autocommit());
        assert_eq!(state(&conn), unchanged);
        conn.execute_batch("COMMIT").unwrap();
    }
}
