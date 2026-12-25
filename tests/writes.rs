//! Writing to a compressed table must do exactly what it does to the plain table it replaced.
//!
//! Each test runs the same statements on a plain and a compressed table, each in its own database.

use rusqlite::types::Value;
use rusqlite::{Connection, Error};
use sqlite_zstd::register_functions;

const LONG: &str =
    "a long value that is well over the sixty-four byte threshold, so it is stored compressed";

/// What a statement did, as far as a caller can tell.
#[derive(Debug, PartialEq)]
struct Outcome {
    /// Extended SQLite error code, 0 for success
    code: i32,
    changes: u64,
    last_insert_rowid: i64,
    in_transaction: bool,
    rows: Vec<Vec<Value>>,
}

fn open(schema: &str, compressed: Option<&str>) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn.execute_batch(schema).unwrap();
    if let Some(columns) = compressed {
        conn.query_row(&format!("SELECT zstd_enable('t', {columns})"), [], |_| {
            Ok(())
        })
        .unwrap();
    }
    // Enabling compression writes too: start both with the same changes() and last_insert_rowid()
    conn.execute_batch("CREATE TABLE start (n); INSERT INTO start (rowid) VALUES (77);")
        .unwrap();
    conn
}

fn run(conn: &Connection, statement: &str, query: &str) -> Outcome {
    let code = match conn.execute_batch(statement) {
        Ok(()) => 0,
        Err(Error::SqliteFailure(e, _)) => e.extended_code,
        Err(e) => panic!("{statement}: {e}"),
    };
    let mut stmt = conn.prepare(query).unwrap();
    let n = stmt.column_count();
    let rows = stmt
        .query_map([], |r| (0..n).map(|i| r.get(i)).collect())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    Outcome {
        code,
        changes: if code == 0 { conn.changes() } else { 0 },
        last_insert_rowid: conn.last_insert_rowid(),
        in_transaction: !conn.is_autocommit(),
        rows,
    }
}

/// Most programs leave extended result codes off, but rusqlite turns them on.
fn use_extended_codes(conn: &Connection, on: bool) {
    // SAFETY: the handle is live
    unsafe { rusqlite::ffi::sqlite3_extended_result_codes(conn.handle(), i32::from(on)) };
}

/// The code a program sees, with extended result codes on or off.
fn seen(code: i32, extended: bool) -> i32 {
    if extended { code } else { code & 0xff }
}

/// Runs `statements` one by one on both tables, comparing after each. `codes` guards against both being wrong.
fn assert_same(schema: &str, compressed: &str, statements: &[(&str, i32)], query: &str) {
    for extended in [true, false] {
        let plain = open(schema, None);
        let packed = open(schema, Some(compressed));
        use_extended_codes(&plain, extended);
        use_extended_codes(&packed, extended);
        for (statement, code) in statements {
            let expected = run(&plain, statement, query);
            assert_eq!(
                expected.code,
                seen(*code, extended),
                "bad test, plain table: {statement}"
            );
            assert_eq!(
                run(&packed, statement, query),
                expected,
                "{statement}, extended {extended}"
            );
        }
    }
}

const UNIQUE: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE;
const PRIMARY_KEY: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY;
const NOT_NULL: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_NOTNULL;
const CHECK: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_CHECK;
const FOREIGN_KEY: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY;
const DATATYPE: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_DATATYPE;
const TRIGGER: i32 = rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER;

const MODES: [&str; 6] = [
    "",
    "OR ABORT",
    "OR FAIL",
    "OR IGNORE",
    "OR REPLACE",
    "OR ROLLBACK",
];

/// Table definitions whose `id` is a key: a rowid alias, an ordinary index, and a table without a rowid.
const KEYED: [(&str, i32); 3] = [
    ("id INTEGER PRIMARY KEY, note TEXT)", PRIMARY_KEY),
    ("id INTEGER UNIQUE, note TEXT)", UNIQUE),
    (
        "id INTEGER PRIMARY KEY, note TEXT) WITHOUT ROWID",
        PRIMARY_KEY,
    ),
];

fn code_of(mode: &str, code: i32) -> i32 {
    match mode {
        "OR IGNORE" | "OR REPLACE" => 0,
        _ => code,
    }
}

#[test]
fn test_insert_conflict_modes() {
    for (columns, code) in KEYED {
        for mode in MODES {
            let schema = format!(
                "CREATE TABLE t ({columns}; INSERT INTO t VALUES (1, 'first'), (3, '{LONG}');"
            );
            let insert =
                format!("INSERT {mode} INTO t VALUES (2, 'two'), (3, 'again {LONG}'), (4, 'four')");
            assert_same(
                &schema,
                "'note'",
                &[
                    (&insert, code_of(mode, code)),
                    ("BEGIN", 0),
                    ("INSERT INTO t VALUES (9, 'nine')", 0),
                    (&insert.replace("(2,", "(12,"), code_of(mode, code)),
                ],
                "SELECT * FROM t ORDER BY id",
            );
        }
    }
}

#[test]
fn test_update_conflict_modes() {
    for (columns, code) in KEYED {
        for mode in MODES {
            let schema = format!(
                "CREATE TABLE t ({columns}; INSERT INTO t VALUES (1, 'a'), (2, 'b'), (4, '{LONG}'), (5, 'e');"
            );
            // 1 -> 2 collides with row 2, whatever happens to it
            let update = format!("UPDATE {mode} t SET id = id + 1 WHERE id IN (1, 5)");
            assert_same(
                &schema,
                "'note'",
                &[
                    ("BEGIN", 0),
                    ("INSERT INTO t VALUES (9, 'nine')", 0),
                    (&update, code_of(mode, code)),
                ],
                "SELECT * FROM t ORDER BY id",
            );
        }
    }
}

#[test]
fn test_other_constraints() {
    let schema =
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL CHECK (n > 0), note TEXT);
                  INSERT INTO t VALUES (1, 1, 'a'), (2, 2, 'b');";
    for mode in MODES {
        let ignored = |code| if mode == "OR IGNORE" { 0 } else { code };
        assert_same(
            schema,
            "'note'",
            &[
                (
                    &format!(
                        "INSERT {mode} INTO t VALUES (3, 3, 'c'), (4, NULL, 'd'), (5, 5, 'e')"
                    ),
                    ignored(NOT_NULL),
                ),
                (
                    &format!("INSERT {mode} INTO t VALUES (6, 6, 'c'), (7, 0, 'd'), (8, 8, 'e')"),
                    ignored(CHECK),
                ),
                (&format!("UPDATE {mode} t SET n = n - 1"), ignored(CHECK)),
            ],
            "SELECT * FROM t ORDER BY id",
        );
    }
}

/// The modes cover duplicates, NOT NULL and CHECK. A broken foreign key, a trigger's ABORT and a value of the wrong
/// type in a STRICT table undo the statement in every mode, and leave the transaction open.
#[test]
fn test_errors_that_abort_in_every_mode() {
    let schema = "CREATE TABLE parent (id INTEGER PRIMARY KEY); INSERT INTO parent VALUES (1);
                  CREATE TABLE t (id INTEGER PRIMARY KEY, p INTEGER REFERENCES parent, note TEXT) STRICT;
                  INSERT INTO t VALUES (1, 1, NULL); PRAGMA foreign_keys = ON;";
    let trigger = "CREATE TRIGGER no BEFORE INSERT ON {t} WHEN new.p = 1 AND new.id > 2
                   BEGIN SELECT RAISE(ABORT, 'no'); END;";
    // zstd_enable refuses a STRICT table, but a database from an earlier version may have one
    let by_hand = "ALTER TABLE t RENAME TO _zstd_t;
                   CREATE VIRTUAL TABLE t USING zstd(_zstd_t, note, id:INTEGER:PK|p:INTEGER|note:TEXT);";
    let query = "SELECT * FROM t ORDER BY id";
    let cases = [
        (
            "INSERT {} INTO t VALUES (2, 1, NULL), (3, 99, NULL)",
            FOREIGN_KEY,
        ),
        ("UPDATE {} t SET p = 99", FOREIGN_KEY),
        (
            "INSERT {} INTO t VALUES (2, 1, NULL), (3, 1, NULL)",
            TRIGGER,
        ),
        (
            "INSERT {} INTO t VALUES (2, 1, NULL), (3, 'x', NULL)",
            DATATYPE,
        ),
        ("UPDATE {} t SET p = 'x'", DATATYPE),
    ];
    for (statement, code) in cases {
        for (mode, extended) in MODES.iter().flat_map(|mode| [(mode, true), (mode, false)]) {
            let statement = statement.replace("{}", mode);
            let [plain, packed] =
                [(None, "t"), (Some(by_hand), "_zstd_t")].map(|(compress, table)| {
                    let conn = open(schema, None);
                    conn.execute_batch(compress.unwrap_or_default()).unwrap();
                    conn.execute_batch(&trigger.replace("{t}", table)).unwrap();
                    conn.execute_batch("BEGIN; INSERT INTO t VALUES (0, 1, NULL)")
                        .unwrap();
                    use_extended_codes(&conn, extended);
                    run(&conn, &statement, query)
                });
            let context = format!("{statement}, extended {extended}");
            assert_eq!(
                plain.code,
                seen(code, extended),
                "bad test, plain table: {context}"
            );
            // The code is only kept in the default mode: SQLite acts on the mode for any constraint code
            let kept = mode.is_empty() || *mode == "OR ABORT";
            assert_eq!(
                packed.code,
                if kept { seen(code, extended) } else { 1 },
                "{context}"
            );
            assert_eq!(packed.rows, plain.rows, "{context}");
            assert!(plain.in_transaction && packed.in_transaction, "{context}");
        }
    }
}

#[test]
fn test_strict_table_is_refused() {
    let conn = open("CREATE TABLE t (note TEXT) STRICT;", None);
    let enabled = conn.query_row("SELECT zstd_enable('t')", [], |_| Ok(()));
    assert!(enabled.unwrap_err().to_string().contains("STRICT"));
    assert_eq!(
        run(&conn, "INSERT INTO t VALUES ('a')", "SELECT * FROM t").code,
        0
    );
}

/// A conflict in a compressed table that a trigger writes to counts for the statement that fired the trigger.
#[test]
fn test_conflict_in_a_table_written_by_a_trigger() {
    for (mode, extended) in MODES.iter().flat_map(|mode| [(mode, true), (mode, false)]) {
        let [plain, packed] = [None, Some("'note'")].map(|columns| {
            let conn = open(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT);
                 CREATE TABLE u (k INTEGER UNIQUE, note TEXT); INSERT INTO u VALUES (3, 'x');",
                columns,
            );
            if columns.is_some() {
                conn.query_row("SELECT zstd_enable('u')", [], |_| Ok(())).unwrap();
            }
            let stored = if columns.is_some() { "_zstd_t" } else { "t" };
            conn.execute_batch(&format!(
                "CREATE TRIGGER copy AFTER INSERT ON {stored} BEGIN INSERT INTO u VALUES (new.id, new.note); END;
                 BEGIN; INSERT INTO t VALUES (9, 'kept');"
            ))
            .unwrap();
            use_extended_codes(&conn, extended);
            let insert = format!("INSERT {mode} INTO t VALUES (1, 'a'), (3, '{LONG}'), (4, 'd')");
            let outcome = run(&conn, &insert, "SELECT * FROM t UNION ALL SELECT * FROM u ORDER BY 1, 2");
            (outcome.code, outcome.in_transaction, outcome.rows)
        });
        assert_eq!(packed, plain, "{mode}, extended {extended}");
    }
}

/// An UPDATE changes the columns it sets. The others keep the value they have by then, not the one from when the
/// statement began.
#[test]
fn test_update_leaves_other_columns_alone() {
    let query = "SELECT * FROM t ORDER BY id";
    for (columns, _) in KEYED {
        for set in ["id = id + 1", "id = id + 1, note = note || '!'"] {
            assert_same(
                &format!(
                    "CREATE TABLE t ({columns}; INSERT INTO t VALUES (1, 'a'), (2, '{LONG}'), (4, 'd');"
                ),
                "'note'",
                &[
                    ("BEGIN", 0),
                    (&format!("UPDATE t SET {set} WHERE id = 4"), 0),
                ],
                query,
            );
        }
    }
    // Every row moves onto the next one, so the first replaces them all
    for columns in [KEYED[0].0, KEYED[2].0] {
        assert_same(
            &format!(
                "CREATE TABLE t ({columns}; INSERT INTO t VALUES (1, 'a'), (2, '{LONG}'), (3, 'c');"
            ),
            "'note'",
            &[("UPDATE OR REPLACE t SET id = id + 1", 0)],
            query,
        );
    }
    assert_same(
        "CREATE TABLE t (id INTEGER, note TEXT); INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');",
        "'note'",
        &[
            ("UPDATE OR REPLACE t SET rowid = rowid + 1", 0),
            ("UPDATE t SET rowid = rowid", 0),
        ],
        "SELECT rowid, * FROM t ORDER BY rowid",
    );
    // A row that refers to another in the table follows it
    for action in ["CASCADE", "SET NULL"] {
        assert_same(
            &format!(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, up INTEGER REFERENCES t ON UPDATE {action}, note TEXT);
                 INSERT INTO t VALUES (1, NULL, 'a'), (2, 1, 'b'), (3, 2, 'c'); PRAGMA foreign_keys = ON;"
            ),
            "'note'",
            &[("UPDATE t SET id = id + 100", 0)],
            query,
        );
    }
}

/// Triggers on the stored table see which columns the statement set, and what they write is kept.
#[test]
fn test_update_of_triggers() {
    let [plain, packed] = [(None, "t"), (Some("'note'"), "_zstd_t")].map(|(columns, table)| {
        let conn = open(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, seen INTEGER, note TEXT);
             INSERT INTO t VALUES (1, 0, 0, 'a'), (2, 0, 0, 'b');",
            columns,
        );
        conn.execute_batch(&format!(
            "CREATE TRIGGER count AFTER UPDATE OF n ON {table} BEGIN UPDATE {table} SET seen = seen + 1; END;"
        ))
        .unwrap();
        ["UPDATE t SET n = n + 1", "UPDATE t SET note = 'c'"]
            .map(|statement| run(&conn, statement, "SELECT * FROM t ORDER BY id"))
    });
    assert_eq!(packed, plain);
    assert_eq!(
        plain[1].rows[1][2],
        Value::Integer(2),
        "bad test, plain table"
    );
}

/// The definition of the compressed table may be wrong about the columns of the stored one.
#[test]
fn test_rowid_column_missing_from_the_definition() {
    let conn = open("CREATE TABLE _zstd_c (rowid INTEGER, note TEXT);", None);
    conn.execute_batch(
        "INSERT INTO _zstd_c VALUES (7, 'a'), (7, 'b'); CREATE VIRTUAL TABLE c USING zstd(_zstd_c, note, note:TEXT);
         DELETE FROM c WHERE note = 'b';",
    )
    .unwrap();
    let left = run(&conn, "SELECT 1", "SELECT note FROM _zstd_c").rows;
    assert_eq!(left, [[Value::Text("a".into())]]);
}

/// The conflict clause of the column applies when the statement has none. A row it skips still counts in changes():
/// SQLite is not told that there was a clause.
#[test]
fn test_conflict_clause_in_the_definition() {
    for clause in ["IGNORE", "REPLACE"] {
        let schema = format!(
            "CREATE TABLE t (id INTEGER UNIQUE ON CONFLICT {clause}, note TEXT); INSERT INTO t VALUES (1, 'a');"
        );
        let [plain, packed] = [None, Some("'note'")].map(|columns| {
            let insert = "INSERT INTO t VALUES (1, 'b'), (2, 'c')";
            run(
                &open(&schema, columns),
                insert,
                "SELECT * FROM t ORDER BY id",
            )
        });
        assert_eq!((plain.code, packed.code), (0, 0));
        assert_eq!(packed.rows, plain.rows, "{clause}");
    }
}

/// A table without a rowid refuses one, as the plain table does.
#[test]
fn test_rowid_given_to_a_table_without_one() {
    let conn = open(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT) WITHOUT ROWID;",
        Some("'note'"),
    );
    let insert = "INSERT INTO t (rowid, id, note) VALUES (5, 1, 'a')";
    let outcome = run(&conn, insert, "SELECT * FROM t");
    assert_ne!(outcome.code, 0);
    assert!(outcome.rows.is_empty());
}

/// Known differences (KNOWN_ISSUES.md): SQLite does not tell a virtual table that a column was left out, and
/// returns the values the statement gave. This fails when a newer SQLite allows more.
#[test]
fn test_what_sqlite_does_not_pass_on() {
    let schema = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER DEFAULT 7, m INTEGER NOT NULL DEFAULT 8, note TEXT);";
    let conn = open(schema, Some("'note'"));
    let query = "SELECT id, n FROM t";
    let left_out = run(&conn, "INSERT INTO t (note) VALUES ('a')", query);
    assert_eq!(left_out.code, NOT_NULL);
    let id: Option<i64> = conn
        .query_row(
            "INSERT INTO t (m, note) VALUES (1, 'a') RETURNING id",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(id, None);
    let stored = run(&conn, "SELECT 1", query);
    assert_eq!(stored.rows, [[Value::Integer(1), Value::Null]]);
    assert_eq!(stored.last_insert_rowid, 1);
}

#[test]
fn test_column_named_like_the_rowid() {
    let writes = [
        ("DELETE FROM t WHERE note = 'b'", 0),
        ("UPDATE t SET note = 'changed' WHERE note = 'c'", 0),
        ("INSERT INTO t VALUES (7, 'new')", 0),
    ];
    for column in ["rowid", "ROWID", "_rowid_", "oid"] {
        for end in ["", ", key INTEGER PRIMARY KEY"] {
            let schema = format!(
                "CREATE TABLE t (\"{column}\" INTEGER, note TEXT{end});
                 INSERT INTO t (\"{column}\", note) VALUES (7, 'a'), (7, 'b'), (7, 'c'), (8, '{LONG}');"
            );
            let writes = writes.map(|(s, code)| {
                (
                    s.replace("INTO t", &format!("INTO t (\"{column}\", note)")),
                    code,
                )
            });
            let writes: Vec<(&str, i32)> = writes.iter().map(|(s, c)| (s.as_str(), *c)).collect();
            assert_same(&schema, "'note'", &writes, "SELECT * FROM t ORDER BY note");
        }
    }
}

/// Every name of the rowid is a column: the rows are told apart by the primary key.
#[test]
fn test_no_name_left_for_the_rowid() {
    for end in ["", " WITHOUT ROWID"] {
        assert_same(
            &format!(
                "CREATE TABLE t (rowid INT, _rowid_ INT, oid INT, note TEXT, key INTEGER PRIMARY KEY){end};
                 INSERT INTO t VALUES (7, 7, 7, 'a', 1), (7, 7, 7, 'b', 2), (7, 7, 7, '{LONG}', 3);"
            ),
            "'note'",
            &[
                ("DELETE FROM t WHERE note = 'b'", 0),
                ("UPDATE t SET note = 'changed', key = 5 WHERE note = 'a'", 0),
            ],
            "SELECT * FROM t ORDER BY key",
        );
    }
}

/// With no primary key either, a row cannot be named: reading works, changing one is an error, never a guess.
#[test]
fn test_rows_that_cannot_be_told_apart() {
    let conn = open(
        "CREATE TABLE t (rowid INT, _rowid_ INT, oid INT, note TEXT);
         INSERT INTO t VALUES (7, 7, 7, 'a'), (7, 7, 7, 'b');",
        Some("'note'"),
    );
    let query = "SELECT note FROM t ORDER BY note";
    let before = run(&conn, "SELECT 1", query).rows;
    assert_eq!(before.len(), 2);
    for statement in ["DELETE FROM t WHERE note = 'b'", "UPDATE t SET note = 'c'"] {
        let outcome = run(&conn, statement, query);
        assert_ne!(outcome.code, 0, "{statement}");
        assert_eq!(outcome.rows, before, "{statement}");
    }
}

#[test]
fn test_insert_with_a_given_rowid() {
    let schema = "CREATE TABLE t (n INTEGER, note TEXT); INSERT INTO t VALUES (1, 'a');";
    assert_same(
        schema,
        "'note'",
        &[
            ("INSERT INTO t (rowid, n, note) VALUES (40, 2, 'b')", 0),
            ("INSERT INTO t (n, note) VALUES (3, 'c')", 0),
            (
                "INSERT INTO t (rowid, n, note) VALUES (40, 4, 'd')",
                rusqlite::ffi::SQLITE_CONSTRAINT_ROWID,
            ),
            (
                "INSERT OR REPLACE INTO t (rowid, n, note) VALUES (40, 5, 'e')",
                0,
            ),
            (
                "INSERT OR IGNORE INTO t (_rowid_, n, note) VALUES (40, 6, 'f')",
                0,
            ),
        ],
        "SELECT rowid, * FROM t ORDER BY rowid",
    );
    assert_same(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT);",
        "'note'",
        &[
            ("INSERT INTO t (rowid, note) VALUES (40, 'b')", 0),
            ("INSERT INTO t (id, note) VALUES (50, 'c')", 0),
        ],
        "SELECT rowid, * FROM t ORDER BY rowid",
    );
}

/// Keys that are equal in the column's collation but not in the primary key's, and the reverse. The last two list a
/// column in another order than the table, and twice.
const KEYS_WITH_A_COLLATION: [&str; 5] = [
    "CREATE TABLE t (k TEXT COLLATE NOCASE, j INTEGER, note TEXT, PRIMARY KEY (k COLLATE BINARY)) WITHOUT ROWID;",
    "CREATE TABLE t (k TEXT COLLATE NOCASE, note TEXT, rowid INT, _rowid_ INT, oid INT, j INTEGER,
                     PRIMARY KEY (k COLLATE BINARY));",
    "CREATE TABLE t (k TEXT, j INTEGER, note TEXT, PRIMARY KEY (k COLLATE RTRIM)) WITHOUT ROWID;",
    "CREATE TABLE t (k TEXT COLLATE NOCASE, j INTEGER, note TEXT, PRIMARY KEY (j, k COLLATE BINARY)) WITHOUT ROWID;",
    "CREATE TABLE t (k TEXT COLLATE NOCASE, j INTEGER, note TEXT, PRIMARY KEY (k, k COLLATE BINARY)) WITHOUT ROWID;",
];

#[test]
fn test_key_with_its_own_collation() {
    for schema in KEYS_WITH_A_COLLATION {
        let rows = format!(
            "{schema} INSERT INTO t (k, j, note) VALUES ('a', 1, 'lower'), ('A', 1, '{LONG}'), ('b', 2, 'other');"
        );
        for change in [
            "UPDATE t SET note = 'changed' WHERE note = 'lower'",
            "UPDATE t SET k = 'c' WHERE note = 'lower'",
            "UPDATE OR REPLACE t SET k = 'b', j = 2 WHERE note = 'lower'",
            "DELETE FROM t WHERE note = 'lower'",
            "UPDATE t SET note = note || k",
            "DELETE FROM t",
        ] {
            assert_same(
                &rows,
                "'note'",
                &[(change, 0)],
                "SELECT * FROM t ORDER BY note",
            );
        }
    }
}

/// SQLITE_TRACE_STMT, whose type in the bindings depends on the platform
const TRACE_STMT: std::os::raw::c_uint = 1;

/// Collects the SQL of every statement that runs, also those that a compressed table runs.
unsafe extern "C" fn record_sql(
    _: std::os::raw::c_uint,
    log: *mut std::ffi::c_void,
    stmt: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
) -> i32 {
    // SAFETY: `log` is the vector of the test, and SQLite passes the running statement
    unsafe {
        let sql = std::ffi::CStr::from_ptr(rusqlite::ffi::sqlite3_sql(stmt.cast()));
        (*log.cast::<Vec<String>>()).push(sql.to_str().unwrap().to_string());
    }
    0
}

#[test]
fn test_a_row_is_found_through_the_key() {
    for schema in KEYS_WITH_A_COLLATION {
        let conn = open(schema, Some("'note'"));
        conn.execute_batch(
            "INSERT INTO t (k, j, note) VALUES ('a', 1, 'lower'), ('A', 1, 'upper')",
        )
        .unwrap();
        let mut log: Vec<String> = Vec::new();
        let trace = |mask, log: *mut Vec<String>| unsafe {
            rusqlite::ffi::sqlite3_trace_v2(conn.handle(), mask, Some(record_sql), log.cast())
        };
        trace(TRACE_STMT, &mut log);
        conn.execute_batch(
            "UPDATE t SET note = 'x' WHERE note = 'lower'; DELETE FROM t WHERE note = 'x'",
        )
        .unwrap();
        trace(0, &mut log);
        let inner: Vec<&String> = log
            .iter()
            .filter(|sql| {
                sql.contains("_zstd_t") && !sql.starts_with("SELECT") && !sql.starts_with("PRAGMA")
            })
            .collect();
        assert_eq!(inner.len(), 2, "{log:?}");
        for sql in inner {
            let explained = format!("EXPLAIN QUERY PLAN {}", sql.replace('?', "'a'"));
            let plan: String = conn.query_row(&explained, [], |r| r.get(3)).unwrap();
            assert!(plan.starts_with("SEARCH"), "{sql}: {plan}");
        }
    }
}

/// Known effect (README.md): rows from before are compressed when a statement sets the column, not when it sets
/// another one.
#[test]
fn test_old_rows_are_compressed_when_the_column_is_set() {
    for (columns, _) in KEYED {
        let conn = open(
            &format!("CREATE TABLE t ({columns}; INSERT INTO t VALUES (1, 'a'), (2, '{LONG}');"),
            Some("'note'"),
        );
        let stored = "SELECT typeof(note) FROM _zstd_t";
        let types = |statement: &str| run(&conn, statement, stored).rows.concat();
        let both = |name: &str| [Value::Text(name.into()), Value::Text(name.into())];
        assert_eq!(
            types("UPDATE t SET id = id + 10"),
            both("text"),
            "{columns}"
        );
        assert_eq!(types("UPDATE t SET note = note"), both("blob"), "{columns}");
        assert_eq!(
            run(&conn, "SELECT 1", "SELECT note FROM t ORDER BY id")
                .rows
                .concat(),
            [Value::Text("a".into()), Value::Text(LONG.into())]
        );
    }
}
