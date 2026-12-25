//! A compressed table must answer every query exactly as the plain table it replaced.
//!
//! Each test loads the same rows into a plain and a compressed table and compares the results.

use rusqlite::types::Value;
use rusqlite::{Connection, Result};
use sqlite_zstd::register_functions;

const LONG: &str =
    "a long value that is well over the sixty-four byte threshold, so it is stored compressed";

/// Runs `setup` (with `{t}` as the table name) for `plain` and `packed`, then compresses `cols` of `packed`.
fn tables(setup: &str, cols: &str) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    for t in ["plain", "packed"] {
        conn.execute_batch(&setup.replace("{t}", t)).unwrap();
    }
    conn.query_row(&format!("SELECT zstd_enable('packed', {cols})"), [], |_| {
        Ok(())
    })
    .unwrap();
    conn
}

fn rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<Value>>> {
    let mut stmt = conn.prepare(sql)?;
    let n = stmt.column_count();
    let mut found = stmt
        .query_map([], |r| {
            (0..n).map(|i| r.get(i)).collect::<Result<Vec<Value>>>()
        })?
        .collect::<Result<Vec<_>>>()?;
    if !sql.contains("ORDER BY") {
        found.sort_by_key(|r| format!("{r:?}"));
    }
    Ok(found)
}

/// Compares `query` (with `{t}` as the table name) on both tables. `expected` guards against both being wrong.
fn assert_same(conn: &Connection, query: &str, expected: usize) {
    let plain = rows(conn, &query.replace("{t}", "plain")).unwrap();
    assert_eq!(plain.len(), expected, "bad test, plain table: {query}");
    let packed = rows(conn, &query.replace("{t}", "packed"));
    assert_eq!(packed.as_ref().ok(), Some(&plain), "{query}: {packed:?}");
}

fn features() -> Connection {
    tables(
        &format!(
            "CREATE TABLE {{t}} (id INTEGER, kind INTEGER, hash TEXT, note TEXT);
             CREATE INDEX {{t}}_i ON {{t}} (hash, kind);
             INSERT INTO {{t}} VALUES (1, 7, 'h1', 'short'), (2, 7, 'h2', '{LONG}'), (3, 8, 'h1', '{LONG}'),
                                      (4, 8, 'H1', NULL), (5, NULL, 'h5', 'short');"
        ),
        "'note'",
    )
}

#[test]
fn test_conditions_in_any_order() {
    let conn = features();
    assert_same(&conn, "SELECT * FROM {t} WHERE kind = 7 AND hash = 'h1'", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE hash = 'h1' AND kind = 7", 1);
    assert_same(
        &conn,
        "SELECT * FROM {t} WHERE hash = 'h1' AND kind = 8 AND id = 3",
        1,
    );
}

#[test]
fn test_range_mixed_with_equality() {
    let conn = features();
    assert_same(&conn, "SELECT * FROM {t} WHERE id > 1 AND kind = 7", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE kind = 7 AND id > 1", 1);
    assert_same(
        &conn,
        "SELECT * FROM {t} WHERE id BETWEEN 2 AND 4 AND hash = 'h1'",
        1,
    );
}

#[test]
fn test_two_conditions_on_one_column() {
    let conn = features();
    assert_same(&conn, "SELECT * FROM {t} WHERE kind = 7 AND kind = 8", 0);
    assert_same(
        &conn,
        "SELECT * FROM {t} WHERE kind = 7 AND kind = 7 AND hash = 'h1'",
        1,
    );
}

#[test]
fn test_condition_on_compressed_column() {
    let conn = features();
    assert_same(&conn, "SELECT * FROM {t} WHERE note = 'short'", 2);
    assert_same(
        &conn,
        &format!("SELECT * FROM {{t}} WHERE note = '{LONG}' AND kind = 8"),
        1,
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE note IS NULL", 1);
}

#[test]
fn test_rowid_condition() {
    let conn = features();
    assert_same(&conn, "SELECT * FROM {t} WHERE rowid = 3", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE rowid = 3 AND kind = 7", 0);
    assert_same(&conn, "SELECT * FROM {t} WHERE rowid > 3", 2);
}

#[test]
fn test_collation() {
    let conn = features();
    assert_same(
        &conn,
        "SELECT * FROM {t} WHERE hash = 'h1' COLLATE NOCASE",
        3,
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE hash = 'h1'", 2);
}

#[test]
fn test_null_in_and_join() {
    let conn = features();
    assert_same(&conn, "SELECT * FROM {t} WHERE kind = NULL", 0);
    assert_same(
        &conn,
        "SELECT * FROM {t} WHERE hash IN ('h1', 'h2') AND kind = 7",
        2,
    );
    assert_same(
        &conn,
        "SELECT a.id, b.id FROM {t} a JOIN {t} b ON b.hash = a.hash AND b.kind = 8",
        3,
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE hash = 'h5' OR kind = 7", 3);
}

#[test]
fn test_value_types_that_do_not_match_the_column() {
    let conn = tables(
        "CREATE TABLE {t} (n INTEGER, s TEXT, b BLOB, note TEXT);
         INSERT INTO {t} VALUES (5, '5', 5, 'x'), (6, '05', '5', 'y'), (7, 'z', x'35', 'z');
         CREATE TABLE {t}_o (n INTEGER, s TEXT); INSERT INTO {t}_o VALUES (5, '5');",
        "'note'",
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE n = '5'", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE s = 5", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE b = x'35'", 1);
    assert_same(&conn, "SELECT t.* FROM {t}_o o JOIN {t} t ON t.s = o.n", 2);
    assert_same(&conn, "SELECT t.* FROM {t}_o o JOIN {t} t ON t.b = o.n", 2);
    assert_same(&conn, "SELECT t.* FROM {t}_o o JOIN {t} t ON t.b = o.s", 1);
}

#[test]
fn test_text_with_embedded_nul() {
    let conn = tables(
        "CREATE TABLE {t} (s TEXT, note TEXT);
         INSERT INTO {t} VALUES ('a' || char(0) || 'b', 'x'), ('a', 'y');",
        "'note'",
    );
    assert_same(
        &conn,
        "SELECT * FROM {t} WHERE s = 'a' || char(0) || 'b'",
        1,
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE s = 'a'", 1);
}

#[test]
fn test_more_columns_than_bits_in_the_plan_number() {
    let cols: Vec<String> = (0..40).map(|i| format!("c{i} INTEGER")).collect();
    let row = |start: i32| {
        (start..start + 40)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    let conn = tables(
        &format!(
            "CREATE TABLE {{t}} ({}, note TEXT); INSERT INTO {{t}} VALUES ({}, 'x'), ({}, 'y');",
            cols.join(","),
            row(0),
            row(100)
        ),
        "'note'",
    );
    for i in [0, 15, 16, 31, 32, 39] {
        assert_same(&conn, &format!("SELECT * FROM {{t}} WHERE c{i} = {i}"), 1);
        assert_same(
            &conn,
            &format!("SELECT * FROM {{t}} WHERE c{i} = {i} AND c0 > 50"),
            0,
        );
    }
}

#[test]
fn test_without_rowid_composite_key() {
    let conn = tables(
        "CREATE TABLE {t} (src INTEGER, rec TEXT, note TEXT, PRIMARY KEY (src, rec)) WITHOUT ROWID;
         INSERT INTO {t} VALUES (1, 'r1', 'a'), (1, 'r2', 'b'), (2, 'r1', 'c');",
        "'note'",
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE rec = 'r1' AND src = 2", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE src = 2 AND rec = 'r1'", 1);
}

#[test]
fn test_update_and_delete_find_the_same_rows() {
    let conn = features();
    for t in ["plain", "packed"] {
        conn.execute_batch(&format!(
            "UPDATE {t} SET note = 'changed' WHERE hash = 'h1' AND kind = 7;
             UPDATE {t} SET kind = 9 WHERE note = 'short' AND id > 1;
             DELETE FROM {t} WHERE hash = 'h2' AND kind = 7;
             DELETE FROM {t} WHERE rowid = 4;"
        ))
        .unwrap();
    }
    assert_same(&conn, "SELECT * FROM {t}", 3);
    assert_same(&conn, "SELECT * FROM {t} WHERE note = 'changed'", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE kind = 9", 1);
}

#[test]
fn test_collation_declared_on_the_column() {
    let conn = tables(
        "CREATE TABLE {t} (id INTEGER PRIMARY KEY, s TEXT COLLATE NOCASE, r TEXT COLLATE RTRIM, note TEXT COLLATE NOCASE);
         CREATE INDEX {t}_i ON {t} (s);
         INSERT INTO {t} VALUES (1, 'H1', 'a', 'X'), (2, 'h1', 'a ', 'x'), (3, 'h2', 'b', 'y');",
        "'note'",
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE s = 'h1'", 2);
    assert_same(&conn, "SELECT * FROM {t} WHERE s IN ('H1', 'H2')", 3);
    assert_same(&conn, "SELECT * FROM {t} WHERE s = 'h1' COLLATE BINARY", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE r = 'a'", 2);
    assert_same(&conn, "SELECT * FROM {t} WHERE note = 'x'", 2);
    assert_same(&conn, "SELECT * FROM {t} WHERE s < 'H2'", 2);
    assert_same(&conn, "SELECT count(*) FROM {t} GROUP BY s", 2);
    assert_same(
        &conn,
        "SELECT a.id, b.id FROM {t} a JOIN {t} b ON a.s = b.s",
        5,
    );
}

#[test]
fn test_real_column() {
    let conn = tables(
        "CREATE TABLE {t} (x REAL, note TEXT); INSERT INTO {t} VALUES (1.5, 'a'), (2, 'b');",
        "'note'",
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE x = 2", 1);
    assert_same(&conn, "SELECT * FROM {t} WHERE x = '1.5'", 1);
}

#[test]
fn test_invalid_utf8() {
    let conn = tables(
        "CREATE TABLE {t} (id INTEGER, s TEXT, note TEXT); INSERT INTO {t} VALUES (1, CAST(x'ff41' AS TEXT), 'a');",
        "'note'",
    );
    for t in ["plain", "packed"] {
        conn.execute_batch(&format!(
            "INSERT INTO {t} VALUES (2, CAST(x'fe42' AS TEXT), 'b');
             UPDATE {t} SET note = 'c' WHERE id = 1;"
        ))
        .unwrap();
    }
    assert_same(&conn, "SELECT id, hex(s), typeof(s), note FROM {t}", 2);
    assert_same(
        &conn,
        "SELECT id FROM {t} WHERE s = CAST(x'ff41' AS TEXT)",
        1,
    );
}

/// WITHOUT ROWID tables whose key starts with an integer, starts with text, and is a single text column.
const KEYED: [&str; 3] = [
    "CREATE TABLE {t} (a INTEGER, b TEXT, k INTEGER, j INTEGER, note TEXT, PRIMARY KEY (a, b)) WITHOUT ROWID;",
    "CREATE TABLE {t} (a INTEGER, b TEXT, k INTEGER, j INTEGER, note TEXT, PRIMARY KEY (b, a)) WITHOUT ROWID;",
    "CREATE TABLE {t} (a INTEGER, b TEXT, k INTEGER, j INTEGER, note TEXT, PRIMARY KEY (note)) WITHOUT ROWID;",
];

fn keyed(schema: &str) -> Connection {
    let setup = format!(
        "{schema} CREATE INDEX {{t}}_k ON {{t}} (k); CREATE INDEX {{t}}_j ON {{t}} (j);
         INSERT INTO {{t}} VALUES (1, 'r1', 10, 1, 'a'), (1, 'r2', 20, 2, 'b'), (2, 'r1', 30, 2, 'c'),
                                  (3, 'r1', 10, 2, 'd');"
    );
    if !schema.contains("KEY (note)") {
        return tables(&setup, "'note'");
    }
    // zstd_enable refuses a key column, but a database from an earlier version may have one compressed
    let conn = tables(&setup, "'b'");
    conn.execute_batch(
        "DROP TABLE packed;
         CREATE VIRTUAL TABLE packed USING zstd(_zstd_packed, note, a:INTEGER|b:TEXT|k:INTEGER|j:INTEGER|note:TEXT:PK);",
    )
    .unwrap();
    conn
}

#[test]
fn test_without_rowid_or() {
    for schema in KEYED {
        let conn = keyed(schema);
        assert_same(&conn, "SELECT * FROM {t} WHERE k = 10 OR j = 2", 4);
        assert_same(
            &conn,
            "SELECT x.a, y.b FROM {t} x JOIN {t} y ON x.k = y.k OR x.j = y.j",
            12,
        );
    }
}

#[test]
fn test_without_rowid_update_and_delete() {
    for schema in KEYED {
        for (change, left) in [
            ("DELETE FROM {t} WHERE a = 1 AND b = 'r2'", 3),
            ("DELETE FROM {t} WHERE j = 2", 1),
            ("UPDATE {t} SET note = note || '!' WHERE a = 1", 4),
            ("UPDATE {t} SET b = 'moved' WHERE b = 'r1' AND a = 2", 4),
            ("UPDATE {t} SET a = a + 10", 4),
            (
                "DELETE FROM {t} WHERE EXISTS (SELECT 1 FROM {t} x WHERE x.k = {t}.k AND x.a > {t}.a)",
                3,
            ),
            (
                "UPDATE {t} SET k = 0 WHERE a IN (SELECT a FROM {t} WHERE j = 2)",
                4,
            ),
        ] {
            let conn = keyed(schema);
            for t in ["plain", "packed"] {
                conn.execute_batch(&change.replace("{t}", t))
                    .unwrap_or_else(|e| panic!("{change} on {schema}: {e}"));
            }
            assert_same(&conn, "SELECT * FROM {t}", left);
        }
    }
}

#[test]
fn test_in_lists() {
    let conn = tables(
        "CREATE TABLE {t} (id INTEGER PRIMARY KEY, s TEXT, b BLOB, n INTEGER, note TEXT);
         CREATE INDEX {t}_s ON {t} (s);
         INSERT INTO {t} VALUES (1, '05', '5', 5, 'x'), (2, '5', 5, 6, 'y'), (3, NULL, NULL, NULL, NULL);",
        "'note'",
    );
    for (condition, expected) in [
        ("s IN ('5', '05', 'other')", 2),
        ("s IN (5, 6)", 1),
        ("s IN ('5', NULL)", 1),
        ("s NOT IN ('5')", 1),
        ("s IN ()", 0),
        ("s IN ('05', '5') AND n IN (5, 7) AND id = 1", 1),
        ("n IN (SELECT s FROM {t})", 1),
        ("note IN ('x', 'z')", 1),
        ("s IN (SELECT s FROM {t} WHERE n = 5)", 1),
        ("s IN (SELECT x.s FROM {t} x WHERE x.id = {t}.id)", 2),
    ] {
        let query = format!("SELECT * FROM {{t}} WHERE {condition} ORDER BY id");
        assert_same(&conn, &query, expected);
    }
}

#[test]
fn test_key_that_is_not_utf8() {
    let conn = tables(
        "CREATE TABLE {t} (s TEXT PRIMARY KEY, k INTEGER, note TEXT) WITHOUT ROWID;
         INSERT INTO {t} VALUES (CAST(x'ff41' AS TEXT), 1, 'a'), ('b', 2, 'b');",
        "'note'",
    );
    for t in ["plain", "packed"] {
        conn.execute_batch(&format!("UPDATE {t} SET note = 'c' WHERE k = 1"))
            .unwrap();
    }
    assert_same(&conn, "SELECT hex(s), k, note FROM {t}", 2);
}

#[test]
fn test_keys_and_values_of_every_type() {
    for (first, second) in [("1.5", "2.5"), ("x'00ff'", "x''"), ("''", "'b'")] {
        let conn = tables(
            &format!(
                "CREATE TABLE {{t}} (key BLOB PRIMARY KEY, k INTEGER, note TEXT) WITHOUT ROWID;
                 INSERT INTO {{t}} VALUES ({first}, 1, ''), ({second}, 2, NULL);"
            ),
            "'note'",
        );
        for t in ["plain", "packed"] {
            conn.execute_batch(&format!(
                "UPDATE {t} SET note = 'c' WHERE k = 1; DELETE FROM {t} WHERE k = 2;"
            ))
            .unwrap();
        }
        assert_same(&conn, "SELECT * FROM {t}", 1);
        assert_same(&conn, "SELECT * FROM {t} WHERE k = 1 AND note = 'c'", 1);
    }
    let conn = tables(
        "CREATE TABLE {t} (x REAL, note TEXT); INSERT INTO {t} VALUES (1.5, 'a'), (2, 'b');",
        "'note'",
    );
    assert_same(&conn, "SELECT * FROM {t} WHERE x = 1.5", 1);
}

#[test]
fn test_update_changes_the_rowid() {
    let conn = features();
    for t in ["plain", "packed"] {
        conn.execute_batch(&format!("UPDATE {t} SET id = id + 100 WHERE kind = 7"))
            .unwrap();
    }
    assert_same(&conn, "SELECT rowid, * FROM {t} ORDER BY id", 5);

    let conn = tables(
        "CREATE TABLE {t} (s TEXT, note TEXT); INSERT INTO {t} VALUES ('a', 'x'), ('b', 'y');",
        "'note'",
    );
    for t in ["plain", "packed"] {
        conn.execute_batch(&format!("UPDATE {t} SET rowid = 50 WHERE s = 'a'"))
            .unwrap();
    }
    assert_same(&conn, "SELECT rowid, * FROM {t} ORDER BY rowid", 2);
}

#[test]
fn test_unmarked_blobs_in_a_compressed_column() {
    let conn = features();
    conn.execute_batch(
        "UPDATE _zstd_packed SET note = CAST('from before' AS BLOB) WHERE id = 1;
         UPDATE _zstd_packed SET note = x'ff41' WHERE id = 2;",
    )
    .unwrap();
    let notes = rows(&conn, "SELECT note FROM packed WHERE id < 3 ORDER BY id").unwrap();
    assert_eq!(
        notes,
        [
            [Value::Text("from before".into())],
            [Value::Blob(vec![0xff, 0x41])]
        ]
    );
}

#[test]
fn test_custom_collation() {
    fn open(path: &std::path::Path, with_collation: bool) -> Connection {
        let conn = Connection::open(path).unwrap();
        register_functions(&conn).unwrap();
        if with_collation {
            conn.create_collation("by_length", |a, b| a.len().cmp(&b.len()))
                .unwrap();
        }
        conn
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let conn = open(&path, true);
    for t in ["plain", "packed"] {
        conn.execute_batch(&format!(
            "CREATE TABLE {t} (id INTEGER, s TEXT COLLATE by_length, note TEXT);
             INSERT INTO {t} VALUES (1, 'aa', 'x'), (2, 'bb', 'y'), (3, 'c', 'z');"
        ))
        .unwrap();
    }
    conn.query_row("SELECT zstd_enable('packed', 'note')", [], |_| Ok(()))
        .unwrap();
    assert_same(&conn, "SELECT * FROM {t} WHERE s = 'zz'", 2);
    drop(conn);

    assert_same(&open(&path, true), "SELECT * FROM {t} WHERE s = 'zz'", 2);
    let conn = open(&path, false);
    assert_same(&conn, "SELECT * FROM {t} WHERE id = 1", 1);
    assert_same(&conn, "SELECT * FROM {t}", 3);
}

/// Primary keys that are not an alias of the rowid. SQLite would look for the index that belongs to such a key.
const DECLARED_KEYS: [&str; 6] = [
    "id TEXT PRIMARY KEY, note TEXT)",
    "id BIGINT PRIMARY KEY, note TEXT)",
    "id INTEGER, k TEXT, note TEXT, PRIMARY KEY (id, k))",
    "id INTEGER, k TEXT, note TEXT, PRIMARY KEY (id, k)) WITHOUT ROWID",
    "id TEXT PRIMARY KEY, note TEXT) WITHOUT ROWID",
    "id integer PRIMARY KEY, note TEXT)",
];

#[test]
fn test_integrity_check_after_use() {
    for columns in DECLARED_KEYS {
        let key = if columns.contains(" k ") { "'k', " } else { "" };
        let conn = tables(
            &format!(
                "CREATE TABLE {{t}} ({columns}; INSERT INTO {{t}} VALUES (1, {key}'a'), (2, {key}NULL);"
            ),
            "'note'",
        );
        assert_same(&conn, "SELECT * FROM {t}", 2);
        assert_same(&conn, "SELECT id FROM {t} WHERE id = 2", 1);
        for pragma in ["integrity_check", "quick_check"] {
            let result = rows(&conn, &format!("PRAGMA {pragma}")).unwrap();
            assert_eq!(result, [[Value::Text("ok".into())]], "{columns}");
        }
    }
}

/// A primary key that is unique in its own collation is not in the column's.
#[test]
fn test_distinct_on_a_key_with_its_own_collation() {
    for schema in [
        "k TEXT COLLATE NOCASE, n INTEGER, note TEXT, PRIMARY KEY (k COLLATE BINARY)) WITHOUT ROWID",
        "k TEXT COLLATE NOCASE, n INTEGER, note TEXT, PRIMARY KEY (k COLLATE BINARY))",
    ] {
        let conn = tables(
            &format!(
                "CREATE TABLE {{t}} ({schema}; INSERT INTO {{t}} VALUES ('a', 1, 'x'), ('A', 1, 'y'), ('b', 1, 'z');"
            ),
            "'note'",
        );
        assert_same(&conn, "SELECT DISTINCT n FROM {t} WHERE k = 'a'", 1);
        assert_same(
            &conn,
            "SELECT count(*) FROM (SELECT DISTINCT k FROM {t})",
            1,
        );
        assert_same(&conn, "SELECT count(*) FROM {t} GROUP BY k", 2);
        assert_same(
            &conn,
            "SELECT a.note, b.note FROM {t} a JOIN {t} b ON a.k = b.k",
            5,
        );
    }
}

/// A foreign key must name the stored table; `zstd_enable` moves the ones that exist.
#[test]
fn test_foreign_key_to_a_compressed_table() {
    let conn = tables(
        "CREATE TABLE {t} (id TEXT PRIMARY KEY, note TEXT); INSERT INTO {t} VALUES ('a', 'x');
         CREATE TABLE {t}_old (p TEXT REFERENCES {t} (id));",
        "'note'",
    );
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE stored (p TEXT REFERENCES _zstd_packed (id));
         CREATE TABLE wrapped (p TEXT REFERENCES packed (id));",
    )
    .unwrap();
    for child in ["packed_old", "stored"] {
        conn.execute_batch(&format!("INSERT INTO {child} VALUES ('a')"))
            .unwrap();
        let broken = conn.execute_batch(&format!("INSERT INTO {child} VALUES ('b')"));
        assert!(
            broken
                .unwrap_err()
                .to_string()
                .contains("FOREIGN KEY constraint failed")
        );
    }
    let error = conn
        .execute_batch("INSERT INTO wrapped VALUES ('a')")
        .unwrap_err()
        .to_string();
    assert!(error.contains("foreign key mismatch"), "{error}");
}
