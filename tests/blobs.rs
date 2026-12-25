//! A BLOB in a compressed column is stored as it is. One that would be read as a damaged compressed value is refused,
//! or it could never be read again.

use rusqlite::limits::Limit;
use rusqlite::types::Value;
use rusqlite::{Connection, ErrorCode, params};
use sqlite_zstd::register_functions;

const TABLES: [&str; 2] = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, other TEXT);",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, other TEXT) WITHOUT ROWID;",
];

fn open(schema: &str) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn.execute_batch(&format!(
        "{schema} INSERT INTO t VALUES (1, 'first', NULL); SELECT zstd_enable('t', 'note');"
    ))
    .unwrap();
    conn
}

fn value(conn: &Connection, sql: &str) -> Value {
    conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// `01` and a compressed frame of `length` letters.
fn marked(length: usize) -> Vec<u8> {
    let frame = zstd::encode_all(&vec![b'a'; length][..], 3).unwrap();
    [&[1u8][..], &frame].concat()
}

#[test]
fn a_blob_that_would_be_read_as_a_damaged_value_is_refused() {
    let whole = marked(1000);
    let damaged = whole[..whole.len() - 3].to_vec();
    let not_text = [
        &[1u8][..],
        &zstd::encode_all(&[0xff_u8, 0xfe][..], 3).unwrap(),
    ]
    .concat();
    for blob in [damaged, not_text, vec![1, 0x28, 0xb5, 0x2f, 0xfd]] {
        for schema in TABLES {
            for statement in [
                "INSERT INTO t (id, note) VALUES (2, ?)",
                "INSERT OR IGNORE INTO t (id, note) VALUES (2, ?)",
                "INSERT OR REPLACE INTO t (id, note) VALUES (1, ?)",
                "UPDATE t SET note = ?",
                "UPDATE OR IGNORE t SET note = ?",
            ] {
                let conn = open(schema);
                let error = conn.execute(statement, [&blob]).unwrap_err().to_string();
                assert!(
                    error.contains("cannot store this BLOB in compressed column 'note'"),
                    "{statement}: {error}"
                );
                let all = "SELECT group_concat(id || note) FROM t";
                assert_eq!(value(&conn, all), Value::Text("1first".into()));
            }
            // A column that is not compressed takes anything
            let conn = open(schema);
            conn.execute("UPDATE t SET other = ?", [&blob]).unwrap();
            assert_eq!(
                value(&conn, "SELECT other FROM t"),
                Value::Blob(blob.clone())
            );
        }
    }
}

#[test]
fn other_blobs_are_kept() {
    for blob in [
        vec![],
        vec![0xff, 0x41],
        vec![0, 0xff],
        vec![1, 0xff],
        vec![2, 0xff],
    ] {
        for schema in TABLES {
            let conn = open(schema);
            conn.execute("INSERT INTO t (id, note) VALUES (2, ?)", [&blob])
                .unwrap();
            conn.execute("UPDATE t SET note = ? WHERE id = 1", [&blob])
                .unwrap();
            conn.execute("UPDATE t SET note = note", []).unwrap();
            for id in [1, 2] {
                let read = value(&conn, &format!("SELECT note FROM t WHERE id = {id}"));
                assert_eq!(read, Value::Blob(blob.clone()));
            }
        }
    }
}

#[test]
fn a_blob_longer_than_the_limit_is_refused() {
    let conn = open(TABLES[0]);
    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 1000).unwrap();
    conn.execute("UPDATE t SET note = ?", [marked(1000)])
        .unwrap();
    let error = conn.execute("UPDATE t SET note = ?", [marked(1001)]);
    let code = error.unwrap_err().sqlite_error_code();
    assert_eq!(code, Some(ErrorCode::TooBig));
}

/// A value copied from the stored table of another compressed table keeps its meaning (KNOWN_ISSUES.md).
#[test]
fn a_stored_value_can_be_copied() {
    let conn = open(TABLES[0]);
    let long = "a".repeat(1000);
    for (blob, text) in [
        (marked(1000), long.as_str()),
        (b"\0text".to_vec(), "text"),
        (vec![0], ""),
    ] {
        conn.execute("UPDATE t SET note = ?", [&blob]).unwrap();
        assert_eq!(value(&conn, "SELECT note FROM t"), Value::Text(text.into()));
    }
}

/// Known differences (KNOWN_ISSUES.md): a BLOB of valid UTF-8 comes back as text, and `zstd_disable` cannot convert a
/// BLOB.
#[test]
fn a_blob_of_text_is_read_as_text() {
    let conn = open(TABLES[0]);
    conn.execute("UPDATE t SET note = ?", params![b"text"])
        .unwrap();
    assert_eq!(
        value(&conn, "SELECT note FROM t"),
        Value::Text("text".into())
    );
    let disabled = conn.query_row("SELECT zstd_disable('t')", [], |_| Ok(()));
    assert!(disabled.is_err());
    conn.execute_batch("UPDATE t SET note = CAST(note AS TEXT); SELECT zstd_disable('t');")
        .unwrap();
    assert_eq!(
        value(&conn, "SELECT note FROM t"),
        Value::Text("text".into())
    );
}

/// KNOWN_ISSUES.md: BLOBs that were in the column before it was compressed.
#[test]
fn a_blob_from_before_is_not_checked() {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT);
         INSERT INTO t VALUES (1, x'0061'), (2, x'0128b52ffd');
         SELECT zstd_enable('t');",
    )
    .unwrap();
    let read = |id: i64| {
        conn.query_row("SELECT note FROM t WHERE id = ?", [id], |row| {
            row.get::<_, Value>(0)
        })
    };
    assert_eq!(read(1).unwrap(), Value::Text("a".into()));
    assert!(read(2).is_err());
    let found = "SELECT count(*) FROM _zstd_t WHERE typeof(note) = 'blob'";
    assert_eq!(value(&conn, found), Value::Integer(2));
}
