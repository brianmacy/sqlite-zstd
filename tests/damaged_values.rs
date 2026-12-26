//! A damaged or crafted compressed value must give an error. A small one can decompress to a huge one: that must stop at
//! SQLite's own limit on the size of a value.

use rusqlite::ffi::{self, ErrorCode};
use rusqlite::limits::Limit;
use rusqlite::{Connection, Error};
use sqlite_zstd::register_functions;

const LIMIT: i32 = 1_000_000;

fn open() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, LIMIT).unwrap();
    conn
}

fn compressed(length: usize) -> Vec<u8> {
    zstd::encode_all(&vec![b'a'; length][..], 3).unwrap()
}

fn marked(length: usize) -> Vec<u8> {
    [&[1u8][..], &compressed(length)].concat()
}

/// Damaged after the limit: only reported as too big when decompression stops there.
fn damaged_after_limit() -> Vec<u8> {
    // Random letters out of four: the frame stays under the limit, and each quarter of it holds a quarter of the text
    let mut state = 1u32;
    let text: Vec<u8> = std::iter::repeat_with(|| {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        b'a' + (state >> 24) as u8 % 4
    })
    .take(LIMIT as usize * 2)
    .collect();
    let mut frame = zstd::encode_all(&text[..], 3).unwrap();
    frame.truncate(frame.len() * 3 / 4);
    frame
}

fn is_too_big(result: rusqlite::Result<i64>) -> bool {
    matches!(
        result,
        Err(Error::SqliteFailure(
            ffi::Error {
                code: ErrorCode::TooBig,
                ..
            },
            _
        ))
    )
}

#[test]
fn functions_stop_at_the_limit() {
    let conn = open();
    for (function, blob) in [
        ("zstd_decompress", compressed as fn(usize) -> Vec<u8>),
        ("zstd_decompress_marked", marked),
    ] {
        let length = |value: Vec<u8>| {
            conn.query_row(&format!("SELECT length({function}(?))"), [value], |r| {
                r.get(0)
            })
        };
        assert_eq!(length(blob(LIMIT as usize)).unwrap(), i64::from(LIMIT));
        assert!(is_too_big(length(blob(LIMIT as usize + 1))), "{function}");
    }
    let stopped = conn.query_row(
        "SELECT length(zstd_decompress(?))",
        [damaged_after_limit()],
        |r| r.get(0),
    );
    assert!(is_too_big(stopped));
}

#[test]
fn a_table_stops_at_the_limit() {
    let conn = open();
    conn.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, c TEXT); INSERT INTO t VALUES (1, 'x'), (2, 'y');",
    )
    .unwrap();
    conn.query_row("SELECT zstd_enable('t', 'c')", [], |_| Ok(()))
        .unwrap();
    for (id, length) in [(1, LIMIT as usize), (2, LIMIT as usize + 1)] {
        conn.execute(
            "UPDATE _zstd_t SET c = ? WHERE id = ?",
            rusqlite::params![marked(length), id],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO _zstd_t VALUES (3, ?)",
        [[&[1u8][..], &damaged_after_limit()].concat()],
    )
    .unwrap();
    let length = |id: i64| {
        conn.query_row("SELECT length(c) FROM t WHERE id = ?", [id], |r| {
            r.get::<_, i64>(0)
        })
    };
    assert_eq!(length(1).unwrap(), i64::from(LIMIT));
    for id in [2, 3] {
        // SQLITE_TOOBIG would tell the caller that a value it passed is too long
        let error = length(id).unwrap_err();
        assert_eq!(error.sqlite_error_code(), Some(ErrorCode::Unknown));
        let text = error.to_string();
        assert!(
            text.contains("stored value of column 'c' is damaged: it decompresses to more"),
            "{text}"
        );
    }
}

#[test]
fn a_damaged_value_is_an_error() {
    let conn = open();
    conn.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, c TEXT); INSERT INTO t VALUES (1, 'x');",
    )
    .unwrap();
    conn.query_row("SELECT zstd_enable('t', 'c')", [], |_| Ok(()))
        .unwrap();
    let read = |stored: &[u8]| {
        conn.execute("UPDATE _zstd_t SET c = ?", [stored]).unwrap();
        conn.query_row("SELECT c FROM t", [], |r| {
            r.get::<_, rusqlite::types::Value>(0)
        })
    };
    let whole = marked(1000);
    assert!(read(&whole).is_ok());
    assert!(read(&whole[..whole.len() - 3]).is_err());
    // Not compressed by this extension: returned as it is
    let blob = vec![1, 0xFF, 0xFE];
    assert_eq!(read(&blob).unwrap(), rusqlite::types::Value::Blob(blob));
}
