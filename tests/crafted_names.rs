//! Names read from the database file (table definitions and the config table) must stay names: a quote inside one
//! must not end it and let the rest run as SQL.

use rusqlite::Connection;

const MARKER: &str = "ran-as-sql";

fn connection() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    sqlite_zstd::register_functions(&conn).unwrap();
    conn.execute_batch(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);
         INSERT INTO docs VALUES (1, 'plain');",
    )
    .unwrap();
    conn
}

/// Every value of the first text column a query returns, or its error.
fn texts(conn: &Connection, sql: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare(sql)?
        .query_map([], |row| row.get(0))?
        .collect()
}

#[test]
fn a_quote_in_the_underlying_table_name_is_an_error() {
    let conn = connection();
    let created = conn.execute_batch(&format!(
        r#"CREATE VIRTUAL TABLE t USING zstd(
             docs" WHERE 0 UNION ALL SELECT 1, '{MARKER}' FROM (SELECT 1) AS "z, body, id:INTEGER|body:TEXT)"#
    ));
    let read = created.and_then(|()| texts(&conn, "SELECT body FROM t"));
    assert!(read.is_err(), "{read:?}");
}

/// With the quote ending the name, `"body" "x"` is column `body` with an alias.
#[test]
fn a_quote_in_a_column_name_is_an_error() {
    let conn = connection();
    let created = conn.execute_batch(
        r#"CREATE VIRTUAL TABLE t USING zstd(docs, none, id:INTEGER|body" "x:TEXT)"#,
    );
    let read =
        created.and_then(|()| conn.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)));
    assert!(read.is_err(), "{read:?}");
}

#[test]
fn a_quote_in_a_configured_column_name_is_an_error() {
    let conn = connection();
    conn.query_row("SELECT zstd_enable('docs')", [], |_| Ok(()))
        .unwrap();
    // Only runs if the quote ends the name: then the statistics count its 1000 bytes.
    conn.execute(
        "UPDATE _zstd_config SET column_name = ?",
        [r#"body" || hex(zeroblob(500)) || ""#],
    )
    .unwrap();

    for call in ["zstd_stats('docs')", "zstd_disable('docs')"] {
        let result = texts(&conn, &format!("SELECT {call}"));
        assert!(result.is_err(), "{call}: {result:?}");
    }
    assert_eq!(texts(&conn, "SELECT body FROM docs").unwrap(), ["plain"]);
}

#[test]
fn a_quote_in_a_table_argument_does_not_end_the_name() {
    let conn = connection();
    conn.query_row("SELECT zstd_enable('docs')", [], |_| Ok(()))
        .unwrap();
    let name = r#"docs" WHERE 0 --"#;
    conn.execute("UPDATE _zstd_config SET table_name = ?", [name])
        .unwrap();
    let result = conn.query_row("SELECT zstd_stats(?)", [name], |row| {
        row.get::<_, String>(0)
    });
    assert!(result.is_err(), "{result:?}");
}

#[test]
fn a_column_name_with_a_quote_reads_and_writes() {
    let conn = connection();
    conn.execute_batch(
        r#"CREATE TABLE _raw (id INTEGER PRIMARY KEY, "a""b""c" TEXT);
           CREATE VIRTUAL TABLE quoted USING zstd(_raw, a"b"c, id:INTEGER:PK|a"b"c:TEXT);
           INSERT INTO quoted VALUES (1, 'one'), (2, 'two');
           UPDATE quoted SET "a""b""c" = 'changed' WHERE id = 2;
           DELETE FROM quoted WHERE id = 1;"#,
    )
    .unwrap();
    assert_eq!(
        texts(&conn, r#"SELECT "a""b""c" FROM quoted"#).unwrap(),
        ["changed"]
    );
}

/// A view or trigger in the file must not be able to call the functions that change or inspect tables.
#[test]
fn management_functions_are_refused_inside_a_view() {
    let conn = connection();
    conn.query_row("SELECT zstd_enable('docs')", [], |_| Ok(()))
        .unwrap();
    for call in [
        "zstd_enable('docs')",
        "zstd_disable('docs')",
        "zstd_columns('docs')",
        "zstd_stats('docs')",
    ] {
        conn.execute_batch(&format!(
            "DROP VIEW IF EXISTS v; CREATE VIEW v AS SELECT {call} AS result;"
        ))
        .unwrap();
        let error = texts(&conn, "SELECT result FROM v")
            .unwrap_err()
            .to_string();
        assert!(error.contains("unsafe use of"), "{call}: {error}");
    }
}

#[test]
fn a_compressed_table_works_with_an_untrusted_schema() {
    let conn = connection();
    conn.execute_batch("PRAGMA trusted_schema = OFF").unwrap();
    conn.query_row("SELECT zstd_enable('docs')", [], |_| Ok(()))
        .unwrap();
    conn.execute_batch(
        "INSERT INTO docs VALUES (2, 'two'), (3, 'three');
         UPDATE docs SET body = 'changed' WHERE id = 2;
         DELETE FROM docs WHERE id = 3;",
    )
    .unwrap();
    assert_eq!(
        texts(&conn, "SELECT body FROM docs ORDER BY id").unwrap(),
        ["plain", "changed"]
    );
    conn.query_row("SELECT zstd_disable('docs')", [], |_| Ok(()))
        .unwrap();
    assert_eq!(
        texts(&conn, "SELECT body FROM docs ORDER BY id").unwrap(),
        ["plain", "changed"]
    );
}
