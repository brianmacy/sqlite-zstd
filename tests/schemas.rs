//! A compressed table works on the stored table in its own database, whatever tables of the same name an attached or
//! temporary database has, and `zstd_disable` only touches a table that `zstd_enable` made.

use rusqlite::{Connection, Result};
use sqlite_zstd::register_functions;
use tempfile::TempDir;

const LONG: &str =
    "a long value that is well over the sixty-four byte threshold, so it is stored compressed";

fn connection() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn
}

/// Every value of the first column a query returns, or its error.
fn texts(conn: &Connection, sql: &str) -> Result<Vec<String>> {
    conn.prepare(sql)?
        .query_map([], |row| row.get(0))?
        .collect()
}

/// A database with a plain `docs` in main and a compressed one in the attached database `b`.
fn with_attached(main: &str) -> (Connection, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b.db");
    let other = Connection::open(&path).unwrap();
    register_functions(&other).unwrap();
    other
        .execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, tag TEXT);
             INSERT INTO docs (id, body) VALUES (1, 'attached');
             SELECT zstd_enable('docs');",
        )
        .unwrap();
    drop(other);
    let conn = connection();
    conn.execute_batch(main).unwrap();
    conn.execute("ATTACH ? AS b", [path.to_str().unwrap()])
        .unwrap();
    (conn, dir)
}

const PLAIN: &str = "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, tag TEXT);
                     INSERT INTO docs (id, body) VALUES (1, 'main');";

/// Reads, inserts, updates and deletes through `table`.
fn use_table(conn: &Connection, table: &str) -> Vec<String> {
    conn.execute_batch(&format!(
        "INSERT INTO {table} (id, body) VALUES (2, 'two'), (3, '{LONG}');
         UPDATE {table} SET body = body || '!' WHERE id = 1;
         DELETE FROM {table} WHERE id = 2;"
    ))
    .unwrap();
    texts(conn, &format!("SELECT body FROM {table} ORDER BY id")).unwrap()
}

#[test]
fn an_attached_table_uses_its_own_storage() {
    let compressed = format!("{PLAIN} SELECT zstd_enable('docs');");
    for main in ["", PLAIN, &compressed] {
        let (conn, _dir) = with_attached(main);
        let before = (!main.is_empty()).then(|| texts(&conn, "SELECT body FROM main.docs"));
        assert_eq!(use_table(&conn, "b.docs"), ["attached!", LONG], "{main}");
        if let Some(before) = before {
            assert_eq!(
                texts(&conn, "SELECT body FROM main.docs").unwrap(),
                before.unwrap()
            );
            assert_eq!(use_table(&conn, "main.docs"), ["main!", LONG], "{main}");
        }
        let stored = texts(&conn, "SELECT count(*) || '' FROM b._zstd_docs").unwrap();
        assert_eq!(stored, ["2"]);
    }
}

#[test]
fn a_temporary_table_does_not_replace_the_storage() {
    let conn = connection();
    conn.execute_batch(&format!(
        "{PLAIN} SELECT zstd_enable('docs');
         CREATE TEMP TABLE _zstd_docs (id INTEGER PRIMARY KEY, body TEXT);
         CREATE TEMP TABLE _zstd_config (table_name TEXT, column_name TEXT);
         INSERT INTO temp._zstd_docs VALUES (9, 'temporary');"
    ))
    .unwrap();
    assert_eq!(use_table(&conn, "docs"), ["main!", LONG]);
    assert_eq!(
        texts(&conn, "SELECT zstd_columns('docs')").unwrap(),
        ["body, tag"]
    );
    let stats = texts(&conn, "SELECT zstd_stats('docs')").unwrap();
    assert!(stats[0].starts_with("body: 93 -> "), "{stats:?}");
    texts(&conn, "SELECT zstd_disable('docs')").unwrap();
    assert_eq!(
        texts(&conn, "SELECT body FROM main.docs ORDER BY id").unwrap(),
        ["main!", LONG]
    );
    assert_eq!(
        texts(&conn, "SELECT body FROM temp._zstd_docs").unwrap(),
        ["temporary"]
    );
}

#[test]
fn enable_and_disable_change_the_main_database() {
    let conn = connection();
    conn.execute_batch(&format!(
        "{PLAIN} CREATE TEMP TABLE docs (id INTEGER PRIMARY KEY, other TEXT);
         INSERT INTO temp.docs VALUES (1, 'temporary');"
    ))
    .unwrap();
    for call in [
        "zstd_enable('docs', 'body')",
        "zstd_disable('docs', 'body')",
    ] {
        texts(&conn, &format!("SELECT {call}")).unwrap();
        assert_eq!(
            texts(&conn, "SELECT body FROM main.docs").unwrap(),
            ["main"]
        );
        assert_eq!(
            texts(&conn, "SELECT other FROM temp.docs").unwrap(),
            ["temporary"]
        );
    }
}

#[test]
fn disable_leaves_a_plain_table_alone_when_an_attached_one_is_compressed() {
    for call in ["zstd_disable('docs')", "zstd_disable('docs', 'body')"] {
        let (conn, _dir) = with_attached(PLAIN);
        let result = texts(&conn, &format!("SELECT {call}"));
        assert!(result.is_err(), "{call}: {result:?}");
        assert_eq!(
            texts(&conn, "SELECT body FROM main.docs").unwrap(),
            ["main"]
        );
        assert_eq!(
            texts(&conn, "SELECT body FROM b.docs").unwrap(),
            ["attached"]
        );
    }
}

/// Dropping a compressed table leaves `_zstd_docs` and its configuration behind. A table made under the old name is
/// then not a compressed one, and holds the only copy of its rows.
#[test]
fn disable_refuses_a_table_that_took_the_name_of_a_compressed_one() {
    for table in [
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, tag TEXT)",
        "CREATE VIEW docs AS SELECT 1 AS id, 'new' AS body",
        "CREATE VIRTUAL TABLE docs USING zstd(elsewhere, body, id:INTEGER:PK|body:TEXT)",
        "CREATE TABLE docs (id, body, \"USING zstd(_zstd_docs,\" TEXT)",
    ] {
        for columns in ["'body'", "'body', 'tag'"] {
            for call in ["zstd_disable('docs')", "zstd_disable('docs', 'body')"] {
                let conn = connection();
                conn.execute_batch(&format!(
                    "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, tag TEXT);
                     INSERT INTO docs VALUES (1, 'old', 'tag');
                     SELECT zstd_enable('docs', {columns});
                     DROP TABLE docs;
                     CREATE TABLE elsewhere (id INTEGER PRIMARY KEY, body TEXT);
                     {table};"
                ))
                .unwrap();
                if !table.contains("VIEW") {
                    conn.execute("INSERT INTO docs (id, body) VALUES (1, 'new')", [])
                        .unwrap();
                }
                let error = texts(&conn, &format!("SELECT {call}"))
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains("not the compressed table over '_zstd_docs'"),
                    "{table}: {error}"
                );
                assert_eq!(
                    texts(&conn, "SELECT body FROM docs").unwrap(),
                    ["new"],
                    "{table}"
                );
                let kept = "SELECT zstd_decompress_marked(body) FROM _zstd_docs";
                assert_eq!(texts(&conn, kept).unwrap(), ["old"], "{table}");
            }
        }
    }
}

/// However the statement that made the table was written.
#[test]
fn disable_accepts_a_compressed_table_made_by_hand() {
    for name in ["docs", "\"docs\"", "[docs]", "main.docs", "'docs'"] {
        let conn = connection();
        conn.execute_batch(&format!(
            "{PLAIN} SELECT zstd_enable('docs'); DROP TABLE docs;
             CREATE VIRTUAL TABLE IF NOT EXISTS {name} using ZSTD ( _zstd_docs , body|tag, id:INTEGER:PK|body:TEXT|tag:TEXT);
             SELECT zstd_disable('docs');"
        ))
        .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(texts(&conn, "SELECT body FROM docs").unwrap(), ["main"]);
        let left = "SELECT name FROM sqlite_master WHERE name = '_zstd_docs'";
        assert!(texts(&conn, left).unwrap().is_empty());
    }
}

/// The steps in KNOWN_ISSUES.md, "Dropping a Compressed Table".
#[test]
fn storage_left_by_a_dropped_table_can_be_recovered_or_removed() {
    let conn = connection();
    let rows = |table: &str| texts(&conn, &format!("SELECT body FROM {table}")).unwrap();
    conn.execute_batch(&format!(
        "{PLAIN} SELECT zstd_enable('docs'); DROP TABLE docs; SELECT zstd_disable('docs');"
    ))
    .unwrap();
    assert_eq!(rows("docs"), ["main"]);

    conn.execute_batch(
        "SELECT zstd_enable('docs'); DROP TABLE docs;
         CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT); INSERT INTO docs VALUES (2, 'new');",
    )
    .unwrap();
    assert!(texts(&conn, "SELECT zstd_enable('docs')").is_err());
    conn.execute_batch("ALTER TABLE docs RENAME TO docs_new; SELECT zstd_disable('docs');")
        .unwrap();
    assert_eq!(
        (rows("docs"), rows("docs_new")),
        (vec!["main".into()], vec!["new".into()])
    );

    conn.execute_batch(
        "SELECT zstd_enable('docs'); DROP TABLE docs;
         DROP TABLE _zstd_docs; DELETE FROM _zstd_config WHERE table_name = 'docs';
         ALTER TABLE docs_new RENAME TO docs; SELECT zstd_enable('docs');",
    )
    .unwrap();
    assert_eq!(rows("docs"), ["new"]);
}
