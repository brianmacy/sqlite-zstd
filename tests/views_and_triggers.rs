//! Views and triggers that use a table must do the same before `zstd_enable`, after it and after `zstd_disable`.

use rusqlite::{Connection, Result};
use sqlite_zstd::register_functions;

const LONG: &str =
    "a long value that is well over the sixty-four byte threshold, so it is stored compressed";

fn connection(schema: &str) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    register_functions(&conn).unwrap();
    conn.execute_batch(schema).unwrap();
    conn
}

/// Every value of the first column a query returns, or its error.
fn texts(conn: &Connection, sql: &str) -> Result<Vec<String>> {
    conn.prepare(sql)?
        .query_map([], |row| row.get(0))?
        .collect()
}

fn definitions(conn: &Connection) -> Vec<String> {
    let all = "SELECT type || name || tbl_name || sql FROM (SELECT * FROM sqlite_master UNION ALL SELECT * FROM sqlite_temp_master)
               WHERE type IN ('view', 'trigger') ORDER BY 1";
    texts(conn, all).unwrap()
}

/// `check` runs on the plain table, the compressed one, one with a single column plain again, and the plain one again.
fn in_every_state(conn: &Connection, check: impl Fn(&str)) {
    check("before");
    for call in [
        "zstd_enable('t', 'note', 'tag')",
        "zstd_disable('t', 'tag')",
        "zstd_disable('t')",
        "zstd_enable('t', 'note')",
        "zstd_disable('t', 'note')",
    ] {
        texts(conn, &format!("SELECT {call}")).unwrap_or_else(|e| panic!("{call}: {e}"));
        check(call);
    }
}

fn table() -> String {
    format!(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, tag TEXT);
         INSERT INTO t VALUES (1, 'short', 'a'), (2, '{LONG}', 'b');"
    )
}

#[test]
fn views_read_the_text() {
    let conn = connection(&format!(
        "{} CREATE VIEW outer_view AS SELECT note FROM inner_view WHERE id > 0;
         CREATE VIEW inner_view AS SELECT t.id, t.note FROM t -- all of t
         ;
         CREATE VIEW unrelated AS SELECT 't' AS note;
         CREATE TEMP VIEW temporary AS SELECT x.note FROM main.t AS x JOIN inner_view USING (id);",
        table()
    ));
    let before = definitions(&conn);
    in_every_state(&conn, |state| {
        conn.execute(
            "INSERT OR REPLACE INTO t (id, note) VALUES (1, 'short'), (2, ?)",
            [LONG],
        )
        .unwrap();
        for view in ["inner_view", "outer_view", "temporary"] {
            let read = texts(
                &conn,
                &format!("SELECT note FROM {view} ORDER BY length(note)"),
            );
            assert_eq!(read.unwrap(), ["short", LONG], "{view}, {state}");
        }
        assert_eq!(definitions(&conn), before, "{state}");
    });
}

#[test]
fn triggers_on_other_tables_and_views_use_the_text() {
    let conn = connection(&format!(
        "{} CREATE TABLE source (id INTEGER, note TEXT); CREATE TABLE log (note TEXT);
         CREATE VIEW v AS SELECT id, note FROM t;
         CREATE TRIGGER copy AFTER INSERT ON source BEGIN
           INSERT OR REPLACE INTO t (id, note) VALUES (new.id, new.note);
           INSERT INTO log SELECT note FROM t WHERE id = new.id;
         END;
         CREATE TRIGGER write_view INSTEAD OF INSERT ON v BEGIN
           INSERT OR REPLACE INTO t (id, note) VALUES (new.id, new.note);
         END;
         CREATE TEMP TRIGGER temporary AFTER DELETE ON source BEGIN
           INSERT INTO log SELECT 'deleted ' || note FROM t WHERE id = old.id;
         END;
         CREATE TEMP TRIGGER temporary_view INSTEAD OF DELETE ON v BEGIN
           DELETE FROM t WHERE id = old.id;
         END;",
        table()
    ));
    let before = definitions(&conn);
    in_every_state(&conn, |state| {
        conn.execute_batch(&format!(
            "DELETE FROM log; INSERT INTO source VALUES (3, '{LONG}'); DELETE FROM source;
             INSERT INTO v VALUES (4, 'through the view'); INSERT INTO log SELECT note FROM v WHERE id = 4;
             DELETE FROM v WHERE id = 4; INSERT INTO log SELECT count(*) FROM t WHERE id = 4;"
        ))
        .unwrap_or_else(|e| panic!("{state}: {e}"));
        let deleted = format!("deleted {LONG}");
        assert_eq!(
            texts(&conn, "SELECT note FROM log ORDER BY rowid").unwrap(),
            [LONG, &deleted, "through the view", "0"],
            "{state}"
        );
        assert_eq!(definitions(&conn), before, "{state}");
    });
}

#[test]
fn a_trigger_on_the_table_keeps_working() {
    let conn = connection(&format!(
        "{} CREATE TABLE log (note TEXT); CREATE VIEW v AS SELECT id, note FROM t;
         CREATE TRIGGER added AFTER INSERT ON t WHEN new.id > 2 BEGIN
           INSERT INTO log VALUES ('added ' || new.id || ' new.note');
           UPDATE t SET tag = 'seen' WHERE id = new.id;
         END;
         CREATE TRIGGER changed AFTER UPDATE OF note ON t BEGIN
           INSERT INTO log VALUES (zstd_decompress_marked(new.note));
         END;",
        table()
    ));
    in_every_state(&conn, |state| {
        conn.execute_batch(&format!(
            "DELETE FROM log; INSERT INTO t (id, note) VALUES (3, 'x'); UPDATE t SET note = '{LONG}' WHERE id = 3;"
        ))
        .unwrap_or_else(|e| panic!("{state}: {e}"));
        assert_eq!(
            texts(&conn, "SELECT tag FROM t WHERE id = 3").unwrap(),
            ["seen"]
        );
        conn.execute_batch("DELETE FROM t WHERE id = 3").unwrap();
        assert_eq!(
            texts(&conn, "SELECT note FROM log ORDER BY rowid").unwrap(),
            ["added 3 new.note", LONG],
            "{state}"
        );
    });
}

#[test]
fn a_trigger_that_would_see_the_compressed_value_is_refused() {
    let when = |use_of: &str| {
        format!(
            "{} CREATE TABLE log (note TEXT); CREATE TRIGGER \"the trigger\" AFTER UPDATE ON t {use_of};",
            table()
        )
    };
    for use_of in [
        "BEGIN INSERT INTO log VALUES (new.note); END",
        "BEGIN INSERT INTO log VALUES (upper(OLD . /* old */ \"Note\")); END",
        "BEGIN INSERT INTO log SELECT [new].[note]; END",
        "WHEN new.id > 0 AND old.`note` IS NOT NULL BEGIN SELECT 1; END",
        "BEGIN INSERT INTO log VALUES (zstd_decompress_marked(new.note) || new.note); END",
    ] {
        let conn = connection(&when(use_of));
        let before = definitions(&conn);
        for call in ["zstd_enable('t', 'note')", "zstd_enable('t')"] {
            let error = texts(&conn, &format!("SELECT {call}"))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("trigger 'the trigger' uses compressed column 'note'"),
                "{use_of}: {error}"
            );
            assert_eq!(definitions(&conn), before);
            assert_eq!(texts(&conn, "SELECT note FROM t").unwrap().len(), 2);
        }
        texts(&conn, "SELECT zstd_enable('t', 'tag')").unwrap();
    }
}

/// Objects made while the table was compressed may name the stored table.
#[test]
fn disable_moves_what_uses_the_stored_table() {
    let conn = connection(&format!(
        "{} SELECT zstd_enable('t', 'note');
         CREATE TABLE child (id INTEGER REFERENCES t (id), stored INTEGER REFERENCES _zstd_t (id));
         CREATE VIEW both AS SELECT a.id, zstd_decompress_marked(a.note) AS note FROM _zstd_t a JOIN t USING (id);
         CREATE TABLE log (note TEXT);
         CREATE TRIGGER added AFTER INSERT ON _zstd_t BEGIN
           INSERT INTO log SELECT '_zstd_t ' || both.note FROM both JOIN t USING (id) WHERE id = new.id;
         END;
         SELECT zstd_disable('t');
         PRAGMA foreign_keys = ON;
         INSERT INTO t VALUES (3, 'three', 'c'); INSERT INTO child VALUES (3, 3);",
        table()
    ));
    assert_eq!(
        texts(&conn, "SELECT note FROM both WHERE id = 3").unwrap(),
        ["three"]
    );
    assert_eq!(
        texts(&conn, "SELECT note FROM log").unwrap(),
        ["_zstd_t three"]
    );
    for child in ["(4, 3)", "(3, 4)"] {
        assert!(
            conn.execute_batch(&format!("INSERT INTO child VALUES {child}"))
                .is_err()
        );
    }
}

#[test]
fn a_failed_disable_changes_nothing() {
    let conn = connection(&format!(
        "{} CREATE VIEW v AS SELECT note FROM t; CREATE TEMP VIEW w AS SELECT note FROM t;
         SELECT zstd_enable('t', 'note'); UPDATE t SET note = x'ff' WHERE id = 1;",
        table()
    ));
    let before = definitions(&conn);
    assert!(texts(&conn, "SELECT zstd_disable('t')").is_err());
    assert_eq!(definitions(&conn), before);
    for view in ["v", "w"] {
        assert_eq!(
            texts(
                &conn,
                &format!("SELECT note FROM {view} WHERE length(note) > 1")
            )
            .unwrap(),
            [LONG]
        );
    }
}

/// Earlier versions left views on the stored table. Disabling and enabling repairs them (KNOWN_ISSUES.md).
#[test]
fn a_view_from_an_earlier_version_is_repaired() {
    let conn = connection(&format!(
        "{} SELECT zstd_enable('t', 'note'); CREATE VIEW v AS SELECT note FROM \"_zstd_t\";
         SELECT zstd_disable('t'); SELECT zstd_enable('t', 'note'); UPDATE t SET note = note;",
        table()
    ));
    assert_eq!(texts(&conn, "SELECT note FROM v").unwrap(), ["short", LONG]);
}

/// A temporary table of the same name does not take over a trigger that is made again.
#[test]
fn a_trigger_stays_with_its_table() {
    let conn = connection(&format!(
        "{} CREATE TABLE source (id INTEGER); CREATE TABLE log (note TEXT);
         CREATE TRIGGER copy AFTER INSERT ON source BEGIN INSERT INTO log SELECT note FROM t WHERE id = new.id; END;
         CREATE TEMP TABLE source (id INTEGER);",
        table()
    ));
    in_every_state(&conn, |state| {
        conn.execute_batch("UPDATE t SET note = note; DELETE FROM log; INSERT INTO temp.source VALUES (1); INSERT INTO main.source VALUES (2);")
            .unwrap();
        assert_eq!(
            texts(&conn, "SELECT note FROM log").unwrap(),
            [LONG],
            "{state}"
        );
    });
}

/// Known limit (KNOWN_ISSUES.md): what a trigger on the table reads from the table by name is the stored value.
#[test]
fn a_trigger_on_the_table_reads_stored_values_by_name() {
    let conn = connection(&format!(
        "{} CREATE TABLE log (note);
         CREATE TRIGGER added AFTER INSERT ON t BEGIN INSERT INTO log SELECT note FROM t WHERE id = new.id; END;
         SELECT zstd_enable('t', 'note'); INSERT INTO t (id, note) VALUES (3, '{LONG}');",
        table()
    ));
    let read = "SELECT typeof(note) || zstd_decompress_marked(note) FROM log";
    assert_eq!(texts(&conn, read).unwrap(), [format!("blob{LONG}")]);
}

/// What a compressed table cannot do for a view or trigger that works is an error, and changes nothing.
#[test]
fn a_view_or_trigger_that_would_stop_working_is_refused() {
    for (definition, expected) in [
        (
            "TRIGGER x AFTER INSERT ON source BEGIN INSERT INTO d (note) VALUES (new.note); END",
            "trigger 'x' inserts into 'd' without column 'status'",
        ),
        (
            "TEMP TRIGGER x AFTER INSERT ON source BEGIN REPLACE INTO \"D\" (id) SELECT 1; END",
            "trigger 'x' inserts into 'd' without column 'status'",
        ),
        (
            "TRIGGER x AFTER INSERT ON source BEGIN
               INSERT INTO d (id, note, status) VALUES (1, new.note, '') ON CONFLICT (id) DO UPDATE SET note = '';
             END",
            "trigger 'x' would no longer work: UPSERT not implemented",
        ),
        (
            "TRIGGER x AFTER UPDATE OF note ON source BEGIN SELECT up FROM d; END",
            "trigger 'x' would no longer work: no such column: up",
        ),
        (
            "TEMP TRIGGER x BEFORE UPDATE ON main.source BEGIN SELECT up FROM d; END",
            "trigger 'x' would no longer work: no such column: up",
        ),
        (
            "TRIGGER x INSTEAD OF DELETE ON all_d BEGIN SELECT up FROM d; END",
            "trigger 'x' would no longer work: no such column: up",
        ),
        (
            "VIEW x AS SELECT up FROM d",
            "view 'x' would no longer work: no such column: up",
        ),
        (
            "VIEW x AS SELECT note FROM d INDEXED BY by_status WHERE status = 'open'",
            "view 'x' would no longer work: no such index: by_status",
        ),
    ] {
        let conn = connection(&format!(
            "CREATE TABLE d (id INTEGER PRIMARY KEY, note TEXT, status TEXT DEFAULT 'open', other TEXT DEFAULT NULL,
                             up TEXT AS (upper(note)));
             CREATE INDEX by_status ON d (status); INSERT INTO d (note) VALUES ('a');
             CREATE TABLE source (note TEXT); CREATE VIEW all_d AS SELECT id, note FROM d;
             CREATE {definition};"
        ));
        let before = definitions(&conn);
        let error = texts(&conn, "SELECT zstd_enable('d', 'note')")
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{definition}: {error}");
        assert_eq!(definitions(&conn), before, "{definition}");
        assert_eq!(texts(&conn, "SELECT up FROM d").unwrap(), ["A"]);
    }
}

#[test]
fn a_trigger_that_names_the_columns_with_defaults_works() {
    let conn = connection(
        "CREATE TABLE d (id INTEGER PRIMARY KEY, note TEXT, status TEXT DEFAULT 'open');
         CREATE TABLE source (note TEXT);
         CREATE TRIGGER named AFTER INSERT ON source BEGIN INSERT INTO d (note, [Status]) VALUES (new.note, 'x'); END;
         CREATE TRIGGER all_columns AFTER INSERT ON source BEGIN INSERT INTO d VALUES (NULL, new.note, 'y'); END;
         CREATE TRIGGER own AFTER DELETE ON d BEGIN INSERT INTO d (note) VALUES ('own'); END;
         SELECT zstd_enable('d', 'note'); INSERT INTO source VALUES ('a'); DELETE FROM d WHERE status = 'x';",
    );
    assert_eq!(
        texts(&conn, "SELECT note || status FROM d ORDER BY 1").unwrap(),
        ["ay", "ownopen"]
    );
}

/// A temporary table of the same name takes the inserts of a temporary trigger.
#[test]
fn a_trigger_that_uses_another_table_of_the_name_is_no_obstacle() {
    let conn = connection(
        "ATTACH ':memory:' AS aux; CREATE TABLE aux.d (note TEXT); CREATE TABLE source (note TEXT);
         CREATE TABLE d (note TEXT, status TEXT DEFAULT 'open'); CREATE TABLE log (note TEXT);
         CREATE TEMP TRIGGER other AFTER INSERT ON aux.d BEGIN INSERT INTO log VALUES (new.note); END;
         SELECT zstd_enable('d', 'note'); INSERT INTO aux.d VALUES ('a'); SELECT zstd_disable('d');
         CREATE TEMP TABLE d (note TEXT, status TEXT DEFAULT 'temporary');
         CREATE TEMP TRIGGER inserts AFTER INSERT ON source BEGIN INSERT INTO d (note) VALUES (new.note); END;
         CREATE TEMP TRIGGER own AFTER INSERT ON d BEGIN INSERT INTO log VALUES (new.note); END;
         SELECT zstd_enable('d', 'note'); INSERT INTO source VALUES ('b');",
    );
    assert_eq!(texts(&conn, "SELECT note FROM log").unwrap(), ["a", "b"]);
    assert_eq!(
        texts(&conn, "SELECT status FROM temp.d").unwrap(),
        ["temporary"]
    );
}

/// A view that did not work before does not stop `zstd_disable`.
#[test]
fn disable_leaves_a_broken_view_as_it_is() {
    let conn = connection(&format!(
        "{} SELECT zstd_enable('t', 'note'); CREATE VIEW broken AS SELECT x FROM missing;
         CREATE VIEW quoted AS SELECT zstd_decompress_marked(note) AS note FROM '_zstd_t';",
        table()
    ));
    texts(&conn, "SELECT zstd_disable('t')").unwrap();
    assert_eq!(
        texts(&conn, "SELECT note FROM quoted").unwrap(),
        ["short", LONG]
    );
    assert!(texts(&conn, "SELECT * FROM broken").is_err());
}

/// SQLite reads a table name in single quotes after a comma too. Such a view is not moved, so it is an error.
#[test]
fn disable_refuses_to_break_a_view() {
    let conn = connection(&format!(
        "{} SELECT zstd_enable('t', 'note'); CREATE TABLE one (x);
         CREATE VIEW v AS SELECT tag FROM one, '_zstd_t';",
        table()
    ));
    let error = texts(&conn, "SELECT zstd_disable('t')")
        .unwrap_err()
        .to_string();
    assert!(error.contains("view 'v' would no longer work"), "{error}");
    assert!(texts(&conn, "SELECT tag FROM v").unwrap().is_empty());
    assert_eq!(texts(&conn, "SELECT note FROM t").unwrap(), ["short", LONG]);
}

#[test]
fn triggers_keep_their_order() {
    let conn = connection(&format!(
        "{} CREATE TABLE source (id INTEGER); CREATE TABLE log (note TEXT);
         CREATE TRIGGER a AFTER INSERT ON source BEGIN INSERT INTO log VALUES ('a'); END;
         CREATE TRIGGER b AFTER INSERT ON source BEGIN INSERT INTO log SELECT 'b' FROM t WHERE id = 1; END;
         CREATE TRIGGER c AFTER INSERT ON source BEGIN INSERT INTO log VALUES ('c'); END;",
        table()
    ));
    let order = || {
        conn.execute_batch("DELETE FROM log; INSERT INTO source VALUES (1);")
            .unwrap();
        texts(&conn, "SELECT note FROM log ORDER BY rowid").unwrap()
    };
    let before = order();
    in_every_state(&conn, |state| assert_eq!(order(), before, "{state}"));
}

#[test]
fn views_and_triggers_work_without_a_trusted_schema() {
    let conn = connection(&format!(
        "PRAGMA trusted_schema = OFF; {} CREATE TABLE source (note TEXT); CREATE TABLE log (note TEXT);
         CREATE VIEW v AS SELECT note FROM t WHERE id = 1;
         CREATE TRIGGER copy AFTER INSERT ON source BEGIN UPDATE t SET note = new.note WHERE id = 1; END;
         CREATE TRIGGER own AFTER UPDATE ON t BEGIN INSERT INTO log VALUES (zstd_decompress_marked(new.note)); END;",
        table()
    ));
    in_every_state(&conn, |state| {
        conn.execute_batch(&format!(
            "DELETE FROM log; INSERT INTO source VALUES ('{LONG}');"
        ))
        .unwrap_or_else(|e| panic!("{state}: {e}"));
        for from in ["v", "log"] {
            assert_eq!(
                texts(&conn, &format!("SELECT note FROM {from}")).unwrap(),
                [LONG]
            );
        }
    });
}
