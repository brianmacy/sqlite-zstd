//! Keeps views and triggers on the compressed table when the table under it is renamed.
//!
//! `ALTER TABLE ... RENAME` makes every view and trigger that uses the table follow it to its new name. After
//! `zstd_enable` they would read the stored table, whose values are compressed.

use rusqlite::{Connection, Result};

use crate::sql_name::{quoted, quoted_table};
use crate::sql_text::{Token, rename, tokens};

/// A view or trigger.
#[derive(Clone)]
pub(crate) struct Dependent {
    database: &'static str,
    kind: String,
    name: String,
    /// The table or view that a trigger is on
    table: String,
    sql: String,
}

impl Dependent {
    fn is_same_object(&self, other: &Self) -> bool {
        (self.database, &self.kind, &self.name) == (other.database, &other.kind, &other.name)
    }

    fn is_trigger_on(&self, table: &str) -> bool {
        self.kind == "trigger" && self.table.eq_ignore_ascii_case(table)
    }

    /// Dropping a view drops its triggers too, so this one may be gone already.
    fn drop(&self, conn: &Connection) -> Result<()> {
        let name = quoted_table(self.database, &self.name);
        conn.execute(&format!("DROP {} IF EXISTS {name}", self.kind), [])?;
        Ok(())
    }

    /// The stored definition starts with `CREATE VIEW` or `CREATE TRIGGER` and the name, without the database: then a
    /// temporary table of the same name could take over a trigger.
    fn create(&self, conn: &Connection) -> Result<()> {
        let start = format!("CREATE {} ", self.kind.to_uppercase());
        let definition = self.sql.strip_prefix(&start).ok_or_else(|| {
            rusqlite::Error::ModuleError(format!(
                "unexpected definition of {} '{}'",
                self.kind, self.name
            ))
        })?;
        let sql = format!("{start}{}.{definition}", quoted(self.database));
        conn.execute(&sql, [])?;
        Ok(())
    }
}

/// All views and triggers that can use a table in main, each view before its triggers.
pub(crate) fn views_and_triggers(conn: &Connection) -> Result<Vec<Dependent>> {
    let mut found = Vec::new();
    for (database, schema) in [
        ("main", "main.sqlite_master"),
        ("temp", "sqlite_temp_master"),
    ] {
        let mut stmt = conn.prepare(&format!(
            "SELECT type, name, tbl_name, sql FROM {schema} WHERE type IN ('view', 'trigger')
             ORDER BY type DESC, rowid"
        ))?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            found.push(Dependent {
                database,
                kind: row.get(0)?,
                name: row.get(1)?,
                table: row.get(2)?,
                sql: row.get(3)?,
            });
        }
    }
    Ok(found)
}

pub(crate) fn drop_all(conn: &Connection, dependents: &[Dependent]) -> Result<()> {
    dependents.iter().try_for_each(|d| d.drop(conn))
}

/// Creates those that do not exist.
fn create_missing(conn: &Connection, wanted: &[Dependent]) -> Result<()> {
    let present = views_and_triggers(conn)?;
    wanted
        .iter()
        .filter(|d| !present.iter().any(|p| p.is_same_object(d)))
        .try_for_each(|d| d.create(conn))
}

/// Creates views and triggers again as they were, but on `table` where they named `raw_table`.
pub(crate) fn create_on(
    conn: &Connection,
    dependents: &[Dependent],
    raw_table: &str,
    table: &str,
) -> Result<()> {
    let mut moved = dependents.to_vec();
    for dependent in &mut moved {
        dependent.sql = rename(&dependent.sql, raw_table, table);
    }
    create_missing(conn, &moved)
}

/// Undoes what renaming the table did to views and triggers. Triggers on the table itself stay with it: a virtual
/// table cannot have any.
pub(crate) fn restore_all_but_own(
    conn: &Connection,
    before: &[Dependent],
    raw_table: &str,
) -> Result<()> {
    let mut changed = views_and_triggers(conn)?;
    changed.retain(|now| {
        !now.is_trigger_on(raw_table)
            && before
                .iter()
                .any(|old| old.is_same_object(now) && old.sql != now.sql)
    });
    drop_all(conn, &changed)?;
    create_missing(conn, before)
}

/// A trigger on `table`, and the one of `columns` that it uses through `new` or `old`.
pub(crate) fn trigger_that_uses<'a>(
    dependents: &'a [Dependent],
    table: &str,
    columns: &'a [String],
) -> Option<(&'a str, &'a str)> {
    let mut triggers = dependents.iter().filter(|d| d.is_trigger_on(table));
    triggers.find_map(|trigger| {
        let tokens = tokens(&trigger.sql);
        let mut columns = columns.iter();
        columns
            .find(|column| uses_stored_value(&tokens, column))
            .map(|column| (trigger.name.as_str(), column.as_str()))
    })
}

/// Whether a trigger has `new.column` or `old.column` anywhere but in `zstd_decompress_marked(new.column)`.
fn uses_stored_value(tokens: &[Token], column: &str) -> bool {
    tokens.windows(3).enumerate().any(|(at, window)| {
        let [row, dot, name] = window else {
            return false;
        };
        let is_decompressed =
            at >= 2 && tokens[at - 2].is("zstd_decompress_marked") && tokens[at - 1].is("(");
        (row.is("new") || row.is("old")) && dot.is(".") && name.is(column) && !is_decompressed
    })
}
