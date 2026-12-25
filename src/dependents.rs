//! Keeps views and triggers on the compressed table when the table under it is renamed.
//!
//! `ALTER TABLE ... RENAME` makes every view and trigger that uses the table follow it to its new name. After
//! `zstd_enable` they would read the stored table, whose values are compressed.

use rusqlite::{Connection, Result};

use crate::sql_name::{quoted, quoted_table};
use crate::sql_text::{Token, rename, tokens};

/// The statement that starts a trigger, and its table as `CREATE TRIGGER` names it.
struct TriggerOn {
    event: String,
    /// The first column of `UPDATE OF`
    column: Option<String>,
    database: Option<String>,
    table: String,
}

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

    /// Whether this is a trigger on a table in main. A temporary trigger can be on a table of any database.
    fn is_trigger_on(&self, conn: &Connection, table: &str) -> Result<bool> {
        if self.kind != "trigger" || !self.table.eq_ignore_ascii_case(table) {
            return Ok(false);
        }
        if self.database == "main" {
            return Ok(true);
        }
        match self.trigger_on().and_then(|on| on.database) {
            Some(database) => Ok(database.eq_ignore_ascii_case("main")),
            None => Ok(!is_temporary(conn, table)?),
        }
    }

    /// Reads `CREATE TRIGGER name [BEFORE|AFTER|INSTEAD OF] event [OF column, ...] ON [database.]table`.
    fn trigger_on(&self) -> Option<TriggerOn> {
        let tokens = tokens(&self.sql);
        let is_word = |token: &Token, word: &str| token.quote.is_none() && token.is(word);
        let event = (3..tokens.len()).find(|&at| {
            ["INSERT", "UPDATE", "DELETE"]
                .iter()
                .any(|event| is_word(&tokens[at], event))
        })?;
        let on = (event..tokens.len()).find(|&at| is_word(&tokens[at], "ON"))?;
        let has_columns = is_word(tokens.get(event + 1)?, "OF");
        let is_qualified = is_word(tokens.get(on + 2)?, ".");
        let name = |at: usize| tokens.get(at).map(|token| token.text.clone());
        Some(TriggerOn {
            event: tokens[event].text.to_uppercase(),
            column: if has_columns { name(event + 2) } else { None },
            database: if is_qualified { name(on + 1) } else { None },
            table: name(if is_qualified { on + 3 } else { on + 1 })?,
        })
    }

    /// Compiles a statement that uses the view or trigger, which SQLite does not do when it creates one.
    fn compile(&self, conn: &Connection) -> Result<()> {
        let sql = if self.kind == "view" {
            format!("SELECT * FROM {}", quoted_table(self.database, &self.name))
        } else {
            let on = self.trigger_on().ok_or_else(|| {
                rusqlite::Error::ModuleError(format!("cannot read trigger '{}'", self.name))
            })?;
            on.statement(conn, self.database)?
        };
        conn.prepare(&sql).map(|_| ())
    }

    /// Whether these are the same view, or triggers on the same table.
    fn is_with(&self, other: &Self) -> bool {
        self.is_same_object(other)
            || (self.kind == "trigger"
                && (self.database, &self.kind, &self.table)
                    == (other.database, &other.kind, &other.table))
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

impl TriggerOn {
    /// A statement that starts the trigger, which is in `trigger_database`.
    fn statement(&self, conn: &Connection, trigger_database: &str) -> Result<String> {
        let database = match (&self.database, trigger_database) {
            (Some(database), _) => Some(database.as_str()),
            (None, "temp") => None,
            (None, database) => Some(database),
        };
        let table = database.map_or_else(
            || quoted(&self.table),
            |database| quoted_table(database, &self.table),
        );
        Ok(match self.event.as_str() {
            "INSERT" => format!("INSERT INTO {table} DEFAULT VALUES"),
            "DELETE" => format!("DELETE FROM {table}"),
            _ => {
                let column = match &self.column {
                    Some(column) => column.clone(),
                    None => conn.query_row(
                        "SELECT name FROM pragma_table_info(?1, ?2)",
                        (&self.table, database),
                        |row| row.get(0),
                    )?,
                };
                format!("UPDATE {table} SET {} = NULL", quoted(&column))
            }
        })
    }
}

/// Whether a name without a database is the one of a temporary table or view.
fn is_temporary(conn: &Connection, name: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_temp_master
                        WHERE type IN ('table', 'view') AND name = ? COLLATE NOCASE)",
        [name],
        |row| row.get(0),
    )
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

/// Those that work.
pub(crate) fn usable(conn: &Connection, dependents: &[Dependent]) -> Vec<Dependent> {
    let works = |d: &&Dependent| d.compile(conn).is_ok();
    dependents.iter().filter(works).cloned().collect()
}

/// Returns an error that names the first of `dependents` that no longer works.
pub(crate) fn check_usable(
    conn: &Connection,
    dependents: &[Dependent],
) -> std::result::Result<(), String> {
    let present =
        views_and_triggers(conn).map_err(|e| format!("failed to read views and triggers: {e}"))?;
    for now in &present {
        if dependents.iter().any(|before| before.is_same_object(now)) {
            now.compile(conn)
                .map_err(|e| format!("{} '{}' would no longer work: {e}", now.kind, now.name))?;
        }
    }
    Ok(())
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
/// table cannot have any. All triggers of another table are made again if one is, so they keep their order.
pub(crate) fn restore_all_but_own(
    conn: &Connection,
    before: &[Dependent],
    raw_table: &str,
) -> Result<()> {
    let mut others = Vec::new();
    for now in views_and_triggers(conn)? {
        if !now.is_trigger_on(conn, raw_table)? {
            others.push(now);
        }
    }
    let changed: Vec<Dependent> = others
        .iter()
        .filter(|now| {
            before
                .iter()
                .any(|old| old.is_same_object(now) && old.sql != now.sql)
        })
        .cloned()
        .collect();
    others.retain(|now| changed.iter().any(|changed| changed.is_with(now)));
    drop_all(conn, &others)?;
    create_missing(conn, before)
}

/// A trigger on `table`, and the one of `columns` that it uses through `new` or `old`.
pub(crate) fn trigger_that_uses<'a>(
    conn: &Connection,
    dependents: &'a [Dependent],
    table: &str,
    columns: &'a [String],
) -> Result<Option<(&'a str, &'a str)>> {
    for trigger in dependents {
        if trigger.is_trigger_on(conn, table)? {
            let tokens = tokens(&trigger.sql);
            if let Some(column) = columns.iter().find(|c| uses_stored_value(&tokens, c)) {
                return Ok(Some((&trigger.name, column)));
            }
        }
    }
    Ok(None)
}

/// A trigger on another table that inserts into `table` without a value for one of `columns`, and that column.
pub(crate) fn trigger_that_omits<'a>(
    conn: &Connection,
    dependents: &'a [Dependent],
    table: &str,
    columns: &'a [String],
) -> Result<Option<(&'a str, &'a str)>> {
    let is_shadowed = is_temporary(conn, table)?;
    for trigger in dependents.iter().filter(|d| d.kind == "trigger") {
        let inserts_elsewhere = trigger.database == "temp" && is_shadowed;
        if inserts_elsewhere || trigger.is_trigger_on(conn, table)? {
            continue;
        }
        let tokens = tokens(&trigger.sql);
        if let Some(column) = columns.iter().find(|c| omits_column(&tokens, table, c)) {
            return Ok(Some((&trigger.name, column)));
        }
    }
    Ok(None)
}

/// Whether there is an `INTO table (...)` without `column`.
fn omits_column(tokens: &[Token], table: &str, column: &str) -> bool {
    tokens.windows(3).enumerate().any(|(at, window)| {
        let [into, name, open] = window else {
            return false;
        };
        let is_insert = into.quote.is_none() && into.is("INTO") && name.is(table) && open.is("(");
        let mut named = tokens[at + 3..].iter().take_while(|token| !token.is(")"));
        is_insert && !named.any(|token| token.is(column))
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
