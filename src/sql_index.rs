//! The indexes of a table, read with PRAGMA statements: unlike the `pragma_index_list` functions, a table in the database
//! file cannot take their name.

use rusqlite::{Connection, Result};

use crate::sql_name::quoted;

/// One key term of an index.
pub(crate) struct IndexTerm {
    /// None for an expression or the rowid
    pub column: Option<String>,
    pub collation: String,
}

/// The name of the index of a table's primary key. None if it has no primary key, or an `INTEGER PRIMARY KEY` that is
/// its rowid.
pub(crate) fn primary_key_index(
    conn: &Connection,
    database: &str,
    table: &str,
) -> Result<Option<String>> {
    let sql = format!("PRAGMA {}.index_list({})", quoted(database), quoted(table));
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>("origin")? == "pk" {
            return row.get("name").map(Some);
        }
    }
    Ok(None)
}

/// The key terms of an index, in order.
pub(crate) fn index_terms(
    conn: &Connection,
    database: &str,
    index: &str,
) -> Result<Vec<IndexTerm>> {
    let sql = format!("PRAGMA {}.index_xinfo({})", quoted(database), quoted(index));
    let mut terms = Vec::new();
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if row.get("key")? {
            terms.push(IndexTerm {
                column: row.get("name")?,
                collation: row.get("coll")?,
            });
        }
    }
    Ok(terms)
}
