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

struct Index {
    name: String,
    is_unique: bool,
    is_primary_key: bool,
}

fn indexes(conn: &Connection, database: &str, table: &str) -> Result<Vec<Index>> {
    let sql = format!("PRAGMA {}.index_list({})", quoted(database), quoted(table));
    conn.prepare(&sql)?
        .query_map([], |row| {
            Ok(Index {
                name: row.get("name")?,
                is_unique: row.get("unique")?,
                is_primary_key: row.get::<_, String>("origin")? == "pk",
            })
        })?
        .collect()
}

/// The terms of the index of a table's primary key. None if it has no primary key, or an `INTEGER PRIMARY KEY` that is
/// its rowid.
pub(crate) fn primary_key_terms(
    conn: &Connection,
    database: &str,
    table: &str,
) -> Result<Option<Vec<IndexTerm>>> {
    let mut indexes = indexes(conn, database, table)?.into_iter();
    let primary_key = indexes.find(|index| index.is_primary_key);
    primary_key
        .map(|index| index_terms(conn, database, &index.name))
        .transpose()
}

/// The columns that are part of a primary key or unique index, except an `INTEGER PRIMARY KEY` that is the rowid.
pub(crate) fn unique_columns(
    conn: &Connection,
    database: &str,
    table: &str,
) -> Result<Vec<String>> {
    let mut columns = Vec::new();
    for index in indexes(conn, database, table)? {
        if index.is_unique {
            let terms = index_terms(conn, database, &index.name)?;
            columns.extend(terms.into_iter().filter_map(|term| term.column));
        }
    }
    Ok(columns)
}

/// The key terms of an index, in order.
fn index_terms(conn: &Connection, database: &str, index: &str) -> Result<Vec<IndexTerm>> {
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
