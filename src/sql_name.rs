//! Names from the database file as SQL identifiers.

/// `name` as a quoted identifier. A quote inside it is doubled, so it cannot end the name.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `table`.`column`. SQLite reads a lone quoted name that matches no column as a string; with its table it is an
/// error.
pub(crate) fn quoted_column(table: &str, column: &str) -> String {
    format!("{}.{}", quoted(table), quoted(column))
}
