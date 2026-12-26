//! Cursor implementation for zstd virtual table.
//!
//! Supports both regular rowid tables and WITHOUT ROWID tables.

use rusqlite::Result;
use rusqlite::ffi;
use rusqlite::types::{ToSqlOutput, Value, ValueRef};
use rusqlite::vtab::{Context, VTabCursor, sqlite3_vtab_cursor};
use std::marker::PhantomData;
use std::os::raw::c_int;

use super::nesting::Nested;
use super::raw_value::RawValue;
use super::zstd_vtab::ZstdVTab;
use crate::compression::{DecompressError, decompress_with_marker, is_compressed};
use crate::sql_name::quoted_column;

/// True when `column = value` with a bound value finds every row the original condition matches.
///
/// SQLite may convert the column's side of a comparison, depending on the type of the other side
/// (`text_column = integer_column` compares as numbers). That type is lost once the value is bound, so a value
/// whose type could have caused such a conversion must not narrow the scan.
fn compares_like_sqlite(declared_type: &str, value: ValueRef<'_>) -> bool {
    let declared = declared_type.to_ascii_uppercase();
    let has = |names: &[&str]| names.iter().any(|name| declared.contains(name));
    // Column affinity, in SQLite's order of precedence (https://www.sqlite.org/datatype3.html, section 3.1)
    if has(&["INT"]) {
        true
    } else if has(&["CHAR", "CLOB", "TEXT"]) {
        !matches!(value, ValueRef::Integer(_) | ValueRef::Real(_))
    } else if declared.is_empty() || has(&["BLOB"]) {
        matches!(value, ValueRef::Blob(_) | ValueRef::Null)
    } else {
        true
    }
}

/// Cursor for iterating through zstd virtual table rows
#[repr(C)]
pub struct ZstdCursor<'vtab> {
    base: sqlite3_vtab_cursor,
    vtab: &'vtab ZstdVTab,
    stmt: Option<*mut ffi::sqlite3_stmt>,
    eof: bool,
    _phantom: PhantomData<&'vtab ZstdVTab>,
}

impl<'vtab> ZstdCursor<'vtab> {
    pub fn new(vtab: &'vtab ZstdVTab) -> Result<Self> {
        vtab.cursor_opened()?;
        Ok(ZstdCursor {
            base: sqlite3_vtab_cursor::default(),
            vtab,
            stmt: None,
            eof: true,
            _phantom: PhantomData,
        })
    }

    fn statement(&self) -> Result<*mut ffi::sqlite3_stmt> {
        self.stmt
            .ok_or_else(|| rusqlite::Error::ModuleError("No statement available".to_string()))
    }

    fn finalize(&mut self) {
        if let Some(stmt) = self.stmt.take() {
            unsafe {
                ffi::sqlite3_finalize(stmt);
            }
        }
    }

    /// The stored (still compressed) value of a table column in the current row, valid until the next step.
    fn stored_value(&self, column: usize) -> Result<ValueRef<'_>> {
        let stmt = self.statement()?;
        // The statement's column 0 is the rowid if the table has a name for it
        let col = (column + usize::from(self.vtab.rowid_name.is_some())) as c_int;
        // SAFETY: `stmt` is a live statement on a row, and SQLite keeps text and blobs until it is stepped again.
        unsafe {
            let bytes = |ptr: *const u8| {
                let len = ffi::sqlite3_column_bytes(stmt, col) as usize;
                if ptr.is_null() || len == 0 {
                    &[]
                } else {
                    std::slice::from_raw_parts(ptr, len)
                }
            };
            Ok(match ffi::sqlite3_column_type(stmt, col) {
                ffi::SQLITE_INTEGER => ValueRef::Integer(ffi::sqlite3_column_int64(stmt, col)),
                ffi::SQLITE_FLOAT => ValueRef::Real(ffi::sqlite3_column_double(stmt, col)),
                ffi::SQLITE_TEXT => {
                    ValueRef::Text(bytes(ffi::sqlite3_column_text(stmt, col).cast()))
                }
                ffi::SQLITE_BLOB => {
                    ValueRef::Blob(bytes(ffi::sqlite3_column_blob(stmt, col).cast()))
                }
                _ => ValueRef::Null,
            })
        }
    }
}

impl Drop for ZstdCursor<'_> {
    fn drop(&mut self) {
        self.finalize();
        self.vtab.cursor_closed();
    }
}

/// Binds a value by length, so text may hold NUL or bytes that are not UTF-8, as SQLite allows.
fn bind(stmt: *mut ffi::sqlite3_stmt, index: c_int, value: ValueRef<'_>) -> Result<()> {
    // SAFETY: `stmt` is a live statement, and SQLITE_TRANSIENT makes SQLite copy the bytes.
    let rc = unsafe {
        match value {
            ValueRef::Null => ffi::sqlite3_bind_null(stmt, index),
            ValueRef::Integer(n) => ffi::sqlite3_bind_int64(stmt, index, n),
            ValueRef::Real(f) => ffi::sqlite3_bind_double(stmt, index, f),
            ValueRef::Text(t) => ffi::sqlite3_bind_text(
                stmt,
                index,
                t.as_ptr().cast(),
                t.len() as c_int,
                ffi::SQLITE_TRANSIENT(),
            ),
            ValueRef::Blob(b) => ffi::sqlite3_bind_blob(
                stmt,
                index,
                b.as_ptr().cast(),
                b.len() as c_int,
                ffi::SQLITE_TRANSIENT(),
            ),
        }
    };
    if rc == ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(rusqlite::Error::SqliteFailure(
            ffi::Error::new(rc),
            Some(format!("Failed to bind parameter {index}")),
        ))
    }
}

unsafe impl VTabCursor for ZstdCursor<'_> {
    fn filter(
        &mut self,
        _idx_num: c_int,
        idx_str: Option<&str>,
        args: &rusqlite::vtab::Filters<'_>,
    ) -> Result<()> {
        self.finalize();

        // Build SELECT query with optional WHERE clause
        let columns = self.vtab.all_columns.iter();
        let col_list = (self.vtab.rowid_name.map(str::to_string).into_iter())
            .chain(columns.map(|(name, _)| quoted_column(&self.vtab.underlying_table, name)))
            .collect::<Vec<_>>()
            .join(", ");

        // `idx_str` names the column of each value, in order (see `best_index`). A value left out here only
        // widens the scan: SQLite re-checks every condition.
        let columns = idx_str.unwrap_or_default().split_terminator(',');
        let (where_clauses, bind_values): (Vec<String>, Vec<ValueRef<'_>>) = columns
            .zip(args.iter())
            .filter_map(|(column, value)| {
                let (name, declared_type) =
                    self.vtab.all_columns.get(column.parse::<usize>().ok()?)?;
                compares_like_sqlite(declared_type, value).then(|| {
                    (
                        format!("{} = ?", quoted_column(&self.vtab.underlying_table, name)),
                        value,
                    )
                })
            })
            .unzip();

        let sql = if where_clauses.is_empty() {
            format!("SELECT {} FROM {}", col_list, self.vtab.underlying)
        } else {
            format!(
                "SELECT {} FROM {} WHERE {}",
                col_list,
                self.vtab.underlying,
                where_clauses.join(" AND ")
            )
        };

        // Prepare statement using raw SQLite API
        let mut stmt_ptr: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
        let sql_cstr = std::ffi::CString::new(sql).map_err(|_| {
            rusqlite::Error::ModuleError("Failed to convert SQL to CString".to_string())
        })?;

        let rc = unsafe {
            ffi::sqlite3_prepare_v2(
                self.vtab.db_handle,
                sql_cstr.as_ptr(),
                -1,
                &mut stmt_ptr,
                std::ptr::null_mut(),
            )
        };

        if rc != ffi::SQLITE_OK {
            return Err(rusqlite::Error::SqliteFailure(
                ffi::Error::new(rc),
                Some("Failed to prepare SELECT statement".to_string()),
            ));
        }

        // Owned by the cursor from here on, so it is finalized even if binding fails
        self.stmt = Some(stmt_ptr);
        for (index, value) in (1..).zip(bind_values) {
            bind(stmt_ptr, index, value)?;
        }

        // Fetch first row
        self.next()
    }

    fn next(&mut self) -> Result<()> {
        let stmt = self.statement()?;
        let _nested = Nested::enter()?;
        match unsafe { ffi::sqlite3_step(stmt) } {
            ffi::SQLITE_ROW => self.eof = false,
            ffi::SQLITE_DONE => self.eof = true,
            rc => {
                return Err(rusqlite::Error::SqliteFailure(
                    ffi::Error::new(rc),
                    Some("Failed to step statement".to_string()),
                ));
            }
        }
        Ok(())
    }

    fn eof(&self) -> bool {
        self.eof
    }

    fn column(&self, ctx: &mut Context, col: c_int) -> Result<()> {
        let col = col as usize;
        // A crafted column type can declare more columns than the definition lists
        let (name, _) = self.vtab.all_columns.get(col).ok_or_else(|| {
            rusqlite::Error::ModuleError(format!("column {col} is not in the definition"))
        })?;
        // An UPDATE that does not set this column: `update` is told so, and leaves it out
        if self.vtab.knows_no_change && ctx.no_change() {
            return Ok(());
        }
        let value = self.stored_value(col)?;

        let result = match value {
            ValueRef::Blob(blob)
                if !blob.is_empty() && self.vtab.compressed_columns.contains(name) =>
            {
                match decompress_with_marker(blob, self.vtab.max_value_len()) {
                    Ok(text) => ToSqlOutput::Owned(Value::Text(text)),
                    // Not SQLITE_TOOBIG: the value was stored, so the caller's own values are not the cause
                    Err(DecompressError::TooBig) => {
                        return Err(rusqlite::Error::ModuleError(format!(
                            "the stored value of column '{name}' is damaged: it decompresses to more than SQLite's length limit"
                        )));
                    }
                    Err(e) if is_compressed(blob) => return Err(e.into()),
                    // Not written by this extension: raw text from before, or a plain blob
                    Err(_) if std::str::from_utf8(blob).is_ok() => {
                        ToSqlOutput::Borrowed(ValueRef::Text(blob))
                    }
                    Err(_) => ToSqlOutput::Borrowed(value),
                }
            }
            _ => ToSqlOutput::Borrowed(value),
        };
        ctx.set_result(&result)
    }

    fn rowid(&self) -> Result<i64> {
        if self.vtab.rowid_name.is_some() {
            return Ok(unsafe { ffi::sqlite3_column_int64(self.statement()?, 0) });
        }
        let key = self
            .vtab
            .pk_indexes()
            .map(|i| Ok(RawValue::from(self.stored_value(i)?)))
            .collect::<Result<Vec<_>>>()?;
        // Without a rowid to use, two such rows would look like one
        if key.is_empty() || key.contains(&RawValue::Null) {
            return Err(rusqlite::Error::ModuleError(
                "columns use every name of the rowid, and the row has no primary key".to_string(),
            ));
        }
        self.vtab.row_id(key)
    }
}
