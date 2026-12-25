//! Main virtual table implementation for zstd compression.
//!
//! Supports both regular rowid tables and WITHOUT ROWID tables.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use rusqlite::ffi;
use rusqlite::types::{ToSqlOutput, Value, ValueRef};
use rusqlite::vtab::{
    CreateVTab, IndexInfo, Inserts, UpdateVTab, Updates, VTab, VTabConnection, Values,
    sqlite3_vtab, update_module,
};
use rusqlite::{Connection, Result};

use super::conflict::{ConflictMode, get_conflict_mode, outer_result};
use super::nesting::Nested;
use super::raw_value::RawValue;
use super::row_keys::RowKeys;
use crate::compression::{
    DEFAULT_COMPRESSION_LEVEL, DecompressError, check_blob, compress_with_marker,
};
use crate::sql_index::primary_key_terms;
use crate::sql_name::{quoted, quoted_table};

/// Configuration for virtual table creation (reserved for future use)
#[derive(Debug)]
#[allow(dead_code)]
pub struct VTabConfig {
    pub underlying_table: String,
    pub compressed_columns: Vec<String>,
    pub all_columns: Vec<(String, String)>, // (name, type)
}

/// Virtual table structure for zstd compression
#[repr(C)]
pub struct ZstdVTab {
    base: sqlite3_vtab,
    pub(crate) db_handle: *mut ffi::sqlite3,
    pub underlying_table: String,
    /// The underlying table as statements name it: quoted, with the database this table is in
    pub(crate) underlying: String,
    pub compressed_columns: Vec<String>,
    pub all_columns: Vec<(String, String)>, // (name, type)
    /// The primary key, which names a row of a table without a `rowid_name`. Empty if there is none.
    row_key: Vec<KeyTerm>,
    /// A name that reaches the rowid of the underlying table. None if it has no rowid, or if its columns use every
    /// name; rows are then named by primary key.
    pub rowid_name: Option<&'static str>,
    /// Declared collation of each column, in the order of `all_columns`
    pub collations: Vec<String>,
    /// Row ids of a table without a `rowid_name`
    row_keys: Mutex<RowKeys>,
    open_cursors: AtomicUsize,
    /// Whether SQLite can be asked if an UPDATE leaves a column alone. If not, an UPDATE writes every column again.
    pub(crate) knows_no_change: bool,
}

/// Oldest SQLite known to be right about the columns that an UPDATE does not set. 3.22.0 also said so of a column that is
/// only read for its length or type, which then gave NULL.
const NO_CHANGE_VERSION: i32 = 3_037_000;

/// SQLite 3.31.0 knows `SQLITE_VTAB_INNOCUOUS`; an older one returns an error for it.
const INNOCUOUS_VERSION: i32 = 3_031_000;

/// One term of the primary key.
struct KeyTerm {
    /// Position in `all_columns`
    column: usize,
    /// The collation of the key, if it differs from the column's
    collation: Option<String>,
}

/// The primary key of the underlying table as its index has it, or as the definition of this table has it if there is
/// no such index. A column can be in the index twice, with different collations.
fn row_key(
    conn: &Connection,
    database: &str,
    table: &str,
    all_columns: &[(String, String)],
    collations: &[String],
    pk_columns: &[String],
) -> Result<Vec<KeyTerm>> {
    let position = |name: &str| {
        let mut names = all_columns.iter().map(|(column, _)| column);
        names.position(|column| column.eq_ignore_ascii_case(name))
    };
    let terms: Option<Vec<KeyTerm>> = match primary_key_terms(conn, database, table)? {
        Some(terms) => terms
            .into_iter()
            .map(|term| {
                let column = position(&term.column?)?;
                let differs = !term.collation.eq_ignore_ascii_case(&collations[column]);
                Some(KeyTerm {
                    column,
                    collation: differs.then_some(term.collation),
                })
            })
            .collect(),
        None => pk_columns
            .iter()
            .map(|name| {
                Some(KeyTerm {
                    column: position(name)?,
                    collation: None,
                })
            })
            .collect(),
    };
    // Part of a key could name several rows, so it is not used if this table's definition lacks one of its columns
    Ok(terms.unwrap_or_default())
}

/// The collation declared for a column of the underlying table; BINARY if it cannot be read.
fn column_collation(
    db_handle: *mut ffi::sqlite3,
    database: &str,
    table: &str,
    column: &str,
) -> String {
    let names = [database, table, column].map(std::ffi::CString::new);
    let [Ok(database), Ok(table), Ok(column)] = names else {
        return "BINARY".to_string();
    };
    let mut collation: *const std::ffi::c_char = std::ptr::null();
    // SAFETY: the names outlive the call, unwanted outputs may be null, and the collation name is copied at once.
    unsafe {
        let rc = ffi::sqlite3_table_column_metadata(
            db_handle,
            database.as_ptr(),
            table.as_ptr(),
            column.as_ptr(),
            std::ptr::null_mut(),
            &mut collation,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
        if rc == ffi::SQLITE_OK && !collation.is_null() {
            std::ffi::CStr::from_ptr(collation)
                .to_string_lossy()
                .into_owned()
        } else {
            "BINARY".to_string()
        }
    }
}

/// Whether SQLite can prepare a query for these columns of the underlying table (a quoted name).
fn can_select(conn: &Connection, columns: &str, table: &str) -> bool {
    conn.prepare(&format!("SELECT {columns} FROM {table} LIMIT 0"))
        .is_ok()
}

/// A name for the rowid that is not also a column of the table: SQLite would then use the column, which may repeat.
fn rowid_name(conn: &Connection, table: &str) -> Option<&'static str> {
    let query = conn
        .prepare(&format!("SELECT * FROM {table} LIMIT 0"))
        .ok()?;
    let columns = query.column_names();
    ["rowid", "_rowid_", "oid"]
        .into_iter()
        .find(|name| !columns.iter().any(|c| c.eq_ignore_ascii_case(name)))
        .filter(|name| can_select(conn, name, table))
}

impl ZstdVTab {
    /// True for a real column (not the rowid, which is negative) that is not compressed and has this collation.
    fn is_stored_with(&self, column: i32, collation: &str) -> bool {
        usize::try_from(column).is_ok_and(|i| {
            self.all_columns
                .get(i)
                .is_some_and(|(name, _)| !self.compressed_columns.contains(name))
                && self.collations[i].eq_ignore_ascii_case(collation)
        })
    }

    /// Position of the column of each primary key term.
    pub(crate) fn pk_indexes(&self) -> impl Iterator<Item = usize> {
        self.row_key.iter().map(|term| term.column)
    }

    fn row_keys(&self) -> Result<MutexGuard<'_, RowKeys>> {
        self.row_keys
            .lock()
            .map_err(|_| rusqlite::Error::ModuleError("row keys unavailable".to_string()))
    }

    pub(crate) fn row_id(&self, key: Vec<RawValue>) -> Result<i64> {
        Ok(self.row_keys()?.id_of(key))
    }

    /// Row ids are only needed while a statement runs. SQLite closes its cursors before it applies an UPDATE or
    /// DELETE, so the ids are dropped when the next statement opens its first cursor, not when the last one closes.
    pub(crate) fn cursor_opened(&self) -> Result<()> {
        if self.open_cursors.load(Ordering::Relaxed) == 0 {
            self.row_keys()?.clear();
        }
        self.open_cursors.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn cursor_closed(&self) {
        self.open_cursors.fetch_sub(1, Ordering::Relaxed);
    }

    /// The WHERE clause and values that name one row of the underlying table.
    fn row_condition(&self, row_id: i64) -> Result<(String, Vec<RawValue>)> {
        if let Some(name) = self.rowid_name {
            return Ok((format!("{name} = ?"), vec![RawValue::Integer(row_id)]));
        }
        let key = self
            .row_keys()?
            .key_of(row_id)
            .ok_or_else(|| rusqlite::Error::ModuleError(format!("unknown row id {row_id}")))?
            .to_vec();
        let terms: Vec<String> = self
            .row_key
            .iter()
            .map(|term| {
                let column = quoted(&self.all_columns[term.column].0);
                match &term.collation {
                    Some(collation) => format!("{column} = ? COLLATE {}", quoted(collation)),
                    None => format!("{column} = ?"),
                }
            })
            .collect();
        Ok((terms.join(" AND "), key))
    }

    /// Longest value, in bytes, that the connection accepts.
    pub(crate) fn max_value_len(&self) -> usize {
        // SAFETY: the connection that owns this table; -1 only reads the limit
        let limit = unsafe { ffi::sqlite3_limit(self.db_handle, ffi::SQLITE_LIMIT_LENGTH, -1) };
        limit as usize
    }

    /// What a compressed column stores for a value.
    fn compressed_value<'a>(&self, column: &str, value: ValueRef<'a>) -> Result<ToSqlOutput<'a>> {
        match value {
            ValueRef::Text(_) => Ok(match value.as_str() {
                Ok(text) => compress_with_marker(text, DEFAULT_COMPRESSION_LEVEL)
                    .map(|blob| ToSqlOutput::Owned(Value::Blob(blob)))
                    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))?,
                // Not UTF-8
                Err(_) => ToSqlOutput::Borrowed(value),
            }),
            ValueRef::Blob(blob) => match check_blob(blob, self.max_value_len()) {
                Ok(()) => Ok(ToSqlOutput::Borrowed(value)),
                Err(DecompressError::Invalid(reason)) => {
                    Err(rusqlite::Error::ModuleError(format!(
                        "cannot store this BLOB in compressed column '{column}': it would be read as a damaged value ({reason})"
                    )))
                }
                Err(too_big) => Err(too_big.into()),
            },
            _ => Ok(ToSqlOutput::Borrowed(value)),
        }
    }

    /// The quoted names and stored values of the columns that an INSERT or UPDATE sets. The first two arguments are
    /// row ids.
    fn columns_to_store<'a>(
        &self,
        args: &'a Values<'_>,
        is_set: impl Fn(usize) -> bool,
    ) -> Result<(Vec<String>, Vec<ToSqlOutput<'a>>)> {
        let mut names = Vec::new();
        let mut values = Vec::new();
        for ((name, _), (index, value)) in
            self.all_columns.iter().zip(args.iter().enumerate().skip(2))
        {
            if !is_set(index) {
                continue;
            }
            names.push(quoted(name));
            values.push(if self.compressed_columns.contains(name) {
                self.compressed_value(name, value)?
            } else {
                ToSqlOutput::Borrowed(value)
            });
        }
        Ok((names, values))
    }

    /// Runs an INSERT or UPDATE of one row and returns the connection's last inserted rowid.
    fn write(&self, sql: &str, values: Vec<ToSqlOutput<'_>>, mode: ConflictMode) -> Result<i64> {
        // SAFETY: a borrowed handle; dropping this Connection does not close it
        let conn = unsafe { Connection::from_handle(self.db_handle)? };
        let written = conn.execute(sql, rusqlite::params_from_iter(values));
        // SAFETY: the handle is live
        let extended_code = unsafe { ffi::sqlite3_extended_errcode(self.db_handle) };
        outer_result(written, extended_code, mode)?;
        Ok(conn.last_insert_rowid())
    }
}

unsafe impl<'vtab> VTab<'vtab> for ZstdVTab {
    type Aux = VTabConfig;
    type Cursor = super::cursor::ZstdCursor<'vtab>;

    fn connect(
        db: &mut VTabConnection,
        _aux: Option<&Self::Aux>,
        args: &[&[u8]],
    ) -> Result<(String, Self)> {
        // SQLite then acts on the conflict mode of the statement when `insert` or `update` returns a constraint error
        db.config(rusqlite::vtab::VTabConfig::ConstraintSupport)?;
        // The table only reaches rows of its own database that a view or trigger could name directly, so these may
        // use it with trusted_schema=OFF
        if rusqlite::version_number() >= INNOCUOUS_VERSION {
            db.config(rusqlite::vtab::VTabConfig::Innocuous)?;
        }

        // Parse arguments from CREATE VIRTUAL TABLE statement
        // Format: CREATE VIRTUAL TABLE name USING zstd(underlying, cols, schema)
        // args[0] = module name ("zstd")
        // args[1] = database name
        // args[2] = table name
        // args[3] = underlying table name
        // args[4] = pipe-separated compressed column names: col1|col2|...
        // args[5] = pipe-separated schema: col1:TYPE1|col2:TYPE2|...

        if args.len() < 6 {
            return Err(rusqlite::Error::ModuleError(format!(
                "zstd virtual table requires 3 arguments: underlying_table, compressed_cols, schema (got {} args)",
                args.len()
            )));
        }

        let database = std::str::from_utf8(args[1])
            .map_err(|e| rusqlite::Error::ModuleError(format!("Invalid UTF-8: {}", e)))?;

        // Parse underlying table name
        let underlying_table = std::str::from_utf8(args[3])
            .map_err(|e| rusqlite::Error::ModuleError(format!("Invalid UTF-8: {}", e)))?
            .to_string();

        let underlying = quoted_table(database, &underlying_table);

        // Parse compressed column names (pipe-separated: col1|col2|...)
        let compressed_cols_str = std::str::from_utf8(args[4])
            .map_err(|e| rusqlite::Error::ModuleError(format!("Invalid UTF-8: {}", e)))?;
        let compressed_columns: Vec<String> = if compressed_cols_str.is_empty() {
            Vec::new()
        } else {
            compressed_cols_str
                .split('|')
                .map(|s| s.trim().to_string())
                .collect()
        };

        // Parse schema (format: "col1:TYPE1:PK|col2:TYPE2|...")
        // PK suffix indicates primary key column
        let schema_str = std::str::from_utf8(args[5])
            .map_err(|e| rusqlite::Error::ModuleError(format!("Invalid UTF-8: {}", e)))?;
        let mut all_columns = Vec::new();
        let mut pk_columns = Vec::new();

        for col_def in schema_str.split('|') {
            let parts: Vec<&str> = col_def.split(':').collect();
            if parts.len() < 2 || parts.len() > 3 {
                return Err(rusqlite::Error::ModuleError(format!(
                    "Invalid column definition: {}",
                    col_def
                )));
            }
            let name = parts[0].trim().to_string();
            let col_type = parts[1].trim().to_string();
            let is_pk = parts.len() == 3 && parts[2].trim() == "PK";

            all_columns.push((name.clone(), col_type));
            if is_pk {
                pk_columns.push(name);
            }
        }

        // Get database handle for later use in insert/update/delete operations
        let db_handle = unsafe { db.handle() };

        let conn = unsafe { Connection::from_handle(db_handle)? };

        // Reading the underlying table connects it first, if it is a compressed table too
        let _nested = Nested::enter()?;
        let rowid_name = rowid_name(&conn, &underlying);
        // SQLite crashes when asked about the columns of a table that is still being created (one defined over itself)
        let is_readable = can_select(&conn, "*", &underlying);

        let collations: Vec<String> = all_columns
            .iter()
            .map(|(name, _)| {
                if is_readable {
                    column_collation(db_handle, database, &underlying_table, name)
                } else {
                    "BINARY".to_string()
                }
            })
            .collect();

        let row_key = if is_readable && rowid_name.is_none() {
            row_key(
                &conn,
                database,
                &underlying_table,
                &all_columns,
                &collations,
                &pk_columns,
            )?
        } else {
            Vec::new()
        };

        // Declaring a collation this connection lacks would make the whole table unusable. `collations` keeps the
        // real name, so conditions on such a column are not passed down.
        let declared: Vec<String> = collations
            .iter()
            .map(|name| {
                let known = conn
                    .prepare(&format!("SELECT '' = '' COLLATE {}", quoted(name)))
                    .is_ok();
                if known {
                    name.clone()
                } else {
                    "BINARY".to_string()
                }
            })
            .collect();

        let schema = build_schema_ddl(&all_columns, &declared, &pk_columns);

        let vtab = ZstdVTab {
            base: sqlite3_vtab::default(),
            db_handle,
            underlying_table,
            underlying,
            compressed_columns,
            all_columns,
            row_key,
            rowid_name,
            collations,
            row_keys: Mutex::default(),
            open_cursors: AtomicUsize::new(0),
            knows_no_change: rusqlite::version_number() >= NO_CHANGE_VERSION,
        };

        Ok((schema, vtab))
    }

    /// Hands plain equality conditions to the underlying table; SQLite evaluates everything else.
    ///
    /// `idx_str` lists the column index of each value passed to the cursor's `filter`, in the order the values
    /// arrive. Conditions keep SQLite's own re-check (`omit` stays off), so a condition handed over here may only
    /// ever narrow the scan. It must never lose a row, which rules out:
    /// - compressed columns: the stored value is not the value being compared
    /// - a collation other than the column's own: the underlying column compares differently
    /// - the rowid, and ranges
    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        let collations: Vec<Option<String>> = (0..info.constraints().count())
            .map(|i| info.collation(i).ok().map(str::to_string))
            .collect();

        let mut columns: Vec<String> = Vec::new();
        for ((constraint, mut usage), collation) in info.constraints_and_usages().zip(collations) {
            let is_equality = constraint.operator()
                == rusqlite::vtab::IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ;
            if constraint.is_usable()
                && is_equality
                && collation.is_some_and(|c| self.is_stored_with(constraint.column(), &c))
            {
                columns.push(constraint.column().to_string());
                usage.set_argv_index(columns.len() as i32);
            }
        }

        if columns.is_empty() {
            info.set_estimated_cost(1000.0);
            info.set_estimated_rows(10000);
        } else {
            info.set_estimated_cost(10.0);
            info.set_estimated_rows(100);
        }
        info.set_idx_str(&columns.join(","));

        Ok(())
    }

    fn open(&'vtab mut self) -> Result<Self::Cursor> {
        super::cursor::ZstdCursor::new(self)
    }
}

impl<'vtab> CreateVTab<'vtab> for ZstdVTab {
    const KIND: rusqlite::vtab::VTabKind = rusqlite::vtab::VTabKind::Default;
}

impl<'vtab> UpdateVTab<'vtab> for ZstdVTab {
    fn insert(&mut self, args: &Inserts<'_>) -> Result<i64> {
        let _nested = Nested::enter()?;
        // args[0] = NULL, args[1] = the rowid the statement gives or NULL, args[2..] = column values
        let (mut columns, mut values) = self.columns_to_store(args, |_| true)?;
        if let Some(rowid) = args.get::<Option<i64>>(1)? {
            let name = self.rowid_name.ok_or_else(|| {
                rusqlite::Error::ModuleError("the table has no rowid to set".to_string())
            })?;
            columns.push(name.to_string());
            values.push(ToSqlOutput::Owned(Value::Integer(rowid)));
        }

        // SAFETY: called from xUpdate with the handle of its connection
        let mode = unsafe { get_conflict_mode(self.db_handle) };
        let sql = format!(
            "INSERT {} INTO {} ({}) VALUES ({})",
            mode.inner_clause(),
            self.underlying,
            columns.join(", "),
            vec!["?"; columns.len()].join(", ")
        );
        self.write(&sql, values, mode)
    }

    fn delete(&mut self, arg: ValueRef<'_>) -> Result<()> {
        let _nested = Nested::enter()?;
        let (condition, key) = self.row_condition(arg.as_i64()?)?;
        let sql = format!("DELETE FROM {} WHERE {}", self.underlying, condition);
        let conn = unsafe { Connection::from_handle(self.db_handle)? };
        conn.execute(&sql, rusqlite::params_from_iter(key))?;
        Ok(())
    }

    fn update(&mut self, args: &Updates<'_>) -> Result<()> {
        let _nested = Nested::enter()?;
        // args[0] = old rowid, args[1] = new rowid, args[2..] = new column values
        let old_rowid = args.get::<i64>(0)?;
        let new_rowid = args.get::<i64>(1)?;
        let (condition, key) = self.row_condition(old_rowid)?;

        // A column the statement does not set must keep the value it has by now: an earlier row of the statement, a
        // trigger or a cascade may have changed it since it was read
        let (mut columns, mut values) =
            self.columns_to_store(args, |i| !(self.knows_no_change && args.no_change(i)))?;
        if let Some(name) = self.rowid_name.filter(|_| old_rowid != new_rowid) {
            columns.push(name.to_string());
            values.push(ToSqlOutput::Owned(Value::Integer(new_rowid)));
        }
        if columns.is_empty() {
            return Ok(()); // the rowid set to itself
        }
        let set_clauses: Vec<String> = columns.iter().map(|name| format!("{name} = ?")).collect();
        values.extend(
            key.iter()
                .map(|value| ToSqlOutput::Borrowed(value.as_ref())),
        );

        // SAFETY: called from xUpdate with the handle of its connection
        let mode = unsafe { get_conflict_mode(self.db_handle) };
        let sql = format!(
            "UPDATE {} {} SET {} WHERE {}",
            mode.inner_clause(),
            self.underlying,
            set_clauses.join(", "),
            condition
        );
        self.write(&sql, values, mode)?;
        Ok(())
    }
}

/// Build schema DDL for the virtual table.
///
/// Only an `INTEGER PRIMARY KEY` is declared. For any other key SQLite adds an index to the virtual table, although no
/// such index exists: `PRAGMA integrity_check` then reports damage, and SQLite takes the key for unique in the column's
/// collation. The underlying table still enforces its key.
///
/// WITHOUT ROWID is not declared either; the virtual table gives the rows of such a table ids of its own.
fn build_schema_ddl(
    columns: &[(String, String)],
    collations: &[String],
    pk_columns: &[String],
) -> String {
    let col_defs: Vec<String> = columns
        .iter()
        .zip(collations)
        .map(|((name, col_type), collation)| {
            let is_rowid_alias = pk_columns.len() == 1
                && pk_columns.contains(name)
                && col_type.eq_ignore_ascii_case("INTEGER");
            let key = if is_rowid_alias { " PRIMARY KEY" } else { "" };
            format!(
                "{} {col_type}{key} COLLATE {}",
                quoted(name),
                quoted(collation)
            )
        })
        .collect();
    format!("CREATE TABLE x({})", col_defs.join(", "))
}

/// Register the zstd virtual table module with SQLite.
/// This only needs to be called once per connection.
pub fn register_module(conn: &Connection) -> Result<()> {
    // Get the module definition for writable virtual tables
    let module = update_module::<ZstdVTab>();

    // Register the module with the connection
    conn.create_module("zstd", module, None)
}
