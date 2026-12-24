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

use super::conflict::{ConflictMode, get_conflict_mode};
use super::raw_value::RawValue;
use super::row_keys::RowKeys;
use crate::compression::{DEFAULT_COMPRESSION_LEVEL, compress_with_marker};
use crate::sql_name::quoted;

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
    pub compressed_columns: Vec<String>,
    pub all_columns: Vec<(String, String)>, // (name, type)
    pub pk_columns: Vec<String>,            // Primary key column names
    pub is_without_rowid: bool,             // Whether underlying table is WITHOUT ROWID
    /// Declared collation of each column, in the order of `all_columns`
    pub collations: Vec<String>,
    /// Row ids of a WITHOUT ROWID table
    row_keys: Mutex<RowKeys>,
    open_cursors: AtomicUsize,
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

/// Check if a table is WITHOUT ROWID by attempting to select rowid
fn detect_without_rowid(db_handle: *mut ffi::sqlite3, table_name: &str) -> bool {
    // Try to prepare a query that selects rowid
    // If it fails with "no such column: rowid", the table is WITHOUT ROWID
    let sql = format!("SELECT rowid FROM {} LIMIT 0", quoted(table_name));
    let sql_cstr = match std::ffi::CString::new(sql) {
        Ok(s) => s,
        Err(_) => return false,
    };

    let mut stmt_ptr: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
    let rc = unsafe {
        ffi::sqlite3_prepare_v2(
            db_handle,
            sql_cstr.as_ptr(),
            -1,
            &mut stmt_ptr,
            std::ptr::null_mut(),
        )
    };

    // Clean up statement if it was created
    if !stmt_ptr.is_null() {
        unsafe {
            ffi::sqlite3_finalize(stmt_ptr);
        }
    }

    // If prepare failed, likely because "no such column: rowid"
    rc != ffi::SQLITE_OK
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

    /// Positions of the primary key columns, in the order of `pk_columns`.
    pub(crate) fn pk_indexes(&self) -> impl Iterator<Item = usize> {
        self.pk_columns
            .iter()
            .filter_map(|pk| self.all_columns.iter().position(|(name, _)| name == pk))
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
        if !self.is_without_rowid {
            return Ok(("rowid = ?".to_string(), vec![RawValue::Integer(row_id)]));
        }
        let key = self
            .row_keys()?
            .key_of(row_id)
            .ok_or_else(|| rusqlite::Error::ModuleError(format!("unknown row id {row_id}")))?
            .to_vec();
        let columns: Vec<String> = self
            .pk_indexes()
            .map(|i| format!("{} = ?", quoted(&self.all_columns[i].0)))
            .collect();
        Ok((columns.join(" AND "), key))
    }

    /// The column values of an INSERT or UPDATE as they are stored. The first two arguments are row ids.
    fn values_to_store<'a>(&self, args: &'a Values<'_>) -> Result<Vec<ToSqlOutput<'a>>> {
        self.all_columns
            .iter()
            .zip(args.iter().skip(2))
            .map(|((name, _), value)| match value.as_str() {
                Ok(text) if self.compressed_columns.contains(name) => {
                    compress_with_marker(text, DEFAULT_COMPRESSION_LEVEL)
                        .map(|blob| ToSqlOutput::Owned(Value::Blob(blob)))
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))
                }
                _ => Ok(ToSqlOutput::Borrowed(value)),
            })
            .collect()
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
        // Enable constraint support for ON CONFLICT clauses
        // This tells SQLite that our virtual table can handle UPSERT and ON CONFLICT
        db.config(rusqlite::vtab::VTabConfig::ConstraintSupport)?;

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

        // Parse underlying table name
        let underlying_table = std::str::from_utf8(args[3])
            .map_err(|e| rusqlite::Error::ModuleError(format!("Invalid UTF-8: {}", e)))?
            .to_string();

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

        // Detect if the underlying table is WITHOUT ROWID
        let is_without_rowid = detect_without_rowid(db_handle, &underlying_table);

        let database = std::str::from_utf8(args[1])
            .map_err(|e| rusqlite::Error::ModuleError(format!("Invalid UTF-8: {}", e)))?;
        let collations: Vec<String> = all_columns
            .iter()
            .map(|(name, _)| column_collation(db_handle, database, &underlying_table, name))
            .collect();

        // Declaring a collation this connection lacks would make the whole table unusable. `collations` keeps the
        // real name, so conditions on such a column are not passed down.
        let conn = unsafe { Connection::from_handle(db_handle)? };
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

        // Build schema DDL with PRIMARY KEY constraints
        // For WITHOUT ROWID underlying tables, we declare the virtual table as WITHOUT ROWID too
        let schema = build_schema_ddl(&all_columns, &declared, &pk_columns);

        let vtab = ZstdVTab {
            base: sqlite3_vtab::default(),
            db_handle,
            underlying_table,
            compressed_columns,
            all_columns,
            pk_columns,
            is_without_rowid,
            collations,
            row_keys: Mutex::default(),
            open_cursors: AtomicUsize::new(0),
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
        // args[0] = old rowid (NULL for INSERT)
        // args[1] = new rowid (NULL = auto-assign, otherwise explicit)
        // args[2..] = column values

        // Get ON CONFLICT mode
        let conflict_mode = unsafe { get_conflict_mode(self.db_handle) };

        let values = self.values_to_store(args)?;

        // Build INSERT statement based on conflict mode
        let col_names: Vec<_> = self
            .all_columns
            .iter()
            .map(|(name, _)| quoted(name))
            .collect();
        let placeholders = vec!["?"; col_names.len()].join(", ");

        // For REPLACE mode, use INSERT OR REPLACE
        // For all other modes, use plain INSERT and handle errors
        let sql = if conflict_mode == ConflictMode::Replace {
            format!(
                "INSERT OR REPLACE INTO {} ({}) VALUES ({})",
                quoted(&self.underlying_table),
                col_names.join(", "),
                placeholders
            )
        } else {
            format!(
                "INSERT INTO {} ({}) VALUES ({})",
                quoted(&self.underlying_table),
                col_names.join(", "),
                placeholders
            )
        };

        // Execute INSERT and handle constraint violations based on conflict mode
        // Use from_handle (owned=false) so dropping conn won't call sqlite3_close
        let conn = unsafe { Connection::from_handle(self.db_handle)? };
        let mut stmt = conn.prepare(&sql)?;

        // Execute and handle constraint violations
        let result = stmt.execute(rusqlite::params_from_iter(values));

        let rowid = match result {
            Ok(_) => {
                drop(stmt);
                if self.is_without_rowid {
                    0
                } else {
                    conn.last_insert_rowid()
                }
            }
            Err(rusqlite::Error::SqliteFailure(err, _))
                if err.code == ffi::ErrorCode::ConstraintViolation =>
            {
                match conflict_mode {
                    ConflictMode::Ignore => {
                        return Ok(0);
                    }
                    ConflictMode::Fail | ConflictMode::Abort | ConflictMode::Rollback => {
                        return Err(rusqlite::Error::SqliteFailure(err, None));
                    }
                    ConflictMode::Replace => {
                        return Err(rusqlite::Error::SqliteFailure(err, None));
                    }
                }
            }
            Err(e) => {
                return Err(e);
            }
        };

        Ok(rowid)
    }

    fn delete(&mut self, arg: ValueRef<'_>) -> Result<()> {
        let (condition, key) = self.row_condition(arg.as_i64()?)?;
        let sql = format!(
            "DELETE FROM {} WHERE {}",
            quoted(&self.underlying_table),
            condition
        );
        let conn = unsafe { Connection::from_handle(self.db_handle)? };
        conn.execute(&sql, rusqlite::params_from_iter(key))?;
        Ok(())
    }

    fn update(&mut self, args: &Updates<'_>) -> Result<()> {
        // args[0] = old rowid, args[1] = new rowid, args[2..] = new column values
        let old_rowid = args.get::<i64>(0)?;
        let new_rowid = args.get::<i64>(1)?;
        let (condition, key) = self.row_condition(old_rowid)?;

        let mut values = self.values_to_store(args)?;
        let mut set_clauses: Vec<String> = self
            .all_columns
            .iter()
            .map(|(name, _)| format!("{} = ?", quoted(name)))
            .collect();
        if !self.is_without_rowid && old_rowid != new_rowid {
            set_clauses.push("rowid = ?".to_string());
            values.push(ToSqlOutput::Owned(Value::Integer(new_rowid)));
        }
        values.extend(
            key.iter()
                .map(|value| ToSqlOutput::Borrowed(value.as_ref())),
        );

        let sql = format!(
            "UPDATE {} SET {} WHERE {}",
            quoted(&self.underlying_table),
            set_clauses.join(", "),
            condition
        );
        let conn = unsafe { Connection::from_handle(self.db_handle)? };
        conn.execute(&sql, rusqlite::params_from_iter(values))?;
        Ok(())
    }
}

/// Build schema DDL for the virtual table with PRIMARY KEY constraints
///
/// Note: The schema DDL should NOT include WITHOUT ROWID - that's controlled
/// by the CREATE VIRTUAL TABLE statement itself. The virtual table can still
/// handle WITHOUT ROWID underlying tables without declaring itself as WITHOUT ROWID.
fn build_schema_ddl(
    columns: &[(String, String)],
    collations: &[String],
    pk_columns: &[String],
) -> String {
    // Build column definitions
    let col_defs: Vec<String> = columns
        .iter()
        .zip(collations)
        .map(|((name, col_type), collation)| {
            let (name_sql, collation) = (quoted(name), quoted(collation));
            // Only add PRIMARY KEY inline for single-column primary keys
            if pk_columns.len() == 1 && pk_columns.contains(name) {
                format!("{name_sql} {col_type} PRIMARY KEY COLLATE {collation}")
            } else {
                format!("{name_sql} {col_type} COLLATE {collation}")
            }
        })
        .collect();

    // Build the CREATE TABLE statement
    // Note: WITHOUT ROWID is NOT included here - it's only for the CREATE VIRTUAL TABLE
    // statement itself. The virtual table handles WITHOUT ROWID underlying tables
    // by detecting them and adjusting its queries accordingly.
    if pk_columns.len() > 1 {
        // Composite primary key - add PRIMARY KEY constraint at table level
        let pk_list = pk_columns
            .iter()
            .map(|name| quoted(name))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "CREATE TABLE x({}, PRIMARY KEY ({}))",
            col_defs.join(", "),
            pk_list
        )
    } else {
        format!("CREATE TABLE x({})", col_defs.join(", "))
    }
}

/// Register the zstd virtual table module with SQLite.
/// This only needs to be called once per connection.
pub fn register_module(conn: &Connection) -> Result<()> {
    // Get the module definition for writable virtual tables
    let module = update_module::<ZstdVTab>();

    // Register the module with the connection
    conn.create_module("zstd", module, None)
}
