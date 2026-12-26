# Known Issues and Limitations

## UPSERT Syntax Not Supported

### Issue

Modern UPSERT syntax (`INSERT ... ON CONFLICT DO NOTHING/UPDATE`) is **not supported** for virtual tables in SQLite. This is a **SQLite core limitation**, not a bug in this extension.

**Does NOT work:**
```sql
-- ❌ Modern UPSERT syntax - NOT SUPPORTED
INSERT INTO compressed_table (id, data)
VALUES (1, 'value')
ON CONFLICT DO NOTHING;

-- ❌ Also not supported
INSERT INTO compressed_table (id, data)
VALUES (1, 'value')
ON CONFLICT (id) DO UPDATE SET data = excluded.data;
```

**Error message:**
```
UPSERT not implemented for virtual table "compressed_table"
```

### Workaround

Use the older `INSERT OR IGNORE` and `INSERT OR REPLACE` syntax instead:

**✅ Supported equivalent syntax:**
```sql
-- ✅ Use INSERT OR IGNORE (same as ON CONFLICT DO NOTHING)
INSERT OR IGNORE INTO compressed_table (id, data)
VALUES (1, 'value');

-- ✅ Use INSERT OR REPLACE (same as ON CONFLICT REPLACE)
INSERT OR REPLACE INTO compressed_table (id, data)
VALUES (1, 'value');

-- ✅ Other conflict modes also supported
INSERT OR ABORT ...    -- Default behavior
INSERT OR FAIL ...     -- Stop with an error, keeping the rows already written
INSERT OR ROLLBACK ...  -- Rollback entire transaction
```

### Functional Equivalence

| Modern UPSERT | Legacy Syntax | Support |
|---------------|---------------|---------|
| `ON CONFLICT DO NOTHING` | `INSERT OR IGNORE` | ✅ Fully supported |
| `ON CONFLICT REPLACE` | `INSERT OR REPLACE` | ✅ Fully supported |
| `ON CONFLICT DO UPDATE` | See workaround below | ❌ Not available |
| `ON CONFLICT ... RETURNING` | Two statements | ❌ Not available |

**Note:** `INSERT OR IGNORE` and `ON CONFLICT DO NOTHING` are functionally identical - both silently skip the insert if a conflict occurs. The only difference is syntax.

### Workaround for ON CONFLICT DO UPDATE

`ON CONFLICT DO UPDATE` allows partial row updates (only changing specific columns). Since `INSERT OR REPLACE` replaces the entire row, partial updates require application logic:

**Pattern 1: Check-then-update (two statements)**
```sql
-- Try insert first, then update if it failed
INSERT OR IGNORE INTO table (id, data, counter) VALUES (?, ?, 1);
-- If insert was ignored (row exists), update specific columns
UPDATE table SET data = ?, counter = counter + 1 WHERE id = ? AND changes() = 0;
```

**Pattern 2: Conditional with existing values**
```sql
-- First, try to get existing row
SELECT counter FROM table WHERE id = ?;
-- Then INSERT OR REPLACE with computed values
INSERT OR REPLACE INTO table (id, data, counter) VALUES (?, ?, ?);
```

**Pattern 3: Use a transaction for atomicity**
```sql
BEGIN;
INSERT OR IGNORE INTO table (id, data, counter) VALUES (?, ?, 1);
UPDATE table SET counter = counter + 1 WHERE id = ? AND changes() = 0;
COMMIT;
```

### Workaround for RETURNING Clause

The `RETURNING` clause (SQLite 3.35.0+) cannot be combined with UPSERT on virtual tables. Use a separate SELECT:

```sql
-- Instead of: INSERT ... ON CONFLICT DO UPDATE ... RETURNING *
INSERT OR REPLACE INTO table (id, data) VALUES (?, ?);
SELECT * FROM table WHERE id = ?;
```

### Impact

**Applications using modern UPSERT syntax must be updated to use legacy conflict syntax.**

Example migration:
```sql
-- Before (doesn't work with virtual tables)
INSERT INTO table (id, data) VALUES (?, ?) ON CONFLICT DO NOTHING;

-- After (works with virtual tables)
INSERT OR IGNORE INTO table (id, data) VALUES (?, ?);
```

### Why This Limitation Exists

SQLite's virtual table API (`xUpdate` method) does not currently support the modern UPSERT syntax introduced in SQLite 3.24.0 (2018). The `sqlite3_vtab_on_conflict()` function only reports the legacy conflict modes (ROLLBACK, ABORT, FAIL, IGNORE, REPLACE), not the newer UPSERT modes.

This is a **SQLite architectural limitation** that affects all virtual table implementations, not just this extension. Other virtual table implementations (such as FTS5, sqlite-vec, etc.) have the same limitation.

### Future Support

SQLite may add UPSERT support for virtual tables in a future version. When that happens, this extension can be updated to support it. Track SQLite development:
- [SQLite Virtual Tables Documentation](https://www.sqlite.org/vtab.html)
- [SQLite Forum - UPSERT discussions](https://sqlite.org/forum/forum)

### Testing

The extension includes comprehensive tests for INSERT OR IGNORE with:
- Single column primary keys
- Composite primary keys
- All conflict modes (IGNORE, REPLACE, ABORT, FAIL, ROLLBACK)

Run tests:
```bash
cargo test test_insert_or_ignore
```

## `IN (SELECT ...)` With Different Column Types

When an uncompressed `TEXT` or `BLOB` column is matched against a subquery column of a different type, the result can miss rows, repeat them, or include rows that do not match. `UPDATE` and `DELETE` with such a condition change the wrong rows:

```sql
-- code is TEXT, number is INTEGER
SELECT * FROM documents WHERE code IN (SELECT number FROM other);
```

SQLite runs the scan once per value and re-checks each row without converting types. Put a `+` before the column to turn that off (the query then reads the whole table), or cast the subquery column to the same type:

```sql
SELECT * FROM documents WHERE +code IN (SELECT number FROM other);
SELECT * FROM documents WHERE code IN (SELECT CAST(number AS TEXT) FROM other);
```

The cast compares as text, so `'05'` does not match `5`. The same applies to `(a, b) IN (SELECT ...)`. Subqueries of the same type, lists of constants, and joins are not affected.

## Writes That Differ From a Plain Table

SQLite does not pass everything about a statement on to a virtual table:

| Statement | Compressed table |
|-----------|------------------|
| `INSERT` that leaves out a column with a `DEFAULT` | Stores NULL, or fails if the column is `NOT NULL`. Name every such column in the `INSERT`. |
| `INSERT ... RETURNING id` with an automatic id | Returns NULL. Use `last_insert_rowid()`. |
| `INSERT` or `UPDATE` that gives both `rowid` and the `INTEGER PRIMARY KEY` that is its alias | `rowid` wins. A plain table uses the last one listed. |
| `OR FAIL`, `OR IGNORE`, `OR REPLACE` or `OR ROLLBACK` with a broken foreign key or a trigger's `RAISE` | Undoes the statement, with the general error code (1) instead of the constraint's. |
| `OR ABORT` on a table with its own `ON CONFLICT` clause | The clause of the table applies. An `ON CONFLICT FAIL` there acts as `ABORT`. |
| `RAISE(FAIL)` in a trigger, without an `OR` clause | Undoes the statement. A plain table keeps the rows before it. |
| One statement that writes several rows that refer to each other through a foreign key | Each row is checked on its own, so the statement can fail. Make the key `DEFERRABLE INITIALLY DEFERRED`. |
| `UPDATE ... RETURNING` and `DELETE ... RETURNING` | SQLite returns an error for every virtual table. |
| `rowid` in an `INSERT` or `UPDATE` of a `WITHOUT ROWID` table | `INSERT` returns an error, as a plain table does. `UPDATE` ignores it. |

`changes()` also counts a row that was skipped by an `ON CONFLICT IGNORE` in the table definition or a trigger's `RAISE(IGNORE)`, or that an earlier row of the same `UPDATE OR REPLACE` had replaced.

A table whose columns use all three names of the rowid (`rowid`, `_rowid_` and `oid`) needs a primary key without NULLs. Without one, `UPDATE`, `DELETE` and some `OR` conditions return an error.

`zstd_enable` refuses a `STRICT` table: SQLite does not accept the compressed value in its `TEXT` columns.

`zstd_enable` fails on a table that has a column without a type, and leaves the table as it was.

## Keys, Indexes and Constraints on Compressed Columns

Indexes and constraints of a table keep working on what is stored. For a compressed column that is the compressed value, and rows from before `zstd_enable` keep their plain text until they are written again. `zstd_enable` therefore refuses, or skips if you name no columns, every column of a `PRIMARY KEY` or a unique index. It does not look inside expressions, so do not compress a column that is used in:

- a unique index on an expression, such as `lower(title)`, or the `WHERE` of a partial index
- a `CHECK` constraint, such as `CHECK (length(title) < 100)`
- a generated column

Earlier versions compressed key columns, so a table from then can hold the same key twice. `SELECT zstd_disable('documents', 'title')` makes the column plain again. It fails if there are duplicates; find and remove those first:

```sql
SELECT title, count(*) FROM documents GROUP BY title HAVING count(*) > 1;
```

## BLOBs in a Compressed Column

A compressed column is meant for text. Text is stored as a BLOB: the byte `00` and the text, or the byte `01` and the compressed text. A BLOB that you write is stored as it is, so:

| BLOB | Result |
|------|--------|
| `01` followed by a damaged compressed (`zstd`) value, or one that is longer than the connection allows | `INSERT` and `UPDATE` return an error |
| `00` followed by valid UTF-8, or `01` followed by an undamaged compressed text | Read back as that text, without the first byte. This is what the `_zstd_` tables hold, so values can be copied from there. |
| Other valid UTF-8 | Read back as `TEXT` with the same bytes |
| Anything else, such as an image | Read back unchanged |

`zstd_enable` does not check the BLOBs that are already in a column. Reading one of the first kind is then an error. To find BLOBs before you compress a column:

```sql
SELECT count(*) FROM documents WHERE typeof(content) = 'blob';
```

`zstd_disable` returns an error while a column holds a BLOB of the first, third or fourth kind, and leaves the table compressed. Change those rows first, for example with `UPDATE documents SET content = CAST(content AS TEXT)`. BLOBs of the second kind become that text for good. Leave a column that holds BLOBs uncompressed.

## Damaged and Oversized Values

Reading a compressed value that is damaged, or that decompresses to more than the connection's `SQLITE_LIMIT_LENGTH`, returns an error. From a table it is `SQLITE_ERROR` with a message that names the column, not `SQLITE_TOOBIG`, which is for a value that you write or pass to a function. SQLite's default limit is 1,000,000,000 bytes, and decompressing a value of that size takes about twice as much memory. An application that opens files from others can set a lower one with `sqlite3_limit`. `zstd_disable` fails while a table holds such a value; update or delete that row first.

## Attached and Temporary Databases

`zstd_enable`, `zstd_disable`, `zstd_columns` and `zstd_stats` work on the main database only. A compressed table in an attached database can be read and written; it uses the `_zstd_<table>` of its own database. To enable or disable compression there, open that file as the main database.

A compressed table made by hand with `CREATE VIRTUAL TABLE ... USING zstd(...)` must be in the same database as the table that stores its rows.

## Interrupted Calls

`zstd_enable` and `zstd_disable` use a transaction of their own, so they return an error inside another one. If they fail, for example because another connection is reading and `COMMIT` times out, they roll back and leave the table as it was.

With SQLite older than 3.35, a call stopped by `sqlite3_interrupt` can leave the transaction open. Run `ROLLBACK` after such an error, or everything the connection writes later stays uncommitted.

## Views and Triggers

Views, and triggers on other tables, keep using the compressed table and see its text. `zstd_enable` and `zstd_disable` create some of them again for this. Both return an error and change nothing if a view or trigger that works would stop working. For `zstd_enable` this is so if one uses `ON CONFLICT ... DO UPDATE` on the table, one of its generated columns, or `INDEXED BY`.

A virtual table does not fill in defaults, so `zstd_enable` also returns an error if a trigger on another table inserts into the table without naming every column that has a `DEFAULT`. Name the column and its value in the trigger.

A trigger **on** the compressed table belongs to the underlying table `_zstd_<table>`, because SQLite allows no triggers on a virtual table. It sees what is stored:

- `zstd_enable` returns an error if such a trigger uses a compressed column as `new.content` or `old.content`. Write `zstd_decompress_marked(new.content)` in the trigger before you enable compression. This also works on plain text.
- `zstd_enable` does not notice a trigger that reads a compressed column from the table by name, such as `INSERT INTO log SELECT content FROM documents WHERE id = new.id`. It would read the compressed value. Use `zstd_decompress_marked(content)` there too.
- To add a trigger to a table that is already compressed, create it `ON _zstd_documents`.

Earlier versions left views and triggers reading the compressed values. To repair such a file, run `zstd_disable` and then `zstd_enable` on the table.

## Dropping a Compressed Table

`DROP TABLE docs` on a compressed table removes only the name. The rows stay in `_zstd_docs`, and `_zstd_config` still lists the columns. To drop a table for good, call `zstd_disable` first.

If it is already dropped, `zstd_disable` brings the table back with its rows:

```sql
SELECT zstd_disable('docs');
```

If another table has been created as `docs` since, `zstd_disable('docs')` and `zstd_enable('docs')` return an error. Move the new table out of the way first:

```sql
ALTER TABLE docs RENAME TO docs_new;
SELECT zstd_disable('docs');
```

To delete the old rows instead:

```sql
DROP TABLE _zstd_docs;
DELETE FROM _zstd_config WHERE table_name = 'docs';
```

A script that replaces a table (creates a new one, copies the rows, drops the old one and renames) has the same effect. Run `zstd_disable` before it and `zstd_enable` after it.

## Custom Collations

A column with an application-defined collation needs that collation registered before the connection first uses the table. If it is registered later, comparisons on that column use `BINARY` until the connection is reopened.

## Composite Primary Keys

### Support

Composite primary keys **ARE fully supported**. The virtual table correctly:
- ✅ Preserves PRIMARY KEY constraints from the original table
- ✅ Enforces constraints on INSERT/UPDATE
- ✅ Works with INSERT OR IGNORE for composite keys
- ✅ Works with INSERT OR REPLACE for composite keys

Example:
```sql
CREATE TABLE records (
    source_id INTEGER,
    record_key TEXT,
    data TEXT,
    PRIMARY KEY (source_id, record_key)
);

SELECT zstd_enable('records', 'data');

-- Both columns are part of the primary key - works correctly
INSERT OR IGNORE INTO records VALUES (1, 'KEY1', 'value');
INSERT OR IGNORE INTO records VALUES (1, 'KEY1', 'duplicate'); -- Silently ignored
```

### Keys and Tools That Read the Schema

The underlying table `_zstd_records` holds the primary key and its index. The compressed table itself only declares a key that is a single `INTEGER PRIMARY KEY` column. For every other key (composite, `TEXT`, `BIGINT`), `PRAGMA table_info('records')` shows no primary key and `PRAGMA index_list('records')` shows no index. Tools that need them can read `_zstd_records`.

### Foreign Keys to a Compressed Table

A foreign key must refer to the underlying table. `zstd_enable` changes the ones that exist. In a table created later, write the underlying name, or every write to it fails with `foreign key mismatch` while `PRAGMA foreign_keys` is on:

```sql
CREATE TABLE notes (doc_id INTEGER REFERENCES _zstd_documents (id));
```

## Summary

- ✅ **All legacy ON CONFLICT modes supported** (INSERT OR IGNORE, INSERT OR REPLACE, etc.)
- ✅ **Composite primary keys supported**
- ❌ **Modern UPSERT syntax not supported** (SQLite limitation, not extension bug)
- ✅ **Simple workaround available** (use INSERT OR IGNORE instead)
