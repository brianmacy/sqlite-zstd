# sqlite-zstd

[![CI](https://github.com/brianmacy/sqlite-zstd/workflows/CI/badge.svg)](https://github.com/brianmacy/sqlite-zstd/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Rust Edition](https://img.shields.io/badge/rust-edition%202024-orange.svg)](https://doc.rust-lang.org/edition-guide/)

SQLite extension for seamless TEXT field compression using Zstandard (zstd).

## Installation

Build the extension:

```bash
cargo build --release --features loadable_extension
```

### macOS

The system SQLite on macOS has extension loading disabled. Use Homebrew's SQLite:

```bash
# Install Homebrew SQLite
brew install sqlite

# Use Homebrew's sqlite3 (not /usr/bin/sqlite3)
/opt/homebrew/opt/sqlite/bin/sqlite3 mydb.db
```

Then load the extension:

```sql
.load ./target/release/libsqlite_zstd
```

### Linux

```sql
.load ./target/release/libsqlite_zstd
```

## Seamless Compression

Enable transparent compression on any table. Once enabled, INSERT/UPDATE automatically compress and SELECT automatically decompresses - no changes to your queries.

### Enable Compression

```sql
CREATE TABLE documents (
    id INTEGER PRIMARY KEY,
    title TEXT,
    author TEXT,
    content TEXT,
    metadata TEXT
);

-- Enable compression for all TEXT columns in the table that are not part of a key
SELECT zstd_enable('documents');

-- Or enable for specific columns only
SELECT zstd_enable('documents', 'content', 'metadata');
```

A column that is part of a `PRIMARY KEY` or a unique index is not compressed, because the index would no longer find every duplicate. `zstd_enable('documents')` skips such columns and names them in its result; naming one in the call is an error. See [KNOWN_ISSUES.md](KNOWN_ISSUES.md#keys-indexes-and-constraints-on-compressed-columns).

### Use the Table Normally

```sql
-- These just work - compression/decompression is automatic
INSERT INTO documents (title, author, content, metadata)
VALUES ('My Doc', 'Alice', 'Very large content here...', '{"large": "json"}');

SELECT * FROM documents;  -- content and metadata are automatically decompressed

UPDATE documents SET content = 'Updated content' WHERE id = 1;
```

### Rows From Before

`zstd_enable` does not compress the rows that a table already has. A row's column is compressed when an `UPDATE` sets it. An `UPDATE` that only sets other columns leaves it as it was, so old rows do not become compressed over time (with SQLite older than 3.37 they do). To compress them all, set the column to itself:

```sql
UPDATE documents SET content = content;
```

### Disable Compression

```sql
-- Disable compression for the entire table (decompresses all data)
SELECT zstd_disable('documents');

-- Disable for a specific column only
SELECT zstd_disable('documents', 'content');
```

`zstd_disable` returns an error if the table is not the one `zstd_enable` made. This happens when the compressed table was dropped and another took its name; see [KNOWN_ISSUES.md](KNOWN_ISSUES.md#dropping-a-compressed-table). Both functions work on the main database only.

### Query Optimization

Equality conditions on uncompressed columns are passed to the underlying table, so they use its indexes:

```sql
-- Uses the underlying table's index, in any order
SELECT * FROM documents WHERE id = 1;
SELECT * FROM documents WHERE author = 'x' AND id = 1;
```

Everything else returns the right rows but reads the whole table: ranges, conditions on compressed columns, `rowid`, and a `COLLATE` in the query that differs from the column's own. An equality condition also reads the whole table when the types differ in a way that makes SQLite convert the column, such as a `TEXT` column compared with an `INTEGER` column. Put the columns you look up by in an index and leave them uncompressed.

`EXPLAIN QUERY PLAN` lists the positions of the columns that were passed down (0 is the first column):

```sql
EXPLAIN QUERY PLAN SELECT * FROM documents WHERE id = 1;
-- Shows: SCAN documents VIRTUAL TABLE INDEX 0:0
```

### Efficient Joins on Compressed Columns

By default, joins on compressed columns decompress both sides for comparison. For equality joins, query the underlying `_zstd_<table>` tables directly to compare compressed BLOBs (zstd output is deterministic):

```sql
-- Inefficient: decompresses both sides
SELECT a.content FROM documents a
JOIN other_docs b ON a.content = b.content;

-- Efficient: compares compressed BLOBs directly using raw tables
SELECT zstd_decompress_marked(a.content) FROM _zstd_documents a
JOIN _zstd_other_docs b ON a.content = b.content;
```

Note: This only works for equality comparisons. Ordering comparisons (`<`, `>`) require decompression.

### Introspection

```sql
-- List compressed columns in a table
SELECT zstd_columns('documents');
-- Returns: content, metadata

-- Get compression statistics
SELECT zstd_stats('documents');
-- Returns per-column stats: original size, compressed size, ratio
```

`zstd_enable`, `zstd_disable`, `zstd_columns` and `zstd_stats` only run when called directly. SQLite refuses them inside
views and triggers, so a database file from someone else cannot call them.

`zstd_enable` refuses a table if a column name or type has a `:`, a `|`, a comma outside parentheses, unmatched
parentheses, or a space at either end.

## Low-Level Functions

For manual control, these functions are also available:

| Function | Description |
|----------|-------------|
| `zstd_compress(text)` | Compress text, returns BLOB |
| `zstd_compress(text, level)` | Compress with level 1-22 (default: 3) |
| `zstd_decompress(blob)` | Decompress BLOB back to TEXT |

```sql
-- Manual compression
SELECT zstd_compress('Hello, World!');
SELECT zstd_compress('Hello, World!', 19);  -- Higher compression level
SELECT zstd_decompress(zstd_compress('Hello, World!'));
```

## Compression Levels

| Level | Speed | Compression |
|-------|-------|-------------|
| 1 | Fastest | Lowest |
| 3 | Default | Balanced |
| 19 | Slow | High |
| 22 | Slowest | Maximum |

For most TEXT data, the default level (3) provides a good balance. Use higher levels (19-22) for archival or when storage is critical.

## Smart Compression

The extension uses a **marker byte protocol** for intelligent compression:

- **Small strings** (< 64 bytes): Stored uncompressed with `0x00` marker
  - Avoids compression overhead for short text
  - Examples: names, titles, short descriptions

- **Large strings** (≥ 64 bytes): Compressed with zstd, prefixed with `0x01` marker
  - Only compressed if it actually reduces size
  - Falls back to uncompressed if compression doesn't help

This approach:
- Optimizes storage automatically without configuration
- Ensures deterministic compression (same input = same output)
- Enables efficient equality joins on compressed columns

## ON CONFLICT Support

The virtual table implementation supports all **legacy** SQLite ON CONFLICT clauses:

```sql
-- Replace existing row if there's a conflict
INSERT OR REPLACE INTO documents (id, title, content)
VALUES (1, 'Updated', 'New content');

-- Ignore the insert if there's a conflict (functionally identical to ON CONFLICT DO NOTHING)
INSERT OR IGNORE INTO documents (id, title, content)
VALUES (1, 'Will be ignored', 'If id=1 exists');

-- Other conflict modes
INSERT OR ABORT ...   -- Abort the current statement (default)
INSERT OR FAIL ...    -- Stop with an error, keeping the rows already written
INSERT OR ROLLBACK ...  -- Rollback the entire transaction
```

`UPDATE OR ...` takes the same clauses. `tests/writes.rs` compares each with a plain table.

**Note:** Modern UPSERT syntax (`INSERT ... ON CONFLICT DO NOTHING`) is not supported for virtual tables due to a SQLite limitation. Use `INSERT OR IGNORE` instead - they are functionally equivalent. See [KNOWN_ISSUES.md](KNOWN_ISSUES.md) for details.

This was impossible with the previous view+triggers architecture and is a major advantage of virtual tables.

## How It Works

When you call `zstd_enable()`, the extension:

1. Registers the `zstd` virtual table module with SQLite
2. Renames the original table (e.g., `documents` → `_zstd_documents`)
3. Creates a virtual table with the original table name
4. Stores configuration in `_zstd_config` table
5. Points views and triggers that use the table at the virtual table; a trigger on the table itself moves to `_zstd_documents` and sees the stored values (see [KNOWN_ISSUES.md](KNOWN_ISSUES.md#views-and-triggers))

The virtual table:
- Intercepts all INSERT/UPDATE operations to compress TEXT columns
- Intercepts all SELECT operations to decompress compressed columns
- Supports ON CONFLICT clauses (REPLACE, IGNORE, etc.)
- Provides direct control over read/write operations

This approach uses standard SQL types and works with all ORMs and database tools.

## Performance

See [BENCHMARKS.md](BENCHMARKS.md) for detailed performance measurements.

**Highlights:**
- **Compression**: Up to 3.5 GiB/s throughput
- **Decompression**: Up to 4.1 GiB/s throughput
- **INSERT**: 333K rows/second with compression
- **Filtered SELECT**: 333K queries/second (WHERE clause optimization)
- **Space savings**: 60-99% depending on data type

## Examples

Run the included examples to see the extension in action:

```bash
# Basic usage walkthrough
cargo run --example basic_usage

# ON CONFLICT demonstrations
cargo run --example on_conflict
```

## Testing with SQLite CLI

Build the loadable extension and test with real SQLite:

```bash
# Build release extension
cargo build --release --features loadable_extension

# Test with Homebrew SQLite (macOS)
/opt/homebrew/opt/sqlite/bin/sqlite3 :memory: < test_extension.sql

# Or use interactively
/opt/homebrew/opt/sqlite/bin/sqlite3 test.db
```

## License

Apache License 2.0
