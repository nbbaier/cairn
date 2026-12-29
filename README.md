# cairn

An embedded temporal document database built on SQLite.

## What is cairn?

Cairn is an in-process, schema-flexible document database with automatic versioning and time-travel queries. Every insert, update, and delete is recorded — nothing is destroyed unless you explicitly erase it. The storage engine is SQLite (via rusqlite), so your database is a single file on disk.

Inspired by [Endatabas](https://www.endatabas.com/). Think of it as what Endatabas would look like if it were embedded like SQLite instead of running as a server.

See [GLOSSARY.md](GLOSSARY.md) for the shared domain vocabulary and
[docs/decisions.md](docs/decisions.md) for design rationale.

## Status

The storage engine (`cairndb-core`) and a first SQL surface over it (`Database::sql`, see [SQL](#sql)) are implemented. [docs/roadmap.md](docs/roadmap.md) has the milestones and the Endb SQL compatibility matrix.

## Features

- **Schema-last document storage** — tables are auto-created on first insert, no schema declaration needed
- **Automatic versioning** — updates and deletes preserve full history in append-only history tables
- **Time-travel queries** — query documents as they existed at any point in time
- **Range queries** — query all document versions active during a time range
- **Soft delete** — `delete` removes from current state but preserves history
- **Erasure** — `erase` removes current and historical document versions while retaining an erasure audit record
- **UUIDv7 document IDs** — time-sortable, globally unique
- **JSON Merge Patch updates** — partial updates via RFC 7396 (set a key to `null` to remove it)
- **Thread-safe** — `Database` is `Send + Sync`, safe to share via `Arc`
- **WAL mode** — enabled by default for concurrent read performance
- **In-memory or file-backed** — `open_in_memory()` for tests, `open(path)` for persistence
- **SQL** — `db.sql()` runs INSERT (including Endb-style document literals), SELECT with `FOR SYSTEM_TIME`, UPDATE, DELETE, ERASE and CREATE TABLE

## Usage

```rust
use cairndb::Database;
use serde_json::json;

// Open a database (file-backed or in-memory)
let db = Database::open("my.db")?;
// let db = Database::open_in_memory()?;

// Insert a document — table is auto-created
let doc = db.insert("sensors", json!({
    "device_id": "thermometer-1",
    "reading": 72.4,
    "location": {"building": "A", "floor": 3}
}))?;
println!("Inserted {} at {}", doc.id(), doc.system_time());

// Update with JSON Merge Patch
let updated = db.update("sensors", doc.id(), json!({
    "reading": 73.1
}))?;
// "device_id" and "location" are preserved, "reading" is patched

// Query all current documents in a table
let results = db.query("sensors")?;
for doc in results.documents() {
    println!("{}: {:?}", doc.id(), doc.data());
}

// Get a single document by ID
let fetched = db.get("sensors", doc.id())?;

// Time-travel: query state at a specific timestamp
let snapshot = db.query_at("sensors", "2026-04-01T00:00:00.000Z")?;

// Range query: all versions active during a time window
let history = db.query_between(
    "sensors",
    "2026-04-01T00:00:00.000Z",
    "2026-04-09T00:00:00.000Z",
)?;

// Full history: every version of every document
let all = db.query_all("sensors")?;

// Soft delete (preserved in history with _op='DELETE')
db.delete("sensors", doc.id())?;

// Erasure (document versions removed, audit metadata retained in _erasure_log)
db.erase("sensors", doc.id())?;
```

## SQL

`Database::sql` parses one statement and runs it against the same storage
engine as the methods above. Every statement returns a `QueryResult`: the
matching or written documents, or an empty result for statements that return
nothing.

```rust
// Tables are created on first insert; CREATE TABLE is optional.
db.sql("CREATE TABLE sensors")?;

// INSERT, as column/value lists or as an Endb-style document literal.
db.sql("INSERT INTO sensors (device_id, reading) VALUES ('thermometer-1', 72.4)")?;
let inserted = db.sql(
    "INSERT INTO sensors {device_id: 'thermometer-2', location: {floor: 3}, tags: ['a', 'b']}",
)?;
let id = inserted.documents()[0].id().to_string();

// SELECT: current state, one document, or time travel.
db.sql("SELECT * FROM sensors")?;
db.sql(&format!("SELECT * FROM sensors WHERE _id = '{id}'"))?;
db.sql("SELECT * FROM sensors FOR SYSTEM_TIME AS OF '2026-04-01T00:00:00.000Z'")?;
db.sql(
    "SELECT * FROM sensors FOR SYSTEM_TIME \
     BETWEEN '2026-04-01T00:00:00.000Z' AND '2026-04-09T00:00:00.000Z'",
)?;
db.sql("SELECT * FROM sensors FOR SYSTEM_TIME ALL")?;

// UPDATE: the SET list is a JSON Merge Patch (SET x = NULL removes x).
db.sql(&format!("UPDATE sensors SET reading = 73.1, tags = NULL WHERE _id = '{id}'"))?;

// DELETE keeps history; ERASE removes it.
db.sql(&format!("DELETE FROM sensors WHERE _id = '{id}'"))?;
db.sql(&format!("ERASE FROM sensors WHERE _id = '{id}'"))?;
```

This is deliberately a small subset. Writes address one document by
`WHERE _id = '<id>'`, SELECT is `SELECT *` from one table, and values are
literals. Anything else (projections, arbitrary `WHERE`, `ORDER BY`, joins,
multi-row inserts, …) is rejected with an `unsupported: …` error naming the
construct rather than partly executed.

## API Reference

### `Database`

| Method | Description |
|--------|-------------|
| `Database::open(path)` | Open or create a file-backed database |
| `Database::open_in_memory()` | Create an in-memory database |
| `create_table(name)` | Explicitly create a table (idempotent; tables are also auto-created on insert) |
| `insert(table, data)` | Insert a JSON object as a new document, returns `Document` |
| `update(table, id, patch)` | Apply a JSON Merge Patch (RFC 7396) to an existing document |
| `delete(table, id)` | Soft-delete a document (removed from current state, preserved in history) |
| `erase(table, id)` | Permanently erase a document from current state and all history |
| `get(table, id)` | Retrieve a single document by ID |
| `query(table)` | Return all current (non-deleted) documents in a table |
| `query_all(table)` | Return every version of every document (history + current) |
| `query_at(table, timestamp)` | Return documents as they existed at an ISO 8601 UTC timestamp |
| `query_between(table, from, to)` | Return all versions active during the half-open range `[from, to)` |
| `sql(statement)` | Parse and run one SQL statement (see [SQL](#sql)) |

Table names must match `[A-Za-z_][A-Za-z0-9_]*` and, as in SQLite, are
case-insensitive: `Sensors` and `sensors` are the same table.

### `Document`

Each `Document` value represents one document version. Full-history and temporal
range queries can return several versions sharing the same document ID.

| Method | Description |
|--------|-------------|
| `id()` | UUIDv7 document ID |
| `data()` | JSON data as a `serde_json::Map` |
| `get(key)` | Get a value by key from the document data |
| `system_time()` | ISO 8601 UTC timestamp of creation/last modification |
| `txn_id()` | Transaction ID |
| `op()` | For a historical version, the operation that ended it (`"UPDATE"` or `"DELETE"`); `None` for a current version |
| `valid_to()` | For a historical version, when it stopped being current, in epoch milliseconds; `None` for a current version |

Historical versions currently return the ending transaction ID rather than the
creating transaction ID. [Decision #26](docs/decisions.md#26-version-transaction-identity-creating-write)
records the intended consistent meaning and the implementation gap.

### `QueryResult`

| Method | Description |
|--------|-------------|
| `len()` | Number of returned document versions |
| `is_empty()` | Whether the result is empty |
| `documents()` | Borrow the documents as a slice |
| `into_documents()` | Consume into a `Vec<Document>` |

Implements `IntoIterator` for both owned and borrowed iteration.

### Error types

`cairndb::Error` has two variants, one per layer. The inner types are re-exported as `cairndb::CoreError` and `cairndb::ParseError`, so `Error::Core(CoreError::TableNotFound(_))` can be matched without depending on the inner crates:

- `Error::Core(CoreError)` — the storage engine: `Sqlite`, `Json` (including a non-object document or one nested more than 127 levels deep), `InvalidPath`, `InvalidTimestamp`, `TableNotFound`, `DocumentNotFound`, `InvalidTableName`, `CorruptedData`.
- `Error::Parse(ParseError)` — `Database::sql` only: `Parse` for malformed SQL, `Unsupported` for SQL outside the implemented subset.

## Build and Test

```sh
cargo build
cargo test --workspace
```

## Project Structure

```
cairn/
├── Cargo.toml               # Workspace root
├── cairndb/                 # Public facade: Database, including Database::sql
│   ├── src/
│   │   ├── lib.rs           # Database (delegates to cairndb-core)
│   │   ├── sql.rs           # Statement IR -> storage-engine calls
│   │   └── error.rs         # Error (Core | Parse)
│   └── tests/               # End-to-end tests, one file per SQL statement
├── cairndb-core/            # Storage engine (rusqlite, serde_json, uuid)
│   └── src/
│       ├── lib.rs           # Public exports: Database, Document, QueryResult, Error
│       ├── db.rs            # Database struct and public API methods
│       ├── document.rs      # Document and QueryResult types
│       ├── error.rs         # Error enum
│       ├── schema.rs        # Physical tables, triggers, table-name validation
│       ├── storage.rs       # Insert, update, delete, erase and query implementations
│       └── versioning.rs    # Write-transaction lifecycle and trigger context
├── cairndb-parser/          # SQL -> typed Statement IR (sqlparser-rs + custom parsers)
│   └── src/
│       ├── parse.rs         # Entry point: routes by first keyword
│       ├── ir.rs            # Statement, Filter, TemporalClause
│       ├── standard.rs      # SELECT, UPDATE, DELETE, CREATE TABLE via sqlparser-rs
│       ├── temporal.rs      # FOR SYSTEM_TIME clause extraction
│       ├── insert.rs        # INSERT (column/value and document-literal forms)
│       ├── doc_literal.rs   # Endb-style document literals
│       ├── erase.rs         # ERASE
│       └── scanner.rs       # Cursor shared by the hand-written parsers
└── docs/                    # Spec, roadmap, decision log, contributor guides
```

`cairndb-core` and `cairndb-parser` never depend on each other; only `cairndb`
depends on both.

## License

TBD
