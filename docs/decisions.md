# Implementation Decisions

Recorded from the initial design interview (April 2026). These decisions guided the v0.1 storage layer implementation.

## 1. Foundation: Vanilla SQLite

**Decision:** Start on vanilla SQLite, migrate to Turso later.

**Rationale:** The v0.1 scope doesn't require Turso's CDC or MVCC. Starting on SQLite lets us validate the temporal SQL parser and query compiler -- the hard, novel parts -- without fighting Turso's beta instability. The versioning layer is designed behind an abstraction so swapping triggers for CDC later is a controlled migration, not a rewrite.

## 2. Build Order: Storage Layer First

**Decision:** Build the storage and versioning layer before the parser.

**Rationale:** The physical schema is well-defined and relatively straightforward. Once the storage layer exists, it can be exercised directly from Rust with raw SQL. This gives us a working "temporal SQLite" immediately, even if the interface is ugly. The parser is the harder, riskier piece -- building it second means we already have a proven compilation target.

## 3. Project Structure: Cargo Workspace

**Decision:** Cargo workspace from day one with three crates: `cairndb`, `cairndb-core`, `cairndb-parser`.

**Rationale:** `cairndb-core` and `cairndb-parser` have zero dependency on each other. Keeping them separate enforces that boundary. The parser will eventually be substantial code; isolating it means it can be tested, fuzzed, and benchmarked independently. The cost is minimal -- three `Cargo.toml` files and a `[workspace]` block.

## 4. Project Name: cairndb

**Decision:** Use `cairndb` as the project and crate name.

**Rationale:** `cairn` is taken on crates.io. `cairndb` reads as a single compound word (like `surrealdb`, `redb`) -- the dominant convention for Rust database crates. `cairn-db` with the hyphen implies a namespace relationship and produces the awkward `cairn_db` module path. The full crate family: `cairndb`, `cairndb-core`, `cairndb-parser`.

## 5. SQLite Binding: rusqlite with bundled

**Decision:** Use `rusqlite` with the `bundled` feature.

**Rationale:** It's the standard Rust SQLite binding. The `bundled` feature compiles SQLite from source so users don't need a system install. When migrating to Turso later, the swap happens at the `libsqlite3-sys` linking layer -- `rusqlite` continues to work as the Rust-side interface.

## 6. Document IDs: UUIDv7

**Decision:** UUIDv7 (RFC 9562), stored as TEXT in standard hyphenated format.

**Rationale:** Time-sortable IDs mean `ORDER BY _id` gives roughly chronological order for free. B-tree friendly -- sequential inserts don't fragment the index like UUIDv4. Globally unique without coordination, which matters if sync/replication is added later. TEXT storage is slightly wasteful vs 16-byte BLOB, but human-readable in SQLite tooling. For an embedded database aimed at developers, debuggability wins.

## 7. Timestamps: Integer Milliseconds Since Epoch

**Decision:** Integer milliseconds since Unix epoch for all internal timestamp columns.

**Rationale:** Every temporal query hits timestamp columns. Integer comparison is faster than string comparison, and this is the hot path on every query. 8 bytes vs ~24 bytes per timestamp, with 2-3 timestamp columns per row in both current and history tables. The public API still accepts and returns ISO 8601 strings -- conversion happens in the Rust layer, transparent to the user. Millisecond precision is sufficient for an embedded single-process database.

## 8. Versioning Mechanism: SQLite BEFORE Triggers

**Decision:** Use SQLite BEFORE triggers to capture before-images into history tables.

**Rationale:** Atomicity is guaranteed -- the trigger runs inside the same transaction as the mutation. Fewer round-trips between Rust and SQLite compared to a Rust-layer interceptor. The "fragile" concern from the spec applies to user-controlled schemas; here, cairndb owns the physical schema entirely. When migrating to Turso CDC, we just drop the triggers -- the history table schema stays identical.

## 9. Transaction Context: Regular System Table

**Decision:** Pass transaction IDs to triggers via a regular system table `_cairn_tx_context` (not a temp table as originally planned).

**Rationale:** The original plan called for a connection-scoped temp table, but SQLite prohibits main-schema triggers from referencing objects in the temp schema. The table is cleared before each write (`DELETE FROM _cairn_tx_context`) and populated with the current txn_id and timestamp. Safe because `Mutex` serializes all access -- no concurrent writers can corrupt its state.

**Note:** This was a deviation discovered during implementation. The interview originally decided on a temp table approach, but the SQLite constraint required the change.

## 10. Table Creation: Both Lazy and Explicit

**Decision:** Lazy auto-creation on first insert, with explicit `create_table()` also supported.

**Rationale:** The spec says "INSERT INTO events {...} auto-creates the table if it doesn't exist" -- zero ceremony is a core ergonomic feature. But explicit creation is also valuable for documentation, tooling, or future table-level configuration. The same `ensure_table()` function is called either way.

## 11. Error Handling: Single Enum with thiserror

**Decision:** Single `cairndb::Error` enum with `thiserror` derives.

**Rationale:** Standard pattern for Rust library crates. The error surface is small enough for v0.1 that one enum covers it. `thiserror` provides `Display`, `Error` trait impl, and `#[from]` for automatic conversion from `rusqlite::Error`, `serde_json::Error`, etc. Can be split into per-crate errors later as a backwards-compatible refactor.

## 12. Query Results: Custom Document Type

**Decision:** Custom `Document` struct wrapping a `serde_json::Map<String, Value>` with system metadata accessors.

**Rationale:** The database is document-oriented, so results should feel like documents. `Document` exposes `.id()`, `.system_time()`, `.data()` as first-class methods while hiding the physical schema (`_data`, `_id`, `_valid_from`). Implements `Serialize` for JSON output. `QueryResult` wraps `Vec<Document>` with iteration support.

## 13. Concurrency: Mutex-Wrapped Connection

**Decision:** Single `rusqlite::Connection` behind `std::sync::Mutex`. `Database` is `Send + Sync`.

**Rationale:** An embedded database that isn't `Send + Sync` is surprisingly annoying to use in real Rust applications. A single Mutex-wrapped connection is the simplest correct concurrent implementation. The serialization isn't a problem for the embedded use case. Upgradeable to a reader/writer pool later without changing the public API. WAL mode enabled by default.

## 14. Testing: In-Memory by Default

**Decision:** In-memory SQLite databases for unit tests, with a small number of on-disk integration tests.

**Rationale:** In-memory is fast, no cleanup needed, and sufficient for testing the storage schema, triggers, and query logic. A few on-disk tests verify persistence, WAL mode, and file handling.

---

# Parser Milestone Decisions

Recorded from the parser design interview (April 2026). These decisions guide the v0.1 parser and query compiler implementation.

## 15. Target SQL Dialect: Endb SQL Compatibility

**Decision:** The long-term target dialect is the Endatabas SQL reference (https://docs.endatabas.com/sql/). Feature parity will be reached incrementally across multiple milestones.

**Rationale:** Endb's SQL dialect is purpose-built for a temporal document database -- exactly what cairndb is. It covers document literals, time-travel queries, period predicates, path navigation, schema introspection, and schemaless DML. Adopting it as the north star avoids inventing a bespoke dialect and gives users a well-documented reference.

## 16. Parser Scope: v0.1 Statement Set

**Decision:** The v0.1 parser supports the following statements, all mapping to the existing `cairndb-core` Rust API:

1. `INSERT INTO <table> (cols) VALUES (vals)` -- column/value form
2. `INSERT INTO <table> {key: val, ...}` -- document literal form
3. `SELECT * FROM <table>` -- current state
4. `SELECT * FROM <table> WHERE _id = <id>` -- single document
5. `SELECT * FROM <table> FOR SYSTEM_TIME AS OF <ts>` -- time travel
6. `SELECT * FROM <table> FOR SYSTEM_TIME BETWEEN <ts1> AND <ts2>` -- time range
7. `SELECT * FROM <table> FOR SYSTEM_TIME ALL` -- full history
8. `UPDATE <table> SET col = val, ... WHERE _id = <id>` -- merge patch
9. `DELETE FROM <table> WHERE _id = <id>` -- soft delete
10. `ERASE FROM <table> WHERE _id = <id>` -- permanent removal
11. `CREATE TABLE <table>` -- explicit table creation

Mutations are ID-addressed only (WHERE _id = ...). Arbitrary WHERE clauses on mutations are deferred to v0.2+.

**Rationale:** This set covers every method on the existing `Database` API. ID-addressed mutations match the core's design. Arbitrary WHERE on mutations requires either extending the core with filtered operations or query-then-loop in the facade -- both are v0.2 concerns.

## 17. Base Parser: sqlparser-rs as Dependency

**Decision:** Use `sqlparser-rs` as a dependency (not a fork) for parsing standard SQL constructs. The spec's original plan to fork Turso's parser is abandoned.

**Rationale:** `sqlparser-rs` is the dominant Rust SQL parser (~4.5k stars, actively maintained, used by DataFusion/GlueSQL). It handles the full SQLite dialect. Forking Turso's parser only made sense when building on Turso's engine, which is deferred (Decision #1). Using `sqlparser-rs` as a dependency (not fork) means we get upstream improvements for free.

## 18. Parsing Strategy: Hybrid Custom + sqlparser-rs

**Decision:** Custom hand-written parsers for INSERT (both forms) and ERASE. For SELECT, strip `FOR SYSTEM_TIME` clauses before parsing, then use `sqlparser-rs`. Use `sqlparser-rs` directly for UPDATE, DELETE, and CREATE TABLE.

The dispatch order is: try custom parsers first (INSERT, ERASE), fall back to `sqlparser-rs` for everything else.

**Rationale:** INSERT needs custom parsing for document literal syntax (`{key: val}`), which `sqlparser-rs` cannot handle. ERASE is a non-standard statement `sqlparser-rs` won't recognize. `FOR SYSTEM_TIME` is a non-standard clause on otherwise-standard SELECT statements -- stripping it before parsing lets `sqlparser-rs` handle the rest of the SELECT (expressions, WHERE, etc.), which positions well for v0.2+ when SELECT gains projections, JOINs, and arbitrary WHERE. UPDATE, DELETE, and CREATE TABLE are standard SQL that `sqlparser-rs` parses natively.

## 19. Document Literal Value Types: Medium Set

**Decision:** The document literal parser supports: strings (single-quoted), integers, floats, booleans (`true`/`false`), null, nested objects (`{key: val}`), and arrays (`[val, ...]`). Bare date/time literals (unquoted `2024-01-01`) are deferred.

**Rationale:** Nested objects and arrays are essential for a document database. Bare date literals create parsing ambiguity with arithmetic expressions (`2024-01-01` = `2024 - 1 - 1 = 2022`) -- the spec already flagged this as an open question. Users pass dates as quoted strings (`'2024-01-01'`) for now. This matches Endb's `TIMESTAMP '...'` / `DATE '...'` keyword-prefixed alternative.

## 20. Compilation Target: Intermediate Representation

**Decision:** The parser produces a typed IR (`Statement` enum) that the `cairndb` facade dispatches against the `cairndb-core` Rust API. The parser does NOT emit raw SQL strings.

**Rationale:** The core Rust API already handles trigger management, transaction context, timestamp formatting, and all storage complexity. Emitting raw SQL would duplicate that logic and bypass safety guarantees. A typed IR keeps `cairndb-parser` independent of `cairndb-core` (they have zero dependency on each other, per Decision #3) and makes the parser's output testable in isolation.

## 21. IR Design: Extensible Statement Enum

**Decision:** The IR uses a `Statement` enum with a `Filter` type for extensibility:

```rust
enum Statement {
    Insert { table: String, data: Map<String, Value> },
    Select { table: String, filter: Option<Filter>, temporal: Option<TemporalClause> },
    Update { table: String, filter: Filter, patch: Map<String, Value> },
    Delete { table: String, filter: Filter },
    Erase { table: String, filter: Filter },
    CreateTable { table: String },
}

enum Filter {
    ById(String),
}

enum TemporalClause {
    AsOf(String),
    Between { from: String, to: String },
    All,
}
```

Timestamps are raw strings (core layer validates). `Filter` is extensible for v0.2+ (`Where(Expr)` variant).

**Rationale:** The IR reflects SQL structure rather than core API method signatures -- that mapping is the facade's responsibility. Merging `SELECT *` and `SELECT WHERE _id = ?` into one `Select` variant with optional fields is honest to the SQL and easier to extend. `serde_json::Map<String, Value>` for data reuses the existing type used throughout `cairndb-core`.

## 22. SQL Dispatch: cairndb Facade Crate

**Decision:** SQL-to-core-API dispatch lives in the `cairndb` facade crate via a new `Database::sql()` method. This method parses SQL via `cairndb-parser`, pattern-matches on the `Statement` IR, and calls the appropriate `cairndb-core` method.

**Rationale:** `cairndb` is the only crate that depends on both parser and core. It's the public API users interact with. This keeps the two lower crates independent of each other, exactly as designed in Decision #3.

## 23. INSERT Syntax: Column/Value and Document Literal

**Decision:** Support both Endb-style column/value syntax and document literal syntax for INSERT:

```sql
-- Column/value (standard SQL, parsed by custom INSERT parser)
INSERT INTO events (name, status) VALUES ('deploy', 'pending')

-- Document literal (Endb-style, parsed by custom INSERT parser)
INSERT INTO events {name: 'deploy', status: 'pending'}
```

Both forms produce the same IR: `Statement::Insert { table, data }` with a `serde_json::Map`.

**Rationale:** Column/value is standard SQL and what `sqlparser-rs` would parse (though we use our custom parser for both INSERT forms for consistency). Document literal is Endb's signature syntax and more natural for a document database. Supporting both from v0.1 means neither form is a second-class citizen.

## 24. v0.1 Audit: Deliberate Non-Actions

**Decision:** The 2026-07-01 full-repo audit (which produced local implementation plans 001–005, since executed or migrated to GitHub issues) considered and rejected the following. Each is recorded with its revisit trigger so future audits don't re-litigate them:

- **Identifier quoting defense-in-depth** — injection is already blocked by the strict `validate_table_name` allowlist (`^[a-zA-Z_][a-zA-Z0-9_]*$`, `schema.rs`), applied at every entry point. Quoting all ~15 interpolation sites is churn without a current threat. *Revisit if validation rules ever loosen.*
- **`json(_data)` double-parse** — `_data` is stored as JSONB, so `json()` is required to read it as text; eliminating the round-trip means changing the storage format. *Benchmark before acting.*
- **Splitting the storage.rs god module** — roughly half its lines are tests; premature to split before v0.2 grows the query layer. *Revisit when v0.2 query work starts.*
- **SQL template registry** — `prepare_cached` (issue #25) removes the perf motivation; a registry adds indirection for little gain at current size.
- **Pagination / LIMIT** — deliberate v0.1 scope; roadmap v0.2 adds LIMIT/OFFSET at the SQL layer, the right place for it.
- **Reserved system-table names** — no collision is physically possible: user table `t` maps to `_t_current`/`_t_history`; system tables have no such suffix. *Revisit only if the physical naming scheme changes.*
- **Concurrency stress tests** — the single `Mutex<Connection>` design makes races unlikely by construction. *Reconsider when a reader-pool upgrade (Decision #13) is attempted.*

Actionable carve-outs from that audit now live on GitHub: the parser fuzz target (noted on issue #15) and dependency bumps (issue #26).

**Rationale:** The local `docs/plans/` directory that held this list was retired once actionable work moved to GitHub Issues; the reject-with-trigger rationale is the one durable artifact, and the decision log is its natural home.

## 25. INSERT Identifier and Duplicate-Column Semantics

**Decision:** The custom INSERT parser accepts double-quoted table and column identifiers, including SQL-standard doubled-quote escapes, so INSERT remains compatible with CREATE and SELECT statements parsed by `sqlparser-rs`. Quoting does not weaken cairndb's table-name allowlist: after unquoting, table names must still match `^[a-zA-Z_][a-zA-Z0-9_]*$`. Repeated column names in a column/value INSERT are rejected as parse errors.

**Rationale:** Rejecting quoted identifiers would let a table be created and queried through the SQL facade but not inserted into using the same identifier spelling. Applying the existing allowlist after unquoting preserves the safety invariant behind interpolated physical table names. Rejecting duplicate columns prevents `serde_json::Map` construction from silently overwriting an earlier value and losing user input.

## 26. Version Transaction Identity: Creating Write

**Decision:** A document version's transaction ID identifies its creating transaction, consistently for current and historical versions. The ending transaction is a separate concept; exposing it is not required by this decision. The ending operation describes why the version ceased to be current, not how it was created.

**Rationale:** Moving a version into history must not change the meaning of its transaction identity. If transaction 1 inserts a document and transaction 2 updates it, the original version belongs to transaction 1 and its replacement belongs to transaction 2. Using the ending transaction for historical versions conflates creation with archival; carrying both identities would be explicit but expands the metadata contract without a demonstrated need.

**Implementation gap:** This decision establishes the intended model; this documentation change does not change stored data or engine behavior. The current history triggers store the ending transaction ID, contrary to the `Document::txn_id()` documentation. A follow-up must align historical-version metadata and tests with this decision and address compatibility with existing databases. The original creating transaction ID is not reliably recoverable from timestamps alone, since multiple transactions can share a millisecond; existing historical IDs must not simply be relabeled as creating IDs.

## 27. Table Name Case: Follow SQLite

**Decision:** Table names are case-insensitive, as SQLite identifiers are: `Events`, `events` and `EVENTS` name one table on every path, reads and writes alike. Names are not normalised; the allowlist `^[a-zA-Z_][a-zA-Z0-9_]*$` is unchanged.

**Rationale:** cairndb interpolates the table name into physical table names, so SQLite already resolved writes case-insensitively: `insert("Events", ..)` followed by `insert("events", ..)` wrote to one table. Only the existence check before reads compared names byte-for-byte, so the same pair could be written through either spelling but read through one. Matching SQLite everywhere is the only consistent option that does not require migrating existing databases; folding names to one case would be a second rule layered on top of SQLite's.

## 28. Document Nesting Limit: 127 Levels

**Decision:** A document may be nested at most 127 levels deep, counting the document itself as the first level. Deeper documents are rejected on write: `insert` and `update` return `Error::Json`, and a deeper document literal is a parse error.

**Rationale:** `serde_json` refuses to deserialise beyond 128 levels of recursion, so a deeper document could be stored but never read back, and its presence made every query of its table fail. The limit is enforced where the data enters instead of raising the reader's limit, which would trade a clear error for unbounded recursion. The literal parser applies the same bound because it is recursive too: without it, a statement with enough opening braces overflowed the stack.

## 29. SQL Mutation Edge Cases

**Decision:**

- `UPDATE ... SET` accepts literal values only (strings, numbers, booleans, `NULL`). The `SET` list is a merge patch (Decision #16), so `SET a = NULL` removes `a`.
- A column named twice in one `SET` list is a parse error, as in INSERT (Decision #25).
- `_id` cannot be assigned: it identifies the document.
- `UPDATE` and `DELETE` of a document or table that does not exist are errors (`DocumentNotFound`, `TableNotFound`) and record no transaction.
- `ERASE` of a document or table that does not exist succeeds. When the table exists the erasure is still logged.
- The parser applies the table-name allowlist itself, so an invalid name is a parse error in every statement before the storage engine is reached.

**Rationale:** Each rule picks the reading that cannot lose or invent data. Last-assignment-wins on a repeated column silently discards a value the user wrote. A missed `UPDATE` or `DELETE` is far more likely a wrong ID than an intended no-op, so it is reported. `ERASE` is the exception because its contract is about the end state, "no version of this document remains", which already holds for an unknown ID, and a caller retrying an erasure must not fail the second time. Validating table names in the parser as well as the engine keeps one error category for malformed statements; the engine's check remains the safety boundary.
