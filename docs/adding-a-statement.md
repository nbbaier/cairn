# Adding a SQL statement

Every statement `Database::sql()` accepts goes through the same five layers.
Work through them in order; each step names the file, the sibling to copy, and
the test that proves the step.

## 1. Route it: `cairndb-parser/src/parse.rs`

`parse()` picks a parser by the first keyword:

- **Custom parser** for syntax `sqlparser-rs` can't handle (Decision #18):
  INSERT (`insert.rs`) and ERASE (`erase.rs`). Add an `eq_ignore_ascii_case`
  branch *before* the temporal stripper, and pass it the untrimmed `sql` so
  error offsets index into what the caller wrote.
- **Everything else** falls through to `temporal::strip_system_time()` and then
  `standard::parse_standard()`. A statement `sqlparser-rs` already parses
  (as SELECT, UPDATE, DELETE and CREATE TABLE do) needs no routing change.

## 2. Parse it

**Via sqlparser** (`standard.rs`): add an arm to the `match stmt` in
`parse_standard()` and a `parse_<stmt>()` function modelled on
`parse_delete()` (small) or `parse_select()` (the full treatment):

- Destructure the sqlparser struct **without `..`** and reject every
  unsupported clause with `unsupported_if(<present>, "<clause> is not
  supported")?`. Naming every field is what turns a clause a future
  `sqlparser-rs` adds into a compile error instead of a silently ignored one.
- Call `reject_temporal(&temporal)?` on anything but SELECT.
- Get the table name from `plain_table()` (a table reference with no join,
  alias or modifier) or `table_name()` (a bare `ObjectName`); both validate
  the name.
- For a `WHERE _id = '<id>'` filter, reuse `parse_id_filter()`; for a literal
  value, `literal_to_json()`.

**Custom** (`insert.rs`, `erase.rs`): copy `erase.rs`'s shape. Drive the shared
`scanner::Scanner` rather than writing a second tokenizer: it has keywords,
bare and quoted identifiers, `table_identifier()` (which validates the name),
string and number literals, and `expect_end()` for trailing input. Register
the new module in `lib.rs` (`mod <stmt>;`, private).

Unit tests go in the same file's `#[cfg(test)] mod tests`: one per accepted
form, one per rejected clause.

**sqlparser AST shapes**: the crate's source is the reference, and the version
is pinned in `cairndb-parser/Cargo.toml`. Find its directory with:

```sh
cargo metadata --format-version 1 | jq -r '.packages[] | select(.name=="sqlparser") | .manifest_path'
```

The AST lives under `src/ast/` next to that `Cargo.toml` (`mod.rs` for
`Statement`/`Expr`, `query.rs` for SELECT, `dml.rs` for INSERT/DELETE).

## 3. Emit the IR: `cairndb-parser/src/ir.rs`

`Statement` already has variants for every v0.1 statement (`CreateTable`,
`Insert`, `Select`, `Update`, `Delete`, `Erase`), so most slices add none.
Return the variant; never raw SQL (Decision #20). If a new variant is truly
needed, it is a design change: add a `docs/decisions.md` entry.

## 4. Dispatch it: `cairndb/src/sql.rs`

Add a match arm in `execute()`, calling the matching `cairndb-core` method
(`db.update`, `db.delete`, `db.erase`, …; see `cairndb-core/src/db.rs`). The
match has no `_ =>` fallback on purpose: a new IR variant does not compile
until it is dispatched. Return a `QueryResult`: `.into()` from a `Document`,
`QueryResult::default()` for statements that return nothing.

## 5. Prove it end to end: `cairndb/tests/sql_<stmt>.rs`

New file, one per statement, going through `Database::sql()` on
`Database::open_in_memory()`. Copy `sql_delete.rs`. Cover the happy path, the
effect on history/time travel where relevant, each `Unsupported` rejection as
seen from the facade, and, for a statement that writes, that a rejected
statement changes nothing.

## Done when

- `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`
  and `cargo fmt --check` all pass.
- The statement's row in the Endb SQL Compatibility Matrix (`docs/roadmap.md`)
  is updated.
- The PR body says `Closes #<issue>`.
