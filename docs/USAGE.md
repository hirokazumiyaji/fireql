# fireql Usage

A Rust CLI / library for querying Firestore with SQL.

[日本語](USAGE_ja.md)

## 1. CLI

### Build

```bash
cargo build --release
```

### Run

```bash
./target/release/fireql --project-id my-project --sql "SELECT * FROM users LIMIT 5" --pretty
```

File input:

```bash
cat query.sql | ./target/release/fireql --project-id my-project
```

### CLI Options

| Option | Description |
|---|---|
| `--project-id` | GCP project ID (required; can also use env vars `FIRESTORE_PROJECT_ID` / `GOOGLE_CLOUD_PROJECT` / `GCLOUD_PROJECT`) |
| `--database-id` | Firestore database ID (defaults to `(default)`) |
| `--credentials` | Path to a credentials JSON file |
| `--sql` | SQL query string (reads from stdin if omitted; an error when stdin is a terminal) |
| `--pretty` | Pretty-print JSON output |
| `--format` | Output format (`json` (default) / `csv` / `table`) |
| `--batch-parallelism` | Parallelism for INSERT SELECT/UPDATE/DELETE batch writes (default 1; must be at least 1) |

### Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success (also when the output reader closes early, e.g. `fireql ... \| head`) |
| `1` | Any other error |
| `2` | Invalid command-line arguments |
| `3` | Partial failure: a batch write failed after some writes were already committed |

### Authentication

- ADC (`gcloud auth application-default login`, etc.)
- Credentials JSON file (`--credentials /path/to/credentials.json`): `service_account`, `authorized_user`, `impersonated_service_account`, or `external_account`

When an emulator is targeted (`FIRESTORE_EMULATOR_HOST` or `FireqlConfig::with_emulator_host`), configured credentials (`--credentials`, `with_credentials_*`, `with_authorized_user`, `with_access_token`) are ignored and a stub token is sent instead, so real credentials never go over the emulator's plain HTTP connection.

## 2. Library

### Basic Usage

```rust
use fireql::{Fireql, FireqlConfig, FireqlOutput};

let fireql = Fireql::new(
    FireqlConfig::new("my-project")
        .with_database_id("my-database")
        .with_credentials_path("/path/to/key.json")
        .with_batch_parallelism(4),
)
.await?;

let output = fireql.execute("SELECT * FROM users LIMIT 5").await?;

// JSON output
println!("{}", serde_json::to_string_pretty(&output)?);
```

`FireqlOutput`, `FireqlValue`, `FireqlStream` and `FireqlError` are `#[non_exhaustive]`, so `match` expressions need a wildcard arm.

`Fireql::new` does not install a process-wide rustls `CryptoProvider`. fireql only enables the `aws-lc-rs` provider, which rustls picks automatically; if your application also enables another provider (e.g. `ring`), call `rustls::crypto::CryptoProvider::install_default` before `Fireql::new`.

### Configuration

`FireqlConfig::new(project_id)` returns a builder. Each credential method replaces any credential set earlier; without one, ADC is used.

| Method | Description |
|---|---|
| `with_database_id(id)` | Firestore database ID (defaults to `(default)`) |
| `with_credentials_path(path)` | Path to a service account JSON key file |
| `with_credentials_json(json)` | Credentials JSON string (`service_account`, `authorized_user`, `impersonated_service_account`, or `external_account`; a missing `type` is treated as `service_account`) |
| `with_authorized_user(client_id, client_secret, refresh_token)` | OAuth user credentials (refreshed automatically) |
| `with_access_token(token)` | Pre-issued OAuth access token sent as the Bearer credential. Refresh and expiry are the caller's responsibility |
| `with_emulator_host(host)` | Connect to a Firestore emulator (`host:port` or a full URL) without setting `FIRESTORE_EMULATOR_HOST`. Without explicit credentials, a stub token is sent because the emulator does not authenticate requests |
| `with_batch_parallelism(n)` | Parallelism for INSERT SELECT/UPDATE/DELETE batch writes (default 1, minimum 1) |

### Streaming

`Fireql::execute_stream(&self, sql: &str) -> Result<FireqlStream<'_>>` streams plain SELECT rows as documents arrive, so memory use stays constant regardless of result size.

- `FireqlStream::Rows(stream)`: a `Stream<Item = Result<DocOutput>>` for SELECT statements without JOIN or aggregation
- `FireqlStream::Completed(output)`: the same `FireqlOutput` that `execute` returns, for every other statement

Write streamed rows with these helpers, which flush after each row:

- `write_csv_rows_stream(rows, out).await` — CSV, header from the first row's fields
- `write_json_rows_stream(rows, out, pretty).await` — the same JSON array that `execute` would serialize to

`rows` is any `Stream<Item = Result<DocOutput>> + Unpin` and `out` is any `std::io::Write`. `write_csv_rows(&rows, out)` is the synchronous counterpart for rows that are already in memory (`&[DocOutput]`); since every row is available, its header is the union of all rows' fields.

```rust
use fireql::{write_csv_rows_stream, FireqlStream};

match fireql.execute_stream("SELECT * FROM users").await? {
    FireqlStream::Rows(rows) => write_csv_rows_stream(rows, std::io::stdout().lock()).await?,
    FireqlStream::Completed(output) => println!("{}", serde_json::to_string(&output)?),
}
```

### Typed Access with FireqlValue

When used as a library, results are returned as `FireqlValue` types, preserving Firestore-specific type information.

```rust
use fireql::{FireqlOutput, FireqlValue};

match output {
    FireqlOutput::Rows(docs) => {
        for doc in &docs {
            println!("id: {}, path: {}", doc.id, doc.path);
            for (field, value) in &doc.data {
                match value {
                    FireqlValue::Null => println!("  {field}: null"),
                    FireqlValue::Boolean(b) => println!("  {field}: {b}"),
                    FireqlValue::Integer(i) => println!("  {field}: {i}"),
                    FireqlValue::Double(d) => println!("  {field}: {d}"),
                    FireqlValue::String(s) => println!("  {field}: {s}"),
                    FireqlValue::Timestamp(dt) => println!("  {field}: timestamp({dt})"),
                    FireqlValue::Reference(path) => println!("  {field}: ref({path})"),
                    FireqlValue::GeoPoint { latitude, longitude } => {
                        println!("  {field}: geopoint({latitude}, {longitude})")
                    }
                    FireqlValue::Bytes(b) => println!("  {field}: bytes(len={})", b.len()),
                    FireqlValue::Array(arr) => println!("  {field}: array(len={})", arr.len()),
                    FireqlValue::Map(map) => println!("  {field}: map(len={})", map.len()),
                    _ => {}
                }
            }
        }
    }
    FireqlOutput::Affected { affected } => {
        println!("{affected} documents affected");
    }
    FireqlOutput::Aggregation(data) => {
        for (key, value) in &data {
            println!("{key}: {value:?}");
        }
    }
    _ => {}
}
```

### FireqlValue Types

| FireqlValue | Firestore Type | JSON Output |
|---|---|---|
| `Null` | Null | `{"_firestore_type": "null"}` |
| `Boolean(bool)` | Boolean | `{"_firestore_type": "boolean", "value": true}` |
| `Integer(i64)` | Integer | `{"_firestore_type": "integer", "value": 123}` |
| `Double(f64)` | Double | `{"_firestore_type": "double", "value": 1.23}` (non-finite values become strings: `"NaN"` / `"Infinity"` / `"-Infinity"`) |
| `String(String)` | String | `{"_firestore_type": "string", "value": "hello"}` |
| `Timestamp(DateTime<Utc>)` | Timestamp | `{"_firestore_type": "timestamp", "value": "..."}` |
| `Reference(String)` | Reference | `{"_firestore_type": "reference", "value": "users/u1"}` (relative to `documents`, also inside arrays and maps) |
| `GeoPoint { latitude, longitude }` | GeoPoint | `{"_firestore_type": "geopoint", "latitude": ..., "longitude": ...}` |
| `Bytes(Vec<u8>)` | Bytes | `{"_firestore_type": "bytes", "value": [...]}` |
| `Array(Vec<FireqlValue>)` | Array | `{"_firestore_type": "array", "value": [...]}` |
| `Map(BTreeMap<String, FireqlValue>)` | Map | `{"_firestore_type": "map", "value": {...}}` |

Map keys and document fields are serialized in sorted key order, so JSON output is deterministic. A Firestore value of a type fireql does not support (e.g. pipeline-only values) is reported as an `Unsupported` error.

## 3. SQL Support

### SELECT

- `SELECT * FROM <collection>`
- `SELECT field1, field2 FROM <collection>`
- `FROM collection('relative-path')` — path relative to `documents`, odd number of segments ending in a collection ID (e.g. `posts`, `users/user1/posts`). `collection('posts')` is equivalent to top-level `posts`.
- `FROM collection_group('name')` supported (`name` is a collection ID without `/`)
- `WHERE` / `ORDER BY` / `LIMIT`
- Double-quoted identifiers are a single field-path segment: `"first-name"` reads the field `first-name`, and `"a.b"` reads a top-level field named `a.b` (while `a.b` reads the nested field `b` of map `a`)

### UPDATE / DELETE

- `UPDATE <collection> SET ... WHERE ...` (`collection('...')` supported)
- `DELETE FROM <collection> WHERE ...`
- `DELETE FROM collection_group('name') WHERE ...`
- `DELETE FROM collection('...') WHERE ...`

`WHERE` is required. Dotted fields such as `SET profile.age = 30` update the nested map field, leaving sibling fields intact.

`UPDATE` writes only to documents that still exist. A matched document deleted before its write fails with `NOT_FOUND` instead of being recreated, is not counted in `affected`, and makes the statement report a partial failure.

SELECT / UPDATE / DELETE accept a table alias (`FROM users u`, `UPDATE users u`). Outside JOIN, a leading `alias.` (or `<collection>.` when there is no alias) on WHERE / ORDER BY / SELECT / SET fields is removed, so `u.name` refers to the top-level field `name`.

### INSERT SELECT

- `INSERT INTO <collection> SELECT * FROM <collection> WHERE ...`
- `INSERT INTO collection('...') SELECT * FROM collection('...') WHERE ...`
- `INSERT INTO <collection> (__name__, field1) SELECT __name__, field1 FROM <collection> WHERE ...`

When `__name__` appears in the destination columns, the source document ID is reused. Without `__name__`, new document IDs are generated. `VALUES`, `UPSERT`, aggregation, JOIN, and `collection_group()` sources are not supported. Dotted destination columns and source fields (e.g. `(archive.age) SELECT profile.age`) are read from and written to nested map fields.

### JOIN

- `INNER JOIN` / `LEFT JOIN` are supported; a plain `JOIN` is treated as `INNER JOIN`
- Join conditions must be equality (`=`) only, in the form `ON left.field = right.field`; `__name__` (document ID) can be used as a join key
- One side of the ON clause must reference a preceding table and the other the newly joined table; unknown qualifiers and duplicate table aliases are rejected
- Joining on `__name__` of a `collection_group()` table is not supported. When joining on a right-side `__name__`, left keys that cannot be document IDs (non-strings, empty strings, or strings containing `/`) never match
- Multiple JOINs can be chained. In the second and later ON clauses, any previously joined table (including right-side ones) can appear on the left; a prior table's document ID can be referenced as `o.__name__`
- Joins run **client-side**: join keys are collected from the left query result, the right side is fetched via `IN` (chunked into groups of 30, up to 8 chunks queried concurrently), and the rows are hash-joined. With an explicit field list, only the projected right-side fields and join keys are fetched
- Output fields are prefixed with the table alias (or collection ID), e.g. `users.name`, `orders.amount`. A joined table's document ID is emitted as `{alias}.__name__`

```sql
SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id;
SELECT * FROM users u LEFT JOIN departments d ON u.dept_id = d.__name__;
SELECT u.name, d.dept_name FROM users u LEFT JOIN departments d ON u.dept_id = d.__name__;
SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id
  INNER JOIN items i ON i.order_id = o.__name__;
```

Only string / integer / boolean / document ID values can be used as join keys. NULL values never match.

## 4. WHERE Operators / Value Functions

- Comparison: `=`, `!=`, `<`, `<=`, `>`, `>=`
- `IN`, `NOT IN`
- `IS NULL`, `IS NOT NULL` (comparisons and `IN` lists with `NULL`, such as `a = NULL` or `a IN (NULL)`, are rejected as invalid queries; use `IS [NOT] NULL` instead)
- `AND`, `OR`
- `array_contains(field, value)`
- `array_contains_any(field, [v1, v2, ...])`
- `ref('collection/doc')` or `ref('projects/.../databases/(default)/documents/...')`
- `timestamp('RFC3339')` e.g. `timestamp('2024-01-01T00:00:00Z')`, `timestamp('2025-01-01T00:00:00+09:00')`
- `CURRENT_TIMESTAMP` (or `current_timestamp()`)

> `ref('collection/doc')` is expanded at runtime using the project/database `documents` path. A relative path must have an even number of non-empty segments and no leading `/`.
> These value functions can be used in both `WHERE` conditions and `UPDATE SET` values.
> `CURRENT_TIMESTAMP` is converted to serverTimestamp in `UPDATE SET`, and treated as the current client-side timestamp elsewhere.

## 5. Aggregation

Supported: `COUNT`, `SUM`, `AVG`

```sql
SELECT COUNT(*) FROM users WHERE active = true;
SELECT COUNT(age) FROM users WHERE active = true; -- treated same as COUNT(*)
SELECT SUM(score) AS total FROM users WHERE active = true;
SELECT AVG(score) FROM users WHERE active = true;
```

> Aggregation keys are the function name (`count`/`sum`/`avg`) or the `AS` alias.
> `ORDER BY` / `LIMIT` cannot be used with aggregation queries.

## 6. Output Format

### Regular Queries (SELECT)

```json
[
  {
    "id": "user1",
    "path": "users/user1",
    "data": {
      "name": { "_firestore_type": "string", "value": "Alice" },
      "age": { "_firestore_type": "integer", "value": 30 },
      "active": { "_firestore_type": "boolean", "value": true },
      "created_at": {
        "_firestore_type": "timestamp",
        "value": "2024-01-01T00:00:00Z"
      },
      "profile_ref": {
        "_firestore_type": "reference",
        "value": "profiles/user1"
      },
      "location": {
        "_firestore_type": "geopoint",
        "latitude": 35.6762,
        "longitude": 139.6503
      }
    }
  }
]
```

### Aggregation Queries

```json
{ "count": { "_firestore_type": "integer", "value": 123 } }
```

```json
{ "total": { "_firestore_type": "double", "value": 456.78 } }
```

### INSERT SELECT / UPDATE / DELETE

```json
{ "affected": 5 }
```

### CSV / Table

- `--format csv`: streamed SELECTs (single collection, no JOIN) take header columns from the **first row's fields** only (row-streaming friendly); fields that appear only on later rows are omitted. Buffered results such as JOINs use the union of all rows' fields
- `--format table`: buffers a union of all fields (display-oriented). Control characters (except newline and tab) and Unicode format characters such as bidi overrides (U+202E) are stripped from cells
- Library callers can write buffered rows as CSV with `write_csv_rows` (union header), or stream rows with `execute_stream` and `write_csv_rows_stream` (first-row header) / `write_json_rows_stream` (see [Streaming](#streaming))

## 7. Firestore Constraints (Validated at Query Time)

- `UPDATE` / `DELETE` require a `WHERE` clause
- A field cannot be repeated in `SELECT`, `SET`, `ORDER BY`, or among aggregation aliases, and `SET __name__` is not allowed
- `INSERT SELECT` sources must be normal collections or `collection('...')`
- `INSERT SELECT` does not support `VALUES`, `UPSERT`, aggregation, JOIN, or `collection_group()` sources
- `WHERE` filter limits (for example, at most 30 disjunctions in disjunctive normal form, `NOT IN` up to 10 values, `NOT IN` not combinable with `IN` / `OR` / `!=`) are enforced by Firestore itself and reported as Firestore errors. See [Query limitations](https://cloud.google.com/firestore/native/docs/query-data/queries#limitations)
- Aggregations cannot be mixed with regular fields (`SELECT name, COUNT(*)` is not allowed)
- `JOIN` supports `INNER` / `LEFT` only, with equality join conditions only
- `JOIN` cannot be combined with `ORDER BY` / `LIMIT` / aggregation

## 8. Emulator Tests

`tests/emulator.rs` and `tests/e2e_seed.rs` require the Firestore Emulator.
When `FIRESTORE_EMULATOR_HOST` is unset, each test skips itself.

CI (`.github/workflows/ci.yml`) starts the emulator and runs `cargo test --all`.

### Local setup

1. Install the toolchain (optional but recommended):

```bash
mise install   # Rust + Java (Temurin 25). The emulator needs a JVM.
```

2. Start the Firestore emulator:

```bash
gcloud components install cloud-firestore-emulator beta
gcloud beta emulators firestore start --host-port=localhost:8080
```

3. In another terminal, set the same env vars CI uses and run tests:

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
export GOOGLE_CLOUD_PROJECT=fireql-emulator
cargo test --features emulator-seed --test emulator --test e2e_seed
```

To load fixed e2e data, seed `fixtures/emulator-e2e.json` with `fireql-emulator-seed`.

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
cargo run --features emulator-seed --bin fireql-emulator-seed
```

Queries available immediately after seeding:

```sql
SELECT * FROM e2e_users WHERE active = true ORDER BY score DESC LIMIT 10;
SELECT * FROM e2e_users u LEFT JOIN e2e_orders o ON u.__name__ = o.user_id;
SELECT * FROM collection_group('posts') WHERE category = 'release' AND published = true;
```
