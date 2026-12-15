# fireql

A Rust CLI / library for querying Firestore with SQL.

[日本語](README_ja.md) | [Detailed Documentation](docs/USAGE.md)

## Supported SQL

- `SELECT ... FROM <collection>` / `FROM collection('path')` / `FROM collection_group('name')`
- `WHERE` (AND / OR / comparison / IN / IS NULL / array_contains / array_contains_any / ref / timestamp / CURRENT_TIMESTAMP)
- Aggregation: `COUNT`, `SUM`, `AVG`
- `INNER JOIN` / `LEFT JOIN` (equality conditions only; joined client-side)
- `ORDER BY` / `LIMIT`
- `INSERT INTO ... SELECT ...`
- `UPDATE ... SET ... WHERE ...`
- `DELETE FROM ... WHERE ...`

## Examples

```sql
SELECT * FROM users WHERE age >= 18 ORDER BY age DESC LIMIT 10;
SELECT name, profile.age FROM collection_group('profiles') WHERE active = true;
SELECT * FROM collection('users/user1/posts') WHERE published = true;
SELECT * FROM users WHERE array_contains(tags, 'rust');
SELECT * FROM users WHERE array_contains_any(tags, ['rust','sql']);
SELECT * FROM users WHERE owner = ref('users/user1');
SELECT * FROM users WHERE created_at >= timestamp('2024-01-01T00:00:00Z');
SELECT * FROM users WHERE created_at >= CURRENT_TIMESTAMP;
SELECT COUNT(*) FROM users WHERE active = true;
SELECT SUM(score) AS total FROM users WHERE active = true;
SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id;
SELECT * FROM users u LEFT JOIN departments d ON u.dept_id = d.__name__;
INSERT INTO archived_users SELECT * FROM users WHERE disabled = true;
INSERT INTO archived_users (__name__, name) SELECT __name__, name FROM users WHERE disabled = true;
UPDATE users SET status = 'active', updated_at = CURRENT_TIMESTAMP WHERE last_login < '2024-01-01';
DELETE FROM users WHERE disabled = true;
DELETE FROM collection_group('logs') WHERE created_at < '2023-01-01';
```

## CLI

```bash
fireql --project-id my-project --sql "SELECT * FROM users LIMIT 5" --pretty
```

```bash
cat query.sql | fireql --project-id my-project
```

Use `--batch-parallelism` to parallelize batch writes for INSERT SELECT/UPDATE/DELETE.
`UPDATE` never recreates documents: a matched document deleted before its write counts as a failure.

```bash
fireql --project-id my-project --sql "DELETE FROM users WHERE disabled = true" --batch-parallelism 4
```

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

## Library

When used as a library, results are returned as typed `FireqlValue` values. Firestore-specific type information (Timestamp, Reference, etc.) is preserved.

```rust
use fireql::{Fireql, FireqlConfig, FireqlOutput, FireqlValue};

let fireql = Fireql::new(
    FireqlConfig::new("my-project")
        .with_credentials_path("/path/to/key.json"),
)
.await?;

let output = fireql.execute("SELECT * FROM users LIMIT 5").await?;

// Access as typed data
if let FireqlOutput::Rows(docs) = &output {
    for doc in docs {
        match doc.data.get("created_at") {
            Some(FireqlValue::Timestamp(dt)) => println!("created: {dt}"),
            Some(FireqlValue::Reference(path)) => println!("ref: {path}"),
            _ => {}
        }
    }
}

// Output as JSON (with Firestore type info)
println!("{}", serde_json::to_string_pretty(&output)?);
```

## Output Format

The CLI supports `--format json|csv|table`.

> In CSV output, string and reference cells starting with `=` `+` `-` `@`, TAB, or CR are prefixed with `'` to prevent formula execution (CSV injection) in spreadsheet apps.

All values are serialized with a `_firestore_type` tag, including primitive types (null, bool, int, double, string).

```json
[
  {
    "id": "user1",
    "path": "users/user1",
    "data": {
      "name": { "_firestore_type": "string", "value": "Alice" },
      "age": { "_firestore_type": "integer", "value": 30 },
      "created_at": {
        "_firestore_type": "timestamp",
        "value": "2024-01-01T00:00:00Z"
      },
      "profile_ref": {
        "_firestore_type": "reference",
        "value": "profiles/user1"
      }
    }
  }
]
```

Aggregation queries:

```json
{ "count": { "_firestore_type": "integer", "value": 123 } }
```

Aggregation keys are the function name (`count`/`sum`/`avg`) or the `AS` alias.

## Emulator Tests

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
# Requires the gcloud CLI and the cloud-firestore-emulator component
gcloud components install cloud-firestore-emulator beta
gcloud beta emulators firestore start --host-port=localhost:8080
```

3. In another terminal, set the same env vars CI uses and run tests:

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
export GOOGLE_CLOUD_PROJECT=fireql-emulator
cargo test --features emulator-seed --test emulator --test e2e_seed
# or the full suite:
cargo test --all --all-features
```

Use `fireql-emulator-seed` to load reusable e2e data into the emulator. The fixture lives at `fixtures/emulator-e2e.json`.

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
cargo run --features emulator-seed --bin fireql-emulator-seed
```

After seeding, these queries are available as-is.

```sql
SELECT * FROM e2e_users WHERE active = true ORDER BY score DESC LIMIT 10;
SELECT * FROM e2e_users u LEFT JOIN e2e_orders o ON u.__name__ = o.user_id;
SELECT * FROM collection_group('posts') WHERE category = 'release' AND published = true;
```
