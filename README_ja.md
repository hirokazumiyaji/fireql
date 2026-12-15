# fireql

Firestore を SQL で操作する Rust 製 CLI / ライブラリです。

[English](README.md) | [詳細ドキュメント](docs/USAGE_ja.md)

## 対応 SQL

- `SELECT ... FROM <collection>` / `FROM collection('path')` / `FROM collection_group('name')`
- `WHERE`（AND / OR / 比較 / IN / IS NULL / array_contains / array_contains_any / ref / timestamp / CURRENT_TIMESTAMP）
- 集約: `COUNT`, `SUM`, `AVG`
- `INNER JOIN` / `LEFT JOIN`（等値条件のみ。クライアント側で結合）
- `ORDER BY` / `LIMIT`
- `INSERT INTO ... SELECT ...`
- `UPDATE ... SET ... WHERE ...`
- `DELETE FROM ... WHERE ...`

## 例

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

`--batch-parallelism` で INSERT SELECT/UPDATE/DELETE のバッチ実行を並列化できます。
`UPDATE` はドキュメントを再作成しません。一致後、書き込み前に削除されたドキュメントは失敗として数えられます。

```bash
fireql --project-id my-project --sql "DELETE FROM users WHERE disabled = true" --batch-parallelism 4
```

### 終了コード

| コード | 意味 |
|---|---|
| `0` | 成功（`fireql ... \| head` のように出力の読み手が先に終了した場合も含む） |
| `1` | その他のエラー |
| `2` | コマンドライン引数が不正 |
| `3` | 部分的な失敗。バッチ書き込みの途中で失敗し、一部の書き込みはすでに確定している |

### 認証

- ADC（`gcloud auth application-default login` など）
- 認証情報の JSON ファイル（`--credentials /path/to/credentials.json`）: `service_account`、`authorized_user`、`impersonated_service_account`、`external_account` に対応

Emulator を対象にしている場合（`FIRESTORE_EMULATOR_HOST` または `FireqlConfig::with_emulator_host`）は、設定された認証情報（`--credentials`、`with_credentials_*`、`with_authorized_user`、`with_access_token`）を無視してスタブのトークンを送ります。Emulator への平文 HTTP の接続で本物の認証情報が送られることはありません。

## ライブラリ

ライブラリとして使う場合、結果は `FireqlValue` 型で返されます。Firestore 固有の型情報（Timestamp, Reference など）がそのまま保持されます。

```rust
use fireql::{Fireql, FireqlConfig, FireqlOutput, FireqlValue};

let fireql = Fireql::new(
    FireqlConfig::new("my-project")
        .with_credentials_path("/path/to/key.json"),
)
.await?;

let output = fireql.execute("SELECT * FROM users LIMIT 5").await?;

// 型付きデータとしてアクセス
if let FireqlOutput::Rows(docs) = &output {
    for doc in docs {
        match doc.data.get("created_at") {
            Some(FireqlValue::Timestamp(dt)) => println!("created: {dt}"),
            Some(FireqlValue::Reference(path)) => println!("ref: {path}"),
            _ => {}
        }
    }
}

// JSON として出力（Firestore 型情報付き）
println!("{}", serde_json::to_string_pretty(&output)?);
```

## 出力形式

CLI では `--format json|csv|table` で出力形式を選択できます。

> CSV 出力では、`=` `+` `-` `@`・TAB・CR で始まる文字列セルと参照セルに `'` を前置してスプレッドシートでの数式実行(CSV injection)を防ぎます。

すべての値は `_firestore_type` タグ付きで JSON 出力されます。プリミティブ型（null, bool, int, double, string）も同様です。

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

集約クエリ:

```json
{ "count": { "_firestore_type": "integer", "value": 123 } }
```

集約のキー名は関数名（`count`/`sum`/`avg`）または `AS` の別名です。

## Emulator テスト

`tests/emulator.rs` / `tests/e2e_seed.rs` は Firestore Emulator が必要です。
`FIRESTORE_EMULATOR_HOST` が未設定のときは各テストが内部でスキップされます。

CI（`.github/workflows/ci.yml`）では Emulator を起動したうえで `cargo test --all` を実行しています。

### ローカルでの起動手順

1. ツールチェーンを入れる（任意だが推奨）:

```bash
mise install   # Rust + Java (Temurin 25)。Emulator 起動に Java が必要
```

2. Firestore Emulator を起動する:

```bash
# gcloud CLI と cloud-firestore-emulator コンポーネントが必要
gcloud components install cloud-firestore-emulator beta
gcloud beta emulators firestore start --host-port=localhost:8080
```

3. 別ターミナルで環境変数を設定してテストする（CI と同じ値）:

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
export GOOGLE_CLOUD_PROJECT=fireql-emulator
cargo test --features emulator-seed --test emulator --test e2e_seed
# または全テスト:
cargo test --all --all-features
```

固定の e2e データを emulator に投入したい場合は `fireql-emulator-seed` を使います。投入定義は `fixtures/emulator-e2e.json` にあります。

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
cargo run --features emulator-seed --bin fireql-emulator-seed
```

投入後は次のようなクエリをそのまま使えます。

```sql
SELECT * FROM e2e_users WHERE active = true ORDER BY score DESC LIMIT 10;
SELECT * FROM e2e_users u LEFT JOIN e2e_orders o ON u.__name__ = o.user_id;
SELECT * FROM collection_group('posts') WHERE category = 'release' AND published = true;
```
