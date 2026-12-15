# fireql 使い方

Firestore を SQL で操作する Rust 製 CLI / ライブラリです。

[English](USAGE.md)

## 1. CLI

### ビルド

```bash
cargo build --release
```

### 実行

```bash
./target/release/fireql --project-id my-project --sql "SELECT * FROM users LIMIT 5" --pretty
```

ファイル入力:

```bash
cat query.sql | ./target/release/fireql --project-id my-project
```

### CLI オプション

| オプション | 説明 |
|---|---|
| `--project-id` | GCP プロジェクト ID（必須。環境変数 `FIRESTORE_PROJECT_ID` / `GOOGLE_CLOUD_PROJECT` / `GCLOUD_PROJECT` でも可） |
| `--database-id` | Firestore database ID（省略時は `(default)`） |
| `--credentials` | 認証情報の JSON ファイルのパス |
| `--sql` | SQL を直接渡す（省略時は stdin から読む。stdin が端末の場合はエラー） |
| `--pretty` | JSON を整形出力 |
| `--format` | 出力フォーマット（`json`（既定）/ `csv` / `table`） |
| `--batch-parallelism` | INSERT SELECT/UPDATE/DELETE のバッチ並列度（既定 1。1 以上を指定） |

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

## 2. ライブラリ

### 基本的な使い方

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

// JSON 出力
println!("{}", serde_json::to_string_pretty(&output)?);
```

`FireqlOutput`・`FireqlValue`・`FireqlStream`・`FireqlError` は `#[non_exhaustive]` なので、`match` にはワイルドカードのアームが必要です。

`Fireql::new` はプロセス全体の rustls `CryptoProvider` を設定しません。fireql が有効にするのは `aws-lc-rs` プロバイダだけで、rustls はこれを自動で選びます。アプリケーション側で別のプロバイダ（`ring` など）も有効にしている場合は、`Fireql::new` の前に `rustls::crypto::CryptoProvider::install_default` を呼んでください。

### 設定

`FireqlConfig::new(project_id)` はビルダーを返します。認証系のメソッドは、後から呼んだものが前の設定を上書きします。どれも指定しない場合は ADC を使います。

| メソッド | 説明 |
|---|---|
| `with_database_id(id)` | Firestore database ID（省略時は `(default)`） |
| `with_credentials_path(path)` | サービスアカウント JSON キーファイルのパス |
| `with_credentials_json(json)` | 認証情報の JSON 文字列（`service_account` / `authorized_user` / `impersonated_service_account` / `external_account`。`type` が無い場合は `service_account` として扱う） |
| `with_authorized_user(client_id, client_secret, refresh_token)` | OAuth ユーザー認証情報（自動でリフレッシュ） |
| `with_access_token(token)` | 発行済みの OAuth アクセストークンを Bearer として送る。リフレッシュと有効期限の管理は呼び出し側の責任 |
| `with_emulator_host(host)` | `FIRESTORE_EMULATOR_HOST` を設定せずに Firestore エミュレータ（`host:port` または URL）へ接続する。認証情報を明示しない場合は、エミュレータが認証を行わないためダミーのトークンを送る |
| `with_batch_parallelism(n)` | INSERT SELECT/UPDATE/DELETE のバッチ並列度（既定 1、最小 1） |

### ストリーミング

`Fireql::execute_stream(&self, sql: &str) -> Result<FireqlStream<'_>>` は、単純な SELECT の行をドキュメントの到着順にストリームで返します。結果の件数によらずメモリ使用量は一定です。

- `FireqlStream::Rows(stream)`: JOIN や集計を含まない SELECT の場合。`Stream<Item = Result<DocOutput>>` です
- `FireqlStream::Completed(output)`: それ以外の文の場合。`execute` と同じ `FireqlOutput` です

ストリームの行は、次の関数で書き出せます。どちらも 1 行ごとに flush します。

- `write_csv_rows_stream(rows, out).await` — CSV。ヘッダは先頭行のフィールド
- `write_json_rows_stream(rows, out, pretty).await` — `execute` の結果をシリアライズしたものと同じ JSON 配列

`rows` は `Stream<Item = Result<DocOutput>> + Unpin`、`out` は `std::io::Write` を実装する任意の型です。`write_csv_rows(&rows, out)` は、メモリ上にある行（`&[DocOutput]`）を書き出す同期版です。全行が揃っているため、ヘッダは全行のフィールドの union になります。

```rust
use fireql::{write_csv_rows_stream, FireqlStream};

match fireql.execute_stream("SELECT * FROM users").await? {
    FireqlStream::Rows(rows) => write_csv_rows_stream(rows, std::io::stdout().lock()).await?,
    FireqlStream::Completed(output) => println!("{}", serde_json::to_string(&output)?),
}
```

### FireqlValue による型付きアクセス

ライブラリ利用時は結果が `FireqlValue` 型で返され、Firestore 固有の型情報がそのまま保持されます。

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

### FireqlValue 一覧

| FireqlValue | Firestore 型 | JSON 出力 |
|---|---|---|
| `Null` | Null | `{"_firestore_type": "null"}` |
| `Boolean(bool)` | Boolean | `{"_firestore_type": "boolean", "value": true}` |
| `Integer(i64)` | Integer | `{"_firestore_type": "integer", "value": 123}` |
| `Double(f64)` | Double | `{"_firestore_type": "double", "value": 1.23}`（非有限値は文字列 `"NaN"` / `"Infinity"` / `"-Infinity"` で出力） |
| `String(String)` | String | `{"_firestore_type": "string", "value": "hello"}` |
| `Timestamp(DateTime<Utc>)` | Timestamp | `{"_firestore_type": "timestamp", "value": "..."}` |
| `Reference(String)` | Reference | `{"_firestore_type": "reference", "value": "users/u1"}`（`documents` からの相対パス。配列・マップの中も同様） |
| `GeoPoint { latitude, longitude }` | GeoPoint | `{"_firestore_type": "geopoint", "latitude": ..., "longitude": ...}` |
| `Bytes(Vec<u8>)` | Bytes | `{"_firestore_type": "bytes", "value": [...]}` |
| `Array(Vec<FireqlValue>)` | Array | `{"_firestore_type": "array", "value": [...]}` |
| `Map(BTreeMap<String, FireqlValue>)` | Map | `{"_firestore_type": "map", "value": {...}}` |

マップのキーとドキュメントのフィールドはキーの昇順で出力されるため、JSON 出力は決定的です。fireql が扱えない型の Firestore 値（パイプライン専用の値など）は `Unsupported` エラーになります。

## 3. SQL 対応範囲

### SELECT

- `SELECT * FROM <collection>`
- `SELECT field1, field2 FROM <collection>`
- `FROM collection('相対パス')` — `documents` からの相対パスで、末尾がコレクション ID になる奇数セグメント（例: `posts`、`users/user1/posts`）。`collection('posts')` はトップレベル `posts` と同じ。
- `FROM collection_group('name')` に対応（`name` は `/` を含まないコレクション ID）
- `WHERE` / `ORDER BY` / `LIMIT`
- ダブルクォートで囲んだ識別子は 1 つのフィールドパスのセグメントとして扱う。`"first-name"` はフィールド `first-name` を、`"a.b"` はトップレベルのフィールド `a.b` を読む（`a.b` はマップ `a` の中のフィールド `b` を読む）

### UPDATE / DELETE

- `UPDATE <collection> SET ... WHERE ...`（`collection('...')` も可）
- `DELETE FROM <collection> WHERE ...`
- `DELETE FROM collection_group('name') WHERE ...`
- `DELETE FROM collection('...') WHERE ...`

`WHERE` は必須です。`SET profile.age = 30` のようなドット区切りのフィールドはネストしたマップのフィールドを更新し、同じマップ内の他のフィールドは保持されます。

`UPDATE` は存在するドキュメントにのみ書き込みます。一致したドキュメントが書き込み前に削除された場合は、再作成されずに `NOT_FOUND` で失敗します。その件数は `affected` に含まれず、ステートメントは部分失敗として報告されます。

SELECT / UPDATE / DELETE ではテーブル別名を使えます（`FROM users u`、`UPDATE users u`）。JOIN 以外では、WHERE / ORDER BY / SELECT / SET のフィールド先頭の `別名.`（別名がなければ `<collection>.`）は取り除かれ、`u.name` はトップレベルのフィールド `name` を指します。

### INSERT SELECT

- `INSERT INTO <collection> SELECT * FROM <collection> WHERE ...`
- `INSERT INTO collection('...') SELECT * FROM collection('...') WHERE ...`
- `INSERT INTO <collection> (__name__, field1) SELECT __name__, field1 FROM <collection> WHERE ...`

`__name__` を destination column に含めた場合は元 document ID を使います。含めない場合は新しい document ID が生成されます。`VALUES` / `UPSERT` / 集約 / JOIN / `collection_group()` source は未対応です。ドット区切りの destination column / source field（例: `(archive.age) SELECT profile.age`）はネストしたマップのフィールドとして読み書きします。

### JOIN

- `INNER JOIN` / `LEFT JOIN` に対応。修飾なしの `JOIN` は `INNER JOIN` として扱います
- 結合条件は等値（`=`）のみ。`ON left.field = right.field` の形式で、`__name__`（document ID）も結合キーに使えます
- ON 句の一方は先行テーブル、もう一方は新しく結合するテーブルを参照する必要があります。未知の修飾名やテーブル別名の重複はエラーになります
- `collection_group()` のテーブルの `__name__` での結合には対応していません。右側の `__name__` で結合する場合、document ID になり得ない左側のキー（文字列以外、空文字、`/` を含む文字列）はマッチしません
- 複数の JOIN を連結できます。2 つ目以降の JOIN の ON 句では、それまでに結合したテーブル（右側テーブルを含む）を左辺に参照でき、`o.__name__` のように先行テーブルの document ID も結合キーに使えます
- 結合は **クライアント側** で実行されます。左側のクエリ結果から結合キーを集め、右側を `IN`（最大 30 件ずつ分割し、最大 8 チャンクを並行に問い合わせ）で取得してハッシュ結合します。SELECT でフィールドを明示した場合、右側は射影に必要なフィールドと結合キーだけを取得します
- 出力フィールドはテーブル別名（または collection ID）で接頭辞が付きます（例: `users.name`, `orders.amount`）。結合したテーブルの document ID は `{別名}.__name__` として出力されます

```sql
SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id;
SELECT * FROM users u LEFT JOIN departments d ON u.dept_id = d.__name__;
SELECT u.name, d.dept_name FROM users u LEFT JOIN departments d ON u.dept_id = d.__name__;
SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id
  INNER JOIN items i ON i.order_id = o.__name__;
```

結合キーに使えるのは string / integer / boolean / document ID のみです。NULL 値は結合対象になりません。

## 4. WHERE で使える演算子 / 値関数

- 比較: `=`, `!=`, `<`, `<=`, `>`, `>=`
- `IN`, `NOT IN`
- `IS NULL`, `IS NOT NULL`（`a = NULL` や `a IN (NULL)` のような `NULL` との比較・`IN` リストはエラーになります。`IS [NOT] NULL` を使ってください）
- `AND`, `OR`
- `array_contains(field, value)`
- `array_contains_any(field, [v1, v2, ...])`
- `ref('collection/doc')` または `ref('projects/.../databases/(default)/documents/...')`
- `timestamp('RFC3339')` 例: `timestamp('2024-01-01T00:00:00Z')`, `timestamp('2025-01-01T00:00:00+09:00')`
- `CURRENT_TIMESTAMP`（または `current_timestamp()`）

> `ref('collection/doc')` は実行時のプロジェクト/DB の `documents` パスに展開されます。相対パスは、空でないセグメントが偶数個で、先頭に `/` を付けません。
> これらの値関数は `WHERE` だけでなく `UPDATE SET` の値にも使えます。
> `CURRENT_TIMESTAMP` は `UPDATE SET` では serverTimestamp に変換され、それ以外では実行時の現在時刻として扱われます。

## 5. 集約（Aggregation）

対応: `COUNT`, `SUM`, `AVG`

```sql
SELECT COUNT(*) FROM users WHERE active = true;
SELECT COUNT(age) FROM users WHERE active = true; -- COUNT(*) と同じ扱い
SELECT SUM(score) AS total FROM users WHERE active = true;
SELECT AVG(score) FROM users WHERE active = true;
```

> 集約のキー名は関数名（`count`/`sum`/`avg`）または `AS` の別名です。
> 集約クエリでは `ORDER BY` / `LIMIT` は使えません。

## 6. 出力形式

### 通常クエリ（SELECT）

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

### 集約クエリ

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

- `--format csv`: ストリーミングされる SELECT（単一コレクション、JOIN なし）では、ヘッダ列は**先頭行のフィールド**のみ（行ストリーミング可能）です。後続行だけが持つフィールドは列に出ません。JOIN などバッファ済みの結果では全行のフィールド union を使います
- `--format table`: 表示用のため全行のフィールド union をバッファリングします。セルからは制御文字（改行とタブを除く）と、Bidi 制御（U+202E）などの Unicode 書式文字を除去します
- ライブラリからは、バッファ済みの行を `write_csv_rows`（union ヘッダ）で CSV に書き出せます。行を逐次書き出す場合は `execute_stream` と `write_csv_rows_stream`（先頭行ヘッダ）/ `write_json_rows_stream` を使えます（[ストリーミング](#ストリーミング) を参照）

## 7. Firestore 制約（実装で検証）

- `UPDATE` / `DELETE` は `WHERE` 必須
- `SELECT` / `SET` / `ORDER BY` のフィールドと集約のエイリアスは重複不可。`SET __name__` も不可
- `INSERT SELECT` の source は通常 collection または `collection('...')` のみ対応
- `INSERT SELECT` は `VALUES` / `UPSERT` / 集約 / JOIN / `collection_group()` source 非対応
- `WHERE` のフィルタ制限（例: 選言標準形で最大 30 分岐、`NOT IN` は最大 10 件、`NOT IN` と `IN` / `OR` / `!=` の併用不可）は Firestore 自身が検証し、Firestore エラーとして返す。[クエリの制限](https://cloud.google.com/firestore/native/docs/query-data/queries#limitations) を参照
- 集約は通常フィールドと混在不可（`SELECT name, COUNT(*)` は不可）
- `JOIN` は `INNER` / `LEFT` のみ、結合条件は等値のみ
- `JOIN` と `ORDER BY` / `LIMIT` / 集約は併用不可

## 8. Emulator テスト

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
gcloud components install cloud-firestore-emulator beta
gcloud beta emulators firestore start --host-port=localhost:8080
```

3. 別ターミナルで環境変数を設定してテストする（CI と同じ値）:

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
export GOOGLE_CLOUD_PROJECT=fireql-emulator
cargo test --features emulator-seed --test emulator --test e2e_seed
```

固定の e2e データを投入する場合は `fixtures/emulator-e2e.json` を `fireql-emulator-seed` で流し込みます。

```bash
export FIRESTORE_EMULATOR_HOST=localhost:8080
export FIRESTORE_PROJECT_ID=fireql-emulator
cargo run --features emulator-seed --bin fireql-emulator-seed
```

投入後にそのまま使えるクエリ:

```sql
SELECT * FROM e2e_users WHERE active = true ORDER BY score DESC LIMIT 10;
SELECT * FROM e2e_users u LEFT JOIN e2e_orders o ON u.__name__ = o.user_id;
SELECT * FROM collection_group('posts') WHERE category = 'release' AND published = true;
```
