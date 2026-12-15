mod support;

use serde_json::json;
use std::io::Write;
use std::process::{Command, Output, Stdio};
use support::{open_db, project_id, should_skip, unique_suffix};

const PROJECT_ENV_VARS: [&str; 3] = [
    "FIRESTORE_PROJECT_ID",
    "GOOGLE_CLOUD_PROJECT",
    "GCLOUD_PROJECT",
];

fn fireql() -> Command {
    Command::new(env!("CARGO_BIN_EXE_fireql"))
}

fn run_with_stdin(mut cmd: Command, stdin: &str) -> Output {
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn help_lists_env_fallbacks() {
    let output = fireql().arg("--help").output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    for var in PROJECT_ENV_VARS {
        assert!(help.contains(var), "missing {var} in help:\n{help}");
    }
}

#[test]
fn zero_batch_parallelism_is_a_usage_error() {
    let output = fireql()
        .args(["--project-id", "p", "--sql", "SELECT * FROM c"])
        .args(["--batch-parallelism", "0"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("--batch-parallelism"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn missing_project_id_fails_with_hint() {
    let mut cmd = fireql();
    for var in PROJECT_ENV_VARS {
        cmd.env_remove(var);
    }
    let output = cmd.args(["--sql", "SELECT * FROM c"]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = stderr(&output);
    assert!(stderr.starts_with("fireql error:"), "{stderr}");
    assert!(stderr.contains("GCLOUD_PROJECT"), "{stderr}");
}

async fn seed_collection(count: usize) -> Option<String> {
    let db = open_db(&project_id()).await?;
    let collection = format!("fireql_cli_{}", unique_suffix());
    for i in 0..count {
        let _: serde_json::Value = db
            .fluent()
            .insert()
            .into(collection.as_str())
            .document_id(format!("d{i:04}"))
            .object(&json!({ "n": i }))
            .execute()
            .await
            .unwrap();
    }
    Some(collection)
}

fn emulator_fireql() -> Command {
    let mut cmd = fireql();
    cmd.args(["--project-id", &project_id()]);
    cmd
}

#[tokio::test]
async fn emulator_reads_sql_from_stdin_in_each_format() {
    if should_skip() {
        eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
        return;
    }
    let Some(collection) = seed_collection(2).await else {
        return;
    };
    let sql = format!("SELECT n FROM {collection} ORDER BY n");

    let output = run_with_stdin(emulator_fireql(), &sql);
    assert!(output.status.success(), "{}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 2);
    assert_eq!(rows[0]["id"], json!("d0000"));

    let mut cmd = emulator_fireql();
    cmd.args(["--format", "csv"]);
    let output = run_with_stdin(cmd, &sql);
    assert!(output.status.success(), "{}", stderr(&output));
    let csv = String::from_utf8(output.stdout).unwrap();
    assert_eq!(csv.lines().next(), Some("id,path,data.n"));
    assert_eq!(csv.lines().count(), 3, "{csv}");

    let mut cmd = emulator_fireql();
    cmd.args(["--format", "table"]);
    let output = run_with_stdin(cmd, &sql);
    assert!(output.status.success(), "{}", stderr(&output));
    let table = String::from_utf8(output.stdout).unwrap();
    assert!(table.contains("data.n"), "{table}");
    assert!(table.contains("d0001"), "{table}");
}

#[tokio::test]
async fn emulator_gcloud_project_env_is_honored() {
    if should_skip() {
        eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
        return;
    }
    let mut cmd = fireql();
    for var in PROJECT_ENV_VARS {
        cmd.env_remove(var);
    }
    let output = cmd
        .env("GCLOUD_PROJECT", project_id())
        .arg("--sql")
        .arg(format!("SELECT * FROM fireql_cli_{}", unique_suffix()))
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(output.stdout, b"[]\n");
}

#[tokio::test]
async fn emulator_query_error_exits_with_one() {
    if should_skip() {
        eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
        return;
    }
    let output = run_with_stdin(emulator_fireql(), "DELETE FROM c");
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(
        stderr(&output).contains("fireql error: UPDATE/DELETE requires a WHERE clause"),
        "{}",
        stderr(&output)
    );
}

#[tokio::test]
async fn emulator_closed_stdout_is_not_an_error() {
    if should_skip() {
        eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
        return;
    }
    let Some(collection) = seed_collection(3).await else {
        return;
    };

    for format in ["json", "csv", "table"] {
        let mut child = emulator_fireql()
            .args(["--format", format, "--sql"])
            .arg(format!("SELECT * FROM {collection}"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Closing the read end before any output is written makes the first
        // write fail with EPIPE, like `fireql ... | head` once head exits.
        drop(child.stdout.take());
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{format}: {:?} {}",
            output.status,
            stderr(&output)
        );
        assert!(stderr(&output).is_empty(), "{format}: {}", stderr(&output));
    }
}
