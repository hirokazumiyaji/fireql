#![allow(dead_code)]

use fireql::{Fireql, FireqlConfig};
use firestore::{FirestoreDb, FirestoreDbOptions, FirestoreResult};
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{nanos}")
}

pub fn project_id() -> String {
    env::var("FIRESTORE_PROJECT_ID")
        .or_else(|_| env::var("GOOGLE_CLOUD_PROJECT"))
        .or_else(|_| env::var("GCLOUD_PROJECT"))
        .unwrap_or_else(|_| "fireql-emulator".to_string())
}

/// Returns `None` only when no emulator is configured; setup failures after that must fail the test.
pub fn emulator_project_id() -> Option<String> {
    if env::var("FIRESTORE_EMULATOR_HOST").is_err() {
        eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
        return None;
    }
    Some(project_id())
}

pub async fn open_db(project_id: &str) -> FirestoreResult<FirestoreDb> {
    FirestoreDb::with_options(FirestoreDbOptions::new(project_id.to_string())).await
}

pub async fn open_fireql(project_id: &str) -> fireql::Result<Fireql> {
    Fireql::new(FireqlConfig::new(project_id)).await
}

pub async fn open_fireql_with_access_token(
    project_id: &str,
    token: &str,
) -> fireql::Result<Fireql> {
    Fireql::new(FireqlConfig::new(project_id).with_access_token(token)).await
}
