#![allow(dead_code)]

use fireql::{Fireql, FireqlConfig};
use firestore::{FirestoreDb, FirestoreDbOptions, FirestoreResult};
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

// The clock alone collides between parallel tests on platforms with microsecond resolution.
static COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{nanos}{seq:04}")
}

pub(crate) fn project_id() -> String {
    env::var("FIRESTORE_PROJECT_ID")
        .or_else(|_| env::var("GOOGLE_CLOUD_PROJECT"))
        .or_else(|_| env::var("GCLOUD_PROJECT"))
        .unwrap_or_else(|_| "fireql-emulator".to_string())
}

/// Returns `None` only when no emulator is configured; setup failures after that must fail the test.
pub(crate) fn emulator_project_id() -> Option<String> {
    if env::var("FIRESTORE_EMULATOR_HOST").is_err() {
        eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
        return None;
    }
    Some(project_id())
}

pub(crate) async fn open_db(project_id: &str) -> FirestoreResult<FirestoreDb> {
    FirestoreDb::with_options(FirestoreDbOptions::new(project_id.to_string())).await
}

pub(crate) async fn open_fireql(project_id: &str) -> fireql::Result<Fireql> {
    Fireql::new(FireqlConfig::new(project_id)).await
}
