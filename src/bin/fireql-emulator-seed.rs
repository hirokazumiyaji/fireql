//! Seeds the Firestore emulator with fixture data for end-to-end tests.

use clap::Parser;
use firestore::{FirestoreDb, FirestoreDbOptions};
use serde::Deserialize;
use serde_json::Value;
use std::env;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Parser)]
#[command(
    name = "fireql-emulator-seed",
    about = "Seed reusable e2e data into the Firestore emulator"
)]
struct Cli {
    /// GCP project ID; falls back to GOOGLE_CLOUD_PROJECT, then GCLOUD_PROJECT
    #[arg(long, env = "FIRESTORE_PROJECT_ID")]
    project_id: Option<String>,

    #[arg(long)]
    database_id: Option<String>,

    #[arg(long)]
    fixture: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
struct Fixture {
    collections: Vec<CollectionSeed>,
}

#[derive(Debug, Deserialize)]
struct CollectionSeed {
    path: String,
    documents: Vec<DocumentSeed>,
}

#[derive(Debug, Deserialize)]
struct DocumentSeed {
    id: String,
    data: Value,
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("fireql-emulator-seed error: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();

    let emulator_host = env::var("FIRESTORE_EMULATOR_HOST").map_err(|_| {
        "FIRESTORE_EMULATOR_HOST is required; this command only seeds the emulator".to_string()
    })?;

    let project_id = cli
        .project_id
        .or_else(|| env::var("GOOGLE_CLOUD_PROJECT").ok())
        .or_else(|| env::var("GCLOUD_PROJECT").ok())
        .ok_or("project_id is required (use --project-id or set FIRESTORE_PROJECT_ID / GOOGLE_CLOUD_PROJECT / GCLOUD_PROJECT)")?;
    let fixture_path = cli.fixture.unwrap_or_else(default_fixture_path);
    let fixture = read_fixture(&fixture_path)?;

    let mut options = FirestoreDbOptions::new(project_id.clone());
    if let Some(database_id) = cli.database_id {
        options = options.with_database_id(database_id);
    }
    let db = FirestoreDb::with_options(options).await?;

    let mut total_documents = 0;
    for collection in &fixture.collections {
        // Fixture paths are trusted, so the SQL-side validation is unnecessary here.
        let (parent, collection_id) = match collection.path.rsplit_once('/') {
            Some((parent_path, collection_id)) => (
                format!("{}/{parent_path}", db.get_documents_path()),
                collection_id,
            ),
            None => (db.get_documents_path().clone(), collection.path.as_str()),
        };
        for document in &collection.documents {
            // Without a mask or precondition, update creates the document or replaces it entirely.
            let _: Value = db
                .fluent()
                .update()
                .in_col(collection_id)
                .document_id(&document.id)
                .parent(&parent)
                .object(&document.data)
                .execute()
                .await?;
        }
        total_documents += collection.documents.len();
        println!(
            "seeded {} documents into {}",
            collection.documents.len(),
            collection.path
        );
    }

    println!(
        "seed complete: project_id={project_id} emulator_host={emulator_host} collections={} documents={} fixture={}",
        fixture.collections.len(),
        total_documents,
        fixture_path.display()
    );

    Ok(())
}

fn default_fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/emulator-e2e.json")
}

fn read_fixture(path: &Path) -> Result<Fixture, Box<dyn Error>> {
    let contents = fs::read_to_string(path)?;
    Ok(serde_json::from_str(&contents)?)
}
