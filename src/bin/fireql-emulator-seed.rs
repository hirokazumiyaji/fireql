use clap::Parser;
use firestore::{FirestoreDb, FirestoreDbOptions};
use gcloud_sdk::google_cloud_auth::credentials::{
    CacheableResource, Credentials, CredentialsProvider, EntityTag,
};
use gcloud_sdk::google_cloud_auth::errors::CredentialsError;
use http::header::{HeaderValue, AUTHORIZATION};
use http::{Extensions, HeaderMap};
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

struct CollectionTarget {
    parent: Option<String>,
    collection_id: String,
}

struct EmulatorCredentials {
    authorization: HeaderValue,
    entity_tag: EntityTag,
}

impl EmulatorCredentials {
    fn new() -> Result<Self, Box<dyn Error>> {
        let mut authorization = HeaderValue::from_static("Bearer owner");
        authorization.set_sensitive(true);
        Ok(Self {
            authorization,
            entity_tag: EntityTag::new(),
        })
    }
}

impl std::fmt::Debug for EmulatorCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EmulatorCredentials")
    }
}

impl CredentialsProvider for EmulatorCredentials {
    async fn headers(
        &self,
        extensions: Extensions,
    ) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
        if extensions.get::<EntityTag>() == Some(&self.entity_tag) {
            return Ok(CacheableResource::NotModified);
        }
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, self.authorization.clone());
        Ok(CacheableResource::New {
            entity_tag: self.entity_tag.clone(),
            data: headers,
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        None
    }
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
    let db =
        FirestoreDb::with_options_auth(options, Credentials::from(EmulatorCredentials::new()?))
            .await?;

    let mut total_documents = 0;
    for collection in &fixture.collections {
        let target = parse_collection_target(&db, &collection.path)?;
        for document in &collection.documents {
            upsert_document(&db, &target, document).await?;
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

fn parse_collection_target(
    db: &FirestoreDb,
    path: &str,
) -> Result<CollectionTarget, Box<dyn Error>> {
    let (collection_id, parent_path) =
        fireql::parse_collection_relative_path(path).map_err(|e| format!("{e}"))?;
    let parent = parent_path.map(|pp| format!("{}/{pp}", db.get_documents_path()));
    Ok(CollectionTarget {
        parent,
        collection_id,
    })
}

async fn upsert_document(
    db: &FirestoreDb,
    target: &CollectionTarget,
    document: &DocumentSeed,
) -> Result<(), Box<dyn Error>> {
    let exists = match &target.parent {
        Some(parent) => db
            .fluent()
            .select()
            .by_id_in(&target.collection_id)
            .parent(parent)
            .obj::<Value>()
            .one(&document.id)
            .await?
            .is_some(),
        None => db
            .fluent()
            .select()
            .by_id_in(&target.collection_id)
            .obj::<Value>()
            .one(&document.id)
            .await?
            .is_some(),
    };

    if exists {
        match &target.parent {
            Some(parent) => {
                let _: Value = db
                    .fluent()
                    .update()
                    .in_col(&target.collection_id)
                    .document_id(&document.id)
                    .parent(parent)
                    .object(&document.data)
                    .execute()
                    .await?;
            }
            None => {
                let _: Value = db
                    .fluent()
                    .update()
                    .in_col(&target.collection_id)
                    .document_id(&document.id)
                    .object(&document.data)
                    .execute()
                    .await?;
            }
        }
    } else {
        match &target.parent {
            Some(parent) => {
                let _: Value = db
                    .fluent()
                    .insert()
                    .into(&target.collection_id)
                    .document_id(&document.id)
                    .parent(parent)
                    .object(&document.data)
                    .execute()
                    .await?;
            }
            None => {
                let _: Value = db
                    .fluent()
                    .insert()
                    .into(&target.collection_id)
                    .document_id(&document.id)
                    .object(&document.data)
                    .execute()
                    .await?;
            }
        }
    }

    Ok(())
}
