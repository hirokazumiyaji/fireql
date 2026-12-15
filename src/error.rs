use thiserror::Error;

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FireqlError {
    #[error("SQL parse error: {0}")]
    SqlParse(String),
    #[error("Unsupported SQL: {0}")]
    Unsupported(String),
    #[error("UPDATE/DELETE requires a WHERE clause")]
    MissingWhere,
    #[error("Invalid document name: {0}")]
    InvalidDocName(String),
    #[error("Invalid config: {0}")]
    InvalidConfig(String),
    #[error("Invalid query: {0}")]
    InvalidQuery(String),
    #[error("Cannot join on field `{field}`: {reason}")]
    UnsupportedJoinKey { field: String, reason: String },
    #[error("Write to {document} failed (code {code}): {message}")]
    Write {
        document: String,
        code: i32,
        message: String,
    },
    #[error("Partial failure: {affected} writes succeeded, {failed} failed: {first_error}")]
    PartialFailure {
        affected: u64,
        failed: u64,
        #[source]
        first_error: Box<FireqlError>,
    },
    #[error("Firestore error: {0}")]
    Firestore(#[from] firestore::errors::FirestoreError),
    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Format error: {0}")]
    Format(csv::Error),
}

impl From<csv::Error> for FireqlError {
    fn from(err: csv::Error) -> Self {
        // Keep the io::Error so the CLI can recognize a closed pipe.
        if !err.is_io_error() {
            return Self::Format(err);
        }
        let csv::ErrorKind::Io(io) = err.into_kind() else {
            unreachable!("is_io_error guarantees an Io kind")
        };
        Self::Io(io)
    }
}

pub type Result<T> = std::result::Result<T, FireqlError>;
