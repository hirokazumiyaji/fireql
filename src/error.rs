use thiserror::Error;

/// Errors returned by fireql.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FireqlError {
    /// The SQL text could not be parsed.
    #[error("SQL parse error: {0}")]
    SqlParse(String),
    /// The SQL is valid but not supported by fireql.
    #[error("Unsupported SQL: {0}")]
    Unsupported(String),
    /// UPDATE or DELETE was issued without a WHERE clause.
    #[error("UPDATE/DELETE requires a WHERE clause")]
    MissingWhere,
    /// A document name or path is malformed.
    #[error("Invalid document name: {0}")]
    InvalidDocName(String),
    /// The configuration or credentials are invalid.
    #[error("Invalid config: {0}")]
    InvalidConfig(String),
    /// The query is rejected before reaching Firestore.
    #[error("Invalid query: {0}")]
    InvalidQuery(String),
    /// A JOIN key cannot be used for joining.
    #[error("Cannot join on field `{field}`: {reason}")]
    UnsupportedJoinKey {
        /// The JOIN key field.
        field: String,
        /// Why the key cannot be joined on.
        reason: String,
    },
    /// Firestore rejected the write to a single document.
    #[error("Write to {document} failed (code {code}): {message}")]
    Write {
        /// The path of the document that failed.
        document: String,
        /// The gRPC status code returned by Firestore.
        code: i32,
        /// The error message returned by Firestore.
        message: String,
    },
    /// Some writes of a multi-document statement failed while others succeeded.
    #[error("Partial failure: {affected} writes succeeded, {failed} failed: {first_error}")]
    PartialFailure {
        /// The number of documents written successfully.
        affected: u64,
        /// The number of documents whose write failed.
        failed: u64,
        /// The first error encountered.
        #[source]
        first_error: Box<FireqlError>,
    },
    /// Firestore returned an error.
    #[error("Firestore error: {0}")]
    Firestore(#[from] firestore::errors::FirestoreError),
    /// JSON (de)serialization failed.
    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    /// Reading input or writing output failed.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    /// Rendering the output failed.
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

/// Result type used throughout fireql.
pub type Result<T> = std::result::Result<T, FireqlError>;
