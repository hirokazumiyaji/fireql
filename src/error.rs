use thiserror::Error;

/// Errors returned by fireql.
#[derive(Debug, Error)]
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
    /// A write failed after `affected` documents were already written.
    #[error("Partial failure after {affected} writes: {error}")]
    PartialFailure { affected: u64, error: String },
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
    Format(String),
}

/// Result type used throughout fireql.
pub type Result<T> = std::result::Result<T, FireqlError>;
