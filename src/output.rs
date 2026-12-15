use crate::value::FireqlValue;
use futures::stream::BoxStream;
use serde::Serialize;
use std::collections::HashMap;

/// A document returned by a SELECT.
#[derive(Debug, Clone, Serialize)]
pub struct DocOutput {
    /// The document id.
    pub id: String,
    /// The document path relative to the database's documents root.
    pub path: String,
    /// The document fields.
    pub data: HashMap<String, FireqlValue>,
}

/// Result of [`crate::Fireql::execute`].
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum FireqlOutput {
    /// Rows of a SELECT statement.
    Rows(Vec<DocOutput>),
    /// Number of documents written by INSERT SELECT, UPDATE or DELETE.
    Affected {
        /// The number of documents written.
        affected: u64,
    },
    /// Aggregation results keyed by output column name.
    Aggregation(HashMap<String, FireqlValue>),
}

/// Result of a streaming execution ([`crate::Fireql::execute_stream`]).
///
/// Plain SELECT statements (no JOIN / aggregation) stream their rows as
/// documents arrive from Firestore, keeping the memory footprint constant
/// regardless of result size (#55). Every other statement kind produces its
/// output as a single value and is returned as [`FireqlStream::Completed`].
pub enum FireqlStream<'a> {
    /// Rows of a SELECT statement, streamed as documents arrive.
    Rows(BoxStream<'a, crate::error::Result<DocOutput>>),
    /// A single, already materialized output (aggregations, JOINed SELECTs,
    /// UPDATE/DELETE/INSERT SELECT affected counts).
    Completed(FireqlOutput),
}

impl<'a> From<FireqlOutput> for FireqlStream<'a> {
    fn from(output: FireqlOutput) -> Self {
        FireqlStream::Completed(output)
    }
}
