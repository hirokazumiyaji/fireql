use crate::value::FireqlValue;
use futures::stream::BoxStream;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize)]
pub struct DocOutput {
    pub id: String,
    pub path: String,
    pub data: BTreeMap<String, FireqlValue>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
#[non_exhaustive]
pub enum FireqlOutput {
    Rows(Vec<DocOutput>),
    Affected { affected: u64 },
    Aggregation(BTreeMap<String, FireqlValue>),
}

/// Result of a streaming execution ([`crate::Fireql::execute_stream`]).
///
/// Plain SELECT statements (no JOIN / aggregation) stream their rows as
/// documents arrive from Firestore, keeping the memory footprint constant
/// regardless of result size (#55). Every other statement kind produces its
/// output as a single value and is returned as [`FireqlStream::Completed`].
#[non_exhaustive]
pub enum FireqlStream<'a> {
    /// Rows of a SELECT statement, streamed as documents arrive.
    Rows(BoxStream<'a, crate::error::Result<DocOutput>>),
    /// A single, already materialized output (aggregations, JOINed SELECTs,
    /// UPDATE/DELETE/INSERT SELECT affected counts).
    Completed(FireqlOutput),
}

impl std::fmt::Debug for FireqlStream<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FireqlStream::Rows(_) => f.write_str("FireqlStream::Rows(..)"),
            FireqlStream::Completed(output) => f
                .debug_tuple("FireqlStream::Completed")
                .field(output)
                .finish(),
        }
    }
}

impl<'a> From<FireqlOutput> for FireqlStream<'a> {
    fn from(output: FireqlOutput) -> Self {
        FireqlStream::Completed(output)
    }
}
