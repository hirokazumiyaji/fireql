use super::field_path::set_field_path;
use super::select::stream_planned_select;
use crate::error::{FireqlError, Result};
use crate::output::FireqlOutput;
use crate::planner::{plan_select, sql_value_to_firestore};
use crate::sql::{CollectionSpec, FilterExpr, OrderBy, SqlValue};
use firestore::errors::FirestoreError;
use firestore::FirestoreDb;
use futures::stream::{self, StreamExt, TryStreamExt};
use gcloud_sdk::google::firestore::v1::{
    document_transform, precondition, write, Document, DocumentMask, Precondition, Value, Write,
};
use gcloud_sdk::google::rpc::Status;
use gcloud_sdk::tonic::Code;
use std::collections::HashMap;
use std::time::Duration;

pub(super) const BATCH_LIMIT: usize = 500;

/// Split owned items into `BATCH_LIMIT`-sized batches, moving each item into
/// its batch rather than cloning.
pub(super) fn into_batches<T>(items: Vec<T>) -> Vec<Vec<T>> {
    let mut batches = Vec::new();
    let mut iter = items.into_iter().peekable();
    while iter.peek().is_some() {
        batches.push(iter.by_ref().take(BATCH_LIMIT).collect());
    }
    batches
}

pub(super) struct FireqlWrite(pub(super) Write);

impl TryInto<Write> for FireqlWrite {
    type Error = FirestoreError;

    fn try_into(self) -> std::result::Result<Write, Self::Error> {
        Ok(self.0)
    }
}

pub(super) enum BatchOp {
    Update(UpdateParts),
    Delete,
}

pub(super) struct UpdateParts {
    update_mask: DocumentMask,
    fields: HashMap<String, Value>,
    transforms: Vec<document_transform::FieldTransform>,
}

pub(super) fn build_update_parts(
    assignments: Vec<(String, SqlValue)>,
    base_doc_path: Option<&str>,
) -> Result<UpdateParts> {
    let mut update_mask_fields = Vec::with_capacity(assignments.len());
    let mut fields = HashMap::new();
    let mut transforms = Vec::new();

    for (field, value) in assignments {
        match value {
            SqlValue::CurrentTimestamp => {
                transforms.push(document_transform::FieldTransform {
                    field_path: field,
                    transform_type: Some(
                        document_transform::field_transform::TransformType::SetToServerValue(
                            document_transform::field_transform::ServerValue::RequestTime as i32,
                        ),
                    ),
                });
            }
            value => {
                let fv = sql_value_to_firestore(value, base_doc_path)?;
                set_field_path(&mut fields, &field, fv.value);
                update_mask_fields.push(field);
            }
        }
    }

    Ok(UpdateParts {
        update_mask: DocumentMask {
            field_paths: update_mask_fields,
        },
        fields,
        transforms,
    })
}

/// Requires the document to still exist so a document deleted between the
/// match query and the write fails with NOT_FOUND instead of being recreated
/// with only the SET fields.
fn update_write(name: String, parts: &UpdateParts) -> Write {
    Write {
        update_mask: Some(parts.update_mask.clone()),
        update_transforms: parts.transforms.clone(),
        current_document: Some(Precondition {
            condition_type: Some(precondition::ConditionType::Exists(true)),
        }),
        operation: Some(write::Operation::Update(Document {
            name,
            fields: parts.fields.clone(),
            create_time: None,
            update_time: None,
        })),
    }
}

impl BatchOp {
    fn write_for(&self, name: String) -> Write {
        match self {
            BatchOp::Update(parts) => update_write(name, parts),
            BatchOp::Delete => Write {
                update_mask: None,
                update_transforms: vec![],
                current_document: None,
                operation: Some(write::Operation::Delete(name)),
            },
        }
    }
}

const MAX_WRITE_ATTEMPTS: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug, Default)]
pub(super) struct BatchOutcome {
    succeeded: u64,
    failed: u64,
    first_error: Option<FireqlError>,
}

impl BatchOutcome {
    fn record_failure(&mut self, error: FireqlError) {
        self.failed += 1;
        self.first_error.get_or_insert(error);
    }
}

/// Transient per-write statuses that Firestore documents as safe to retry.
fn is_retryable(code: i32) -> bool {
    matches!(
        Code::from_i32(code),
        Code::Aborted | Code::Unavailable | Code::ResourceExhausted
    )
}

fn write_target(write: &Write) -> String {
    match &write.operation {
        Some(write::Operation::Update(doc)) => doc.name.clone(),
        Some(write::Operation::Delete(name)) => name.clone(),
        _ => unreachable!("fireql only issues update and delete writes"),
    }
}

/// The Firestore `BatchWrite` RPC is non-atomic: it returns `Ok` even when
/// individual writes fail, reporting each result in `statuses` (code 0 = OK).
/// Counts successes and permanent failures into `outcome` and returns the
/// writes that should be retried.
fn settle_attempt(
    outcome: &mut BatchOutcome,
    writes: Vec<Write>,
    statuses: &[Status],
    can_retry: bool,
) -> Vec<Write> {
    let mut retry = Vec::new();
    for (i, write) in writes.into_iter().enumerate() {
        let Some(status) = statuses.get(i).filter(|status| status.code != 0) else {
            outcome.succeeded += 1;
            continue;
        };
        if can_retry && is_retryable(status.code) {
            retry.push(write);
        } else {
            outcome.record_failure(FireqlError::Write {
                document: write_target(&write),
                code: status.code,
                message: status.message.clone(),
            });
        }
    }
    retry
}

/// Sends `writes` as one `BatchWrite`, re-sending only the writes whose status
/// is retryable with exponential backoff.
pub(super) async fn write_batch(db: &FirestoreDb, mut pending: Vec<Write>) -> Result<BatchOutcome> {
    let writer = db.create_simple_batch_writer().await?;
    let mut outcome = BatchOutcome::default();
    let mut backoff = INITIAL_BACKOFF;
    for attempt in 1..=MAX_WRITE_ATTEMPTS {
        let mut batch = writer.new_batch();
        for write in &pending {
            batch.add(FireqlWrite(write.clone()))?;
        }
        let response = match batch.write().await {
            Ok(response) => response,
            Err(err) => {
                outcome.failed += pending.len() as u64;
                outcome.first_error.get_or_insert(err.into());
                return Ok(outcome);
            }
        };
        pending = settle_attempt(
            &mut outcome,
            pending,
            &response.statuses,
            attempt < MAX_WRITE_ATTEMPTS,
        );
        if pending.is_empty() {
            break;
        }
        tokio::time::sleep(backoff).await;
        backoff *= 2;
    }
    Ok(outcome)
}

/// Drains a `buffer_unordered` stream of per-chunk write outcomes, summing the
/// counts and keeping only the first error. Any error downgrades the whole
/// statement to `PartialFailure` so callers never see a partial success
/// reported as a full success.
pub(super) async fn drain_batch_results(
    mut stream: impl futures::Stream<Item = Result<BatchOutcome>> + Unpin,
) -> Result<FireqlOutput> {
    let mut affected = 0u64;
    let mut failed = 0u64;
    let mut first_error: Option<FireqlError> = None;

    while let Some(result) = stream.next().await {
        match result {
            Ok(outcome) => {
                affected += outcome.succeeded;
                failed += outcome.failed;
                if let Some(error) = outcome.first_error {
                    first_error.get_or_insert(error);
                }
            }
            Err(err) => {
                first_error.get_or_insert(err);
            }
        }
    }

    if let Some(error) = first_error {
        return Err(FireqlError::PartialFailure {
            affected,
            failed,
            first_error: Box::new(error),
        });
    }

    Ok(FireqlOutput::Affected { affected })
}

pub(super) async fn execute_batch_write(
    db: &FirestoreDb,
    collection: CollectionSpec,
    filter: FilterExpr,
    order_by: Vec<OrderBy>,
    limit: Option<u32>,
    batch_parallelism: usize,
    op: BatchOp,
) -> Result<FireqlOutput> {
    let planned = plan_select(
        collection,
        Some(filter),
        order_by,
        limit,
        None,
        Some(db.get_documents_path().as_str()),
    )?;

    // Stream the query so only document names are kept in memory; the full
    // document bodies are dropped as each result arrives.
    let doc_names: Vec<String> = stream_planned_select(db, planned)
        .await?
        .map_ok(|doc| doc.name)
        .try_collect()
        .await?;

    let chunks = into_batches(doc_names);
    let op = &op;
    let stream = stream::iter(chunks.into_iter().map(|chunk| async move {
        let writes = chunk.into_iter().map(|name| op.write_for(name)).collect();
        write_batch(db, writes).await
    }))
    .buffer_unordered(batch_parallelism);

    drain_batch_results(stream).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use gcloud_sdk::google::firestore::v1::document_transform::field_transform::{
        ServerValue, TransformType,
    };
    use gcloud_sdk::google::firestore::v1::value::ValueType;
    use serde_json::Value as JsonValue;

    #[test]
    fn update_parts_turn_current_timestamp_into_server_timestamp_transform() {
        let assignments = vec![("updated_at".to_string(), SqlValue::CurrentTimestamp)];

        let parts = build_update_parts(assignments, None).expect("parts");

        assert!(parts.update_mask.field_paths.is_empty());
        assert!(parts.fields.is_empty());
        assert_eq!(parts.transforms.len(), 1);
        assert_eq!(parts.transforms[0].field_path, "updated_at");
        assert_eq!(
            parts.transforms[0].transform_type,
            Some(TransformType::SetToServerValue(
                ServerValue::RequestTime as i32
            ))
        );
    }

    #[test]
    fn update_parts_mix_normal_fields_and_server_timestamp_transform() {
        let assignments = vec![
            (
                "status".to_string(),
                SqlValue::Literal(JsonValue::String("active".to_string())),
            ),
            ("updated_at".to_string(), SqlValue::CurrentTimestamp),
        ];

        let parts = build_update_parts(assignments, None).expect("parts");

        assert_eq!(parts.update_mask.field_paths, vec!["status".to_string()]);
        assert_eq!(parts.fields.len(), 1);
        assert_eq!(
            parts.fields["status"].value_type,
            Some(ValueType::StringValue("active".to_string()))
        );
        assert_eq!(parts.transforms.len(), 1);
        assert_eq!(parts.transforms[0].field_path, "updated_at");
        assert_eq!(
            parts.transforms[0].transform_type,
            Some(TransformType::SetToServerValue(
                ServerValue::RequestTime as i32
            ))
        );
    }

    #[test]
    fn update_parts_nest_dotted_fields_and_keep_dotted_mask() {
        let assignments = vec![(
            "profile.age".to_string(),
            SqlValue::Literal(JsonValue::from(30)),
        )];

        let parts = build_update_parts(assignments, None).expect("parts");

        assert_eq!(
            parts.update_mask.field_paths,
            vec!["profile.age".to_string()]
        );
        let Some(ValueType::MapValue(profile)) = &parts.fields["profile"].value_type else {
            panic!("expected profile map, got {:?}", parts.fields);
        };
        assert_eq!(
            profile.fields["age"].value_type,
            Some(ValueType::IntegerValue(30))
        );
    }

    #[tokio::test]
    async fn update_write_fails_for_missing_document_instead_of_creating_it() {
        if std::env::var("FIRESTORE_EMULATOR_HOST").is_err() {
            eprintln!("skip emulator test: FIRESTORE_EMULATOR_HOST is not set");
            return;
        }
        let project_id =
            std::env::var("FIRESTORE_PROJECT_ID").unwrap_or_else(|_| "fireql-emulator".into());
        let db = FirestoreDb::new(project_id).await.expect("db");
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let collection = format!("fireql_update_missing_{nanos}");
        let doc_path = format!("{}/{collection}/ghost", db.get_documents_path());
        let assignments = vec![(
            "status".to_string(),
            SqlValue::Literal(JsonValue::String("active".to_string())),
        )];
        let parts = build_update_parts(assignments, None).expect("parts");

        let writer = db.create_simple_batch_writer().await.expect("writer");
        let mut batch = writer.new_batch();
        batch
            .add(FireqlWrite(update_write(doc_path, &parts)))
            .expect("add");
        let response = batch.write().await.expect("batch write");

        const NOT_FOUND: i32 = 5;
        assert_eq!(response.statuses[0].code, NOT_FOUND);
        let doc = db
            .fluent()
            .select()
            .by_id_in(&collection)
            .one("ghost")
            .await
            .expect("get");
        assert!(doc.is_none(), "missing document must not be created");
    }

    #[test]
    fn update_write_targets_document_name_with_shared_parts() {
        let assignments = vec![
            (
                "status".to_string(),
                SqlValue::Literal(JsonValue::String("active".to_string())),
            ),
            ("updated_at".to_string(), SqlValue::CurrentTimestamp),
        ];
        let op = BatchOp::Update(build_update_parts(assignments, None).expect("parts"));
        let name = "projects/p/databases/(default)/documents/users/u1/orders/o1";

        let write = op.write_for(name.to_string());

        assert_eq!(
            write.update_mask.expect("mask").field_paths,
            vec!["status".to_string()]
        );
        assert_eq!(write.update_transforms.len(), 1);
        assert_eq!(
            write.current_document,
            Some(Precondition {
                condition_type: Some(precondition::ConditionType::Exists(true)),
            })
        );
        match write.operation {
            Some(write::Operation::Update(doc)) => {
                assert_eq!(doc.name, name);
                assert_eq!(
                    doc.fields["status"].value_type,
                    Some(ValueType::StringValue("active".to_string()))
                );
            }
            other => panic!("expected update operation, got {other:?}"),
        }
    }

    #[test]
    fn delete_write_targets_document_name() {
        let name = "projects/p/databases/(default)/documents/users/u1";

        assert_eq!(
            BatchOp::Delete.write_for(name.to_string()),
            delete_write(name)
        );
    }

    fn status(code: i32, message: &str) -> Status {
        Status {
            code,
            message: message.to_string(),
            details: vec![],
        }
    }

    fn delete_write(name: &str) -> Write {
        Write {
            update_mask: None,
            update_transforms: vec![],
            current_document: None,
            operation: Some(write::Operation::Delete(name.to_string())),
        }
    }

    #[test]
    fn retryable_codes_are_aborted_unavailable_and_resource_exhausted() {
        for code in [Code::Aborted, Code::Unavailable, Code::ResourceExhausted] {
            assert!(is_retryable(code as i32), "{code:?} should be retryable");
        }
        for code in [
            Code::Ok,
            Code::AlreadyExists,
            Code::FailedPrecondition,
            Code::NotFound,
            Code::InvalidArgument,
            Code::PermissionDenied,
        ] {
            assert!(
                !is_retryable(code as i32),
                "{code:?} should not be retryable"
            );
        }
    }

    #[test]
    fn settle_attempt_returns_only_retryable_writes_for_retry() {
        let writes = vec![delete_write("a"), delete_write("b"), delete_write("c")];
        let statuses = vec![
            status(0, ""),
            status(Code::Unavailable as i32, "try again"),
            status(Code::AlreadyExists as i32, "already exists"),
        ];
        let mut outcome = BatchOutcome::default();

        let retry = settle_attempt(&mut outcome, writes, &statuses, true);

        assert_eq!(retry, vec![delete_write("b")]);
        assert_eq!(outcome.succeeded, 1);
        assert_eq!(outcome.failed, 1);
        match outcome.first_error {
            Some(FireqlError::Write { document, code, .. }) => {
                assert_eq!(document, "c");
                assert_eq!(code, Code::AlreadyExists as i32);
            }
            other => panic!("expected write error, got {other:?}"),
        }
    }

    #[test]
    fn settle_attempt_fails_retryable_writes_when_attempts_are_exhausted() {
        let writes = vec![delete_write("a")];
        let statuses = vec![status(Code::Aborted as i32, "contention")];
        let mut outcome = BatchOutcome::default();

        let retry = settle_attempt(&mut outcome, writes, &statuses, false);

        assert!(retry.is_empty());
        assert_eq!(outcome.failed, 1);
        assert!(matches!(
            outcome.first_error,
            Some(FireqlError::Write { code, .. }) if code == Code::Aborted as i32
        ));
    }

    #[test]
    fn settle_attempt_treats_empty_statuses_as_success() {
        let mut outcome = BatchOutcome::default();

        let retry = settle_attempt(&mut outcome, vec![delete_write("a")], &[], true);

        assert!(retry.is_empty());
        assert_eq!(outcome.succeeded, 1);
        assert_eq!(outcome.failed, 0);
    }

    fn outcome(succeeded: u64, failed: u64, first_error: Option<FireqlError>) -> BatchOutcome {
        BatchOutcome {
            succeeded,
            failed,
            first_error,
        }
    }

    #[tokio::test]
    async fn drain_batch_results_sums_affected_on_success() {
        let stream = stream::iter(vec![Ok(outcome(2, 0, None)), Ok(outcome(3, 0, None))]);
        let output = drain_batch_results(stream).await.unwrap();
        match output {
            FireqlOutput::Affected { affected } => assert_eq!(affected, 5),
            other => panic!("expected affected output, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn drain_batch_results_reports_counts_and_first_error_as_partial_failure() {
        let stream = stream::iter(vec![
            Ok(outcome(2, 0, None)),
            Ok(outcome(
                1,
                2,
                Some(FireqlError::InvalidQuery("boom".to_string())),
            )),
            Err(FireqlError::InvalidQuery("later".to_string())),
        ]);
        let err = drain_batch_results(stream).await.unwrap_err();
        match err {
            FireqlError::PartialFailure {
                affected,
                failed,
                first_error,
            } => {
                assert_eq!(affected, 3);
                assert_eq!(failed, 2);
                assert!(matches!(*first_error, FireqlError::InvalidQuery(ref m) if m == "boom"));
            }
            other => panic!("expected partial failure, got {other:?}"),
        }
    }
}
