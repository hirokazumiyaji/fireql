use super::batch::{drain_batch_results, write_batch, BATCH_LIMIT};
use super::doc_name::parse_doc_name;
use super::field_path::{get_field_path, set_field_path};
use super::select::stream_planned_select;
use crate::error::{FireqlError, Result};
use crate::output::FireqlOutput;
use crate::planner::plan_select;
use crate::sql::{CollectionSpec, InsertSelectStatement, SelectProjection};
use firestore::FirestoreDb;
use futures::stream::{StreamExt, TryStreamExt};
use gcloud_sdk::google::firestore::v1::{
    precondition, write, Document, Precondition, Value, Write,
};
use rand::distr::{Alphanumeric, SampleString};
use serde_json::Value as JsonValue;
use std::collections::HashMap;

pub(super) async fn execute_insert_select(
    db: &FirestoreDb,
    stmt: InsertSelectStatement,
    batch_parallelism: usize,
) -> Result<FireqlOutput> {
    let InsertSelectStatement {
        collection,
        columns,
        source,
    } = stmt;
    let crate::sql::SelectStatement {
        collection: source_collection,
        projection,
        filter,
        order_by,
        limit,
        ..
    } = source;
    let return_only_fields = insert_select_return_only_fields(&projection);
    let projection = &projection;
    let planned = plan_select(
        source_collection,
        filter,
        order_by,
        limit,
        return_only_fields,
        Some(db.get_documents_path().as_str()),
    )?;

    let collection_path = insert_collection_path(db, &collection);
    let collection_path = collection_path.as_str();
    let columns = columns.as_deref();

    // Stream the source query and write in BATCH_LIMIT-sized chunks so the
    // full source collection is never held in memory at once.
    let chunk_stream = stream_planned_select(db, planned)
        .await?
        .try_chunks(BATCH_LIMIT)
        .map(|chunk| match chunk {
            Ok(docs) => Ok(docs),
            Err(err) => Err(FireqlError::from(err.1)),
        })
        .map(|chunk_result| async move {
            let chunk = chunk_result?;
            let mut writes = Vec::with_capacity(chunk.len());

            for doc in chunk {
                let parts = build_insert_select_parts(doc, columns, projection)?;
                let id = parts.id.unwrap_or_else(generate_document_id);
                let insert_doc = Document {
                    name: format!("{collection_path}/{id}"),
                    fields: parts.fields,
                    create_time: None,
                    update_time: None,
                };
                writes.push(Write {
                    update_mask: None,
                    update_transforms: vec![],
                    current_document: Some(Precondition {
                        condition_type: Some(precondition::ConditionType::Exists(false)),
                    }),
                    operation: Some(write::Operation::Update(insert_doc)),
                });
            }

            write_batch(db, writes).await
        })
        .buffer_unordered(batch_parallelism);

    drain_batch_results(chunk_stream).await
}

fn insert_select_return_only_fields(projection: &SelectProjection) -> Option<Vec<String>> {
    let SelectProjection::Fields(fields) = projection else {
        return None;
    };
    let fields = fields
        .iter()
        .filter(|field| field.as_str() != "__name__")
        .cloned()
        .collect::<Vec<_>>();
    (!fields.is_empty()).then_some(fields)
}

fn insert_collection_path(db: &FirestoreDb, collection: &CollectionSpec) -> String {
    let documents_path = db.get_documents_path();
    let collection_id = &collection.collection_id;
    collection.parent_path.as_deref().map_or_else(
        || format!("{documents_path}/{collection_id}"),
        |parent| format!("{documents_path}/{parent}/{collection_id}"),
    )
}

struct InsertSelectParts {
    id: Option<String>,
    fields: HashMap<String, Value>,
}

fn build_insert_select_parts(
    doc: Document,
    columns: Option<&[String]>,
    projection: &SelectProjection,
) -> Result<InsertSelectParts> {
    match (columns, projection) {
        (None, SelectProjection::All) => Ok(InsertSelectParts {
            id: None,
            fields: doc.fields,
        }),
        (Some(columns), SelectProjection::Fields(source_fields)) => {
            let doc_id = parse_doc_name(&doc.name)?.id;
            let mut id = None;
            let mut fields = HashMap::new();

            for (target, source) in columns.iter().zip(source_fields) {
                if target == "__name__" {
                    id = Some(doc_id.to_string());
                    continue;
                }

                if source == "__name__" {
                    let value: firestore::FirestoreValue =
                        JsonValue::String(doc_id.to_string()).into();
                    set_field_path(&mut fields, target, value.value);
                } else if let Some(value) = get_field_path(&doc.fields, source) {
                    set_field_path(&mut fields, target, value.clone());
                }
            }

            Ok(InsertSelectParts { id, fields })
        }
        _ => Err(FireqlError::InvalidQuery(
            "Invalid INSERT SELECT projection".to_string(),
        )),
    }
}

fn generate_document_id() -> String {
    Alphanumeric.sample_string(&mut rand::rng(), 20)
}

#[cfg(test)]
mod tests {
    use super::*;
    use gcloud_sdk::google::firestore::v1::value::ValueType;
    use gcloud_sdk::google::firestore::v1::{Document, Value};
    use std::collections::HashMap;

    fn document(name: &str, fields: Vec<(&str, Value)>) -> Document {
        Document {
            name: name.to_string(),
            fields: fields
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect::<HashMap<_, _>>(),
            create_time: None,
            update_time: None,
        }
    }

    fn string_value(value: &str) -> Value {
        Value {
            value_type: Some(ValueType::StringValue(value.to_string())),
        }
    }

    fn integer_value(value: i64) -> Value {
        Value {
            value_type: Some(ValueType::IntegerValue(value)),
        }
    }

    #[test]
    fn insert_select_parts_copy_all_fields_with_auto_id() {
        let doc = document(
            "projects/p/databases/(default)/documents/users/u1",
            vec![
                ("name", string_value("Alice")),
                ("score", integer_value(10)),
            ],
        );

        let parts = build_insert_select_parts(doc, None, &SelectProjection::All).expect("parts");

        assert!(parts.id.is_none());
        assert_eq!(parts.fields.len(), 2);
        assert_eq!(
            parts.fields["name"].value_type,
            Some(ValueType::StringValue("Alice".into()))
        );
        assert_eq!(
            parts.fields["score"].value_type,
            Some(ValueType::IntegerValue(10))
        );
    }

    #[test]
    fn insert_select_parts_preserve_document_id_from_name_column() {
        let doc = document(
            "projects/p/databases/(default)/documents/users/u1",
            vec![("name", string_value("Alice"))],
        );
        let columns = vec!["__name__".to_string(), "name".to_string()];
        let source_fields = vec!["__name__".to_string(), "name".to_string()];

        let parts = build_insert_select_parts(
            doc,
            Some(&columns),
            &SelectProjection::Fields(source_fields),
        )
        .expect("parts");

        assert_eq!(parts.id.as_deref(), Some("u1"));
        assert_eq!(parts.fields.len(), 1);
        assert_eq!(
            parts.fields["name"].value_type,
            Some(ValueType::StringValue("Alice".into()))
        );
    }

    #[test]
    fn insert_select_parts_can_rename_explicit_fields() {
        let doc = document(
            "projects/p/databases/(default)/documents/users/u1",
            vec![("name", string_value("Alice"))],
        );
        let columns = vec!["archived_name".to_string()];
        let source_fields = vec!["name".to_string()];

        let parts = build_insert_select_parts(
            doc,
            Some(&columns),
            &SelectProjection::Fields(source_fields),
        )
        .expect("parts");

        assert!(parts.id.is_none());
        assert_eq!(parts.fields.len(), 1);
        assert_eq!(
            parts.fields["archived_name"].value_type,
            Some(ValueType::StringValue("Alice".into()))
        );
    }

    #[test]
    fn insert_select_parts_resolve_and_write_dotted_paths_as_nested_maps() {
        let mut fields = HashMap::new();
        set_field_path(&mut fields, "profile.age", integer_value(30));
        let doc = Document {
            name: "projects/p/databases/(default)/documents/users/u1".to_string(),
            fields,
            create_time: None,
            update_time: None,
        };
        let columns = vec!["archive.age".to_string()];
        let source_fields = vec!["profile.age".to_string()];

        let parts = build_insert_select_parts(
            doc,
            Some(&columns),
            &SelectProjection::Fields(source_fields),
        )
        .expect("parts");

        assert!(!parts.fields.contains_key("archive.age"));
        assert_eq!(
            get_field_path(&parts.fields, "archive.age"),
            Some(&integer_value(30))
        );
    }

    #[test]
    fn insert_select_parts_keep_quoted_segments_whole() {
        let doc = document(
            "projects/p/databases/(default)/documents/users/u1",
            vec![("first-name", string_value("Alice"))],
        );
        let columns = vec!["`a.b`".to_string()];
        let source_fields = vec!["`first-name`".to_string()];

        let parts = build_insert_select_parts(
            doc,
            Some(&columns),
            &SelectProjection::Fields(source_fields),
        )
        .expect("parts");

        assert_eq!(parts.fields.get("a.b"), Some(&string_value("Alice")));
    }
}
