use super::doc_name::doc_to_output;
use crate::error::{FireqlError, Result};
use crate::joiner::{extract_join_keys, hash_join, JoinKey, JoinParams};
use crate::output::{DocOutput, FireqlOutput};
use crate::planner::{plan_aggregation, plan_select, PlannedSelect, MAX_IN_VALUES};
use crate::sql::{
    field_path, field_path_segments, Aggregation, FilterExpr, JoinSpec, SelectProjection, SqlValue,
};
use crate::value::FireqlValue;
use firestore::select_builder::{FirestoreSelectDocBuilder, FirestoreSelectInitialBuilder};
use firestore::FirestoreDb;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use gcloud_sdk::google::firestore::v1::Document;

/// Upper bound on concurrent IN-chunk queries per join step: enough to hide
/// round-trip latency without flooding Firestore with requests.
const RIGHT_FETCH_CONCURRENCY: usize = 8;

pub(super) async fn stream_planned_select<'b>(
    db: &'b FirestoreDb,
    planned: PlannedSelect,
) -> Result<BoxStream<'b, firestore::FirestoreResult<Document>>> {
    let mut q = db.fluent().select();
    if let Some(fields) = &planned.return_only_fields {
        q = q.fields(fields);
    }
    let mut q = scoped_query(q, &planned);
    if !planned.order_by.is_empty() {
        q = q.order(|o| o.fields(planned.order_by.clone()));
    }
    if let Some(limit) = planned.limit {
        q = q.limit(limit);
    }
    Ok(q.stream_query_with_errors().await?)
}

/// Applies the collection scope and WHERE filter shared by document and
/// aggregation queries.
fn scoped_query<'a>(
    q: FirestoreSelectInitialBuilder<'a, FirestoreDb>,
    planned: &PlannedSelect,
) -> FirestoreSelectDocBuilder<'a, FirestoreDb> {
    let mut q = q.from(planned.collection_id.clone());
    if let Some(parent) = &planned.parent {
        q = q.parent(parent);
    }
    if planned.all_descendants {
        q = q.all_descendants();
    }
    if let Some(filter) = planned.filter.clone() {
        q = q.filter(move |_| Some(filter.clone()));
    }
    q
}

/// Streams a plain SELECT (fields projection, no JOIN) as `DocOutput`s as
/// documents arrive from Firestore (#55). The stream borrows only `db`, so
/// callers may consume it while the parsed statement is dropped.
pub(super) async fn stream_select_rows<'a>(
    db: &'a FirestoreDb,
    stmt: crate::sql::SelectStatement,
) -> Result<BoxStream<'a, Result<DocOutput>>> {
    let crate::sql::SelectStatement {
        collection,
        projection,
        filter,
        order_by,
        limit,
        ..
    } = stmt;
    let return_only_fields = match projection {
        SelectProjection::Fields(fields) => Some(fields),
        SelectProjection::All | SelectProjection::Aggregations(_) => None,
    };
    let planned = plan_select(
        collection,
        filter,
        order_by,
        limit,
        return_only_fields,
        Some(db.get_documents_path().as_str()),
    )?;

    Ok(stream_planned_select(db, planned)
        .await?
        .map_err(FireqlError::from)
        .and_then(|doc| async move { doc_to_output(doc) })
        .boxed())
}

pub(super) async fn execute_select(
    db: &FirestoreDb,
    stmt: crate::sql::SelectStatement,
) -> Result<FireqlOutput> {
    if !stmt.joins.is_empty() {
        return execute_join_select(db, stmt).await;
    }

    match stmt {
        crate::sql::SelectStatement {
            collection,
            filter,
            order_by,
            limit,
            projection: SelectProjection::Aggregations(aggregations),
            ..
        } => {
            let planned = plan_aggregation(
                collection,
                filter,
                order_by,
                limit,
                aggregations,
                Some(db.get_documents_path().as_str()),
            )?;
            let docs = scoped_query(db.fluent().select(), &planned.select)
                .aggregate(|agg| {
                    agg.fields(planned.aggregations.iter().map(|a| match &a.func {
                        Aggregation::Count => agg.field(&a.alias).count(),
                        Aggregation::Sum(field) => agg.field(&a.alias).sum(field),
                        Aggregation::Avg(field) => agg.field(&a.alias).avg(field),
                    }))
                })
                .query()
                .await?;
            let data = docs
                .into_iter()
                .next()
                .map(|doc| FireqlValue::from_document_fields(doc.fields))
                .transpose()?
                .unwrap_or_default();
            Ok(FireqlOutput::Aggregation(data))
        }
        stmt => {
            let rows: Vec<DocOutput> = stream_select_rows(db, stmt).await?.try_collect().await?;
            Ok(FireqlOutput::Rows(rows))
        }
    }
}

/// Resolves the left-side join key for a join step against `current_result`.
///
/// `__name__` resolves to the leading table's `DocOutput.id`, which is
/// preserved across every join, so it stays unqualified when the ON clause
/// references the leading alias even on chained joins. When it references a
/// previously joined right table (e.g. `o.__name__`), `hash_join` preserves
/// that table's document id under `{alias}.__name__`, so the key resolves to
/// the prefixed data field. A qualifier that refers to neither the leading
/// table nor a joined table is rejected, since no row data can supply it.
/// Regular fields, by contrast, are prefixed with their alias on chained
/// joins because the left rows are already prefixed (e.g. `u.dept_id`).
fn effective_left_join_field(
    join: &JoinSpec,
    is_joined: bool,
    left_alias: &str,
    joined_names: &[String],
) -> Result<String> {
    if join.left_field == "__name__" {
        let qualifier = join.left_alias.as_deref().unwrap_or(left_alias);
        if is_joined && qualifier != left_alias {
            if joined_names.iter().any(|name| name == qualifier) {
                return Ok(format!("{qualifier}.__name__"));
            }
            return Err(FireqlError::Unsupported(format!(
                "JOIN on `{qualifier}.__name__` is not supported; `{qualifier}` refers to neither the leading table nor a previously joined table"
            )));
        }
        Ok("__name__".to_string())
    } else if is_joined {
        let alias = join.left_alias.as_deref().unwrap_or(left_alias);
        Ok(format!("{alias}.{}", join.left_field))
    } else {
        Ok(join.left_field.clone())
    }
}

async fn execute_join_select(
    db: &FirestoreDb,
    stmt: crate::sql::SelectStatement,
) -> Result<FireqlOutput> {
    let crate::sql::SelectStatement {
        collection,
        alias,
        projection,
        filter,
        order_by,
        limit,
        joins,
    } = stmt;
    let left_alias = alias.unwrap_or_else(|| collection.collection_id.clone());
    let left_planned = plan_select(
        collection,
        filter,
        order_by,
        limit,
        None,
        Some(db.get_documents_path().as_str()),
    )?;
    let left_docs: Vec<DocOutput> = stream_planned_select(db, left_planned)
        .await?
        .map_err(FireqlError::from)
        .and_then(|doc| async move { doc_to_output(doc) })
        .try_collect()
        .await?;

    let mut current_result = left_docs;
    let mut is_joined = false;
    // これまでに結合した右側テーブルの別名 (別名がなければコレクション名)。
    // 後続の JOIN の ON 句が先行する右側テーブルの `__name__` を参照できるかの
    // 判定に使う。
    let mut joined_names: Vec<String> = Vec::with_capacity(joins.len());

    for (index, join) in joins.iter().enumerate() {
        let effective_left_field =
            effective_left_join_field(join, is_joined, &left_alias, &joined_names)?;

        let mut keys = extract_join_keys(&current_result, &effective_left_field)?;
        if join.right_field == "__name__" {
            // Keys that are not valid document ids can never match and Firestore rejects them.
            keys.retain(is_document_id_key);
        }
        if keys.is_empty() && join.join_type == crate::sql::JoinType::Inner {
            return Ok(FireqlOutput::Rows(vec![]));
        }

        let right_prefix = join
            .right_alias
            .as_deref()
            .unwrap_or(&join.collection.collection_id);

        let return_fields =
            right_return_fields(&projection, join, &joins[index + 1..], right_prefix);
        let right_docs = fetch_right_docs(db, join, &keys, return_fields).await?;

        current_result = hash_join(
            current_result,
            &right_docs,
            &JoinParams {
                left_field: &effective_left_field,
                right_field: &join.right_field,
                join_type: join.join_type,
                left_prefix: &left_alias,
                right_prefix,
                prefix_left: !is_joined,
            },
        )?;

        is_joined = true;
        joined_names.push(right_prefix.to_string());
    }

    retain_projected_fields(&mut current_result, &projection);

    Ok(FireqlOutput::Rows(current_result))
}

fn is_document_id_key(key: &JoinKey<'_>) -> bool {
    matches!(key, JoinKey::String(s) if !s.is_empty() && !s.contains('/'))
}

/// Right-side fields a join step must fetch: those an explicit projection can
/// select from this table plus the keys this and later join steps read from
/// it, as field paths. `None` fetches whole documents (wildcard projection).
fn right_return_fields(
    projection: &SelectProjection,
    join: &JoinSpec,
    later_joins: &[JoinSpec],
    right_prefix: &str,
) -> Option<Vec<String>> {
    let SelectProjection::Fields(fields) = projection else {
        return None;
    };
    let mut return_fields = vec![field_path([join.right_field.as_str()])];
    return_fields.extend(fields.iter().filter_map(|field| {
        match field_path_segments(field).as_slice() {
            [qualifier, rest @ ..] if !rest.is_empty() => {
                (qualifier == right_prefix).then(|| field_path(rest.iter().map(String::as_str)))
            }
            _ => Some(field.clone()),
        }
    }));
    return_fields.extend(
        later_joins
            .iter()
            .filter(|later| later.left_alias.as_deref() == Some(right_prefix))
            .map(|later| field_path([later.left_field.as_str()])),
    );
    return_fields.sort();
    return_fields.dedup();
    Some(return_fields)
}

/// Fetches the right-side documents matching any of `keys` for one join step,
/// querying Firestore in `MAX_IN_VALUES`-sized IN chunks, several at a time.
async fn fetch_right_docs(
    db: &FirestoreDb,
    join: &JoinSpec,
    keys: &[JoinKey<'_>],
    return_fields: Option<Vec<String>>,
) -> Result<Vec<DocOutput>> {
    let doc_path = match &join.collection.parent_path {
        Some(pp) => format!(
            "{}/{}/{}",
            db.get_documents_path(),
            pp,
            join.collection.collection_id
        ),
        None => format!(
            "{}/{}",
            db.get_documents_path(),
            join.collection.collection_id
        ),
    };

    let planned_chunks = keys.chunks(MAX_IN_VALUES).map(|chunk| {
        // `__name__` / document-key filters require a ReferenceValue on the
        // wire; a plain string literal is rejected by Firestore as
        // "__key__ filter value must be a Key".
        let in_values: Vec<SqlValue> = if join.right_field == "__name__" {
            chunk
                .iter()
                .map(|k| match k {
                    JoinKey::String(s) => SqlValue::Reference(format!("{doc_path}/{s}")),
                    _ => SqlValue::Literal(k.to_json_value()),
                })
                .collect()
        } else {
            chunk
                .iter()
                .map(|k| SqlValue::Literal(k.to_json_value()))
                .collect()
        };

        let in_filter = FilterExpr::InList {
            field: join.right_field.clone(),
            values: in_values,
            negated: false,
        };

        plan_select(
            join.collection.clone(),
            Some(in_filter),
            Vec::new(),
            None,
            return_fields.clone(),
            Some(db.get_documents_path().as_str()),
        )
    });

    futures::stream::iter(planned_chunks)
        .map(|planned| async move {
            stream_planned_select(db, planned?)
                .await?
                .map_err(FireqlError::from)
                .and_then(|doc| async move { doc_to_output(doc) })
                .try_collect::<Vec<DocOutput>>()
                .await
        })
        .buffered(RIGHT_FETCH_CONCURRENCY)
        .try_concat()
        .await
}

/// Narrows joined rows to the explicitly projected fields. A requested field
/// matches either an exact (possibly alias-prefixed) key or the suffix of a
/// prefixed key, so `SELECT name` keeps both `name` and `u.name`. A no-op for
/// wildcard projections.
fn retain_projected_fields(rows: &mut [DocOutput], projection: &SelectProjection) {
    let SelectProjection::Fields(fields) = projection else {
        return;
    };

    let fields: Vec<String> = fields
        .iter()
        .map(|field| field_path_segments(field).join("."))
        .collect();
    let is_projected = |key: &str| {
        fields.iter().any(|field| {
            key == field
                || (!field.contains('.')
                    && key
                        .strip_suffix(field.as_str())
                        .is_some_and(|rest| rest.ends_with('.')))
        })
    };

    for doc in rows {
        doc.data.retain(|k, _| is_projected(k));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::CollectionSpec;

    #[test]
    fn is_document_id_key_accepts_only_plain_non_empty_strings() {
        assert!(is_document_id_key(&JoinKey::String("u1")));
        assert!(!is_document_id_key(&JoinKey::String("")));
        assert!(!is_document_id_key(&JoinKey::String("a/b")));
        assert!(!is_document_id_key(&JoinKey::Integer(1)));
        assert!(!is_document_id_key(&JoinKey::Boolean(true)));
    }

    fn join_spec(left_field: &str, right_field: &str, left_alias: Option<&str>) -> JoinSpec {
        JoinSpec {
            join_type: crate::sql::JoinType::Inner,
            collection: CollectionSpec {
                collection_id: "right".to_string(),
                parent_path: None,
                is_group: false,
            },
            left_field: left_field.to_string(),
            right_field: right_field.to_string(),
            left_alias: left_alias.map(|s| s.to_string()),
            right_alias: None,
        }
    }

    #[test]
    fn effective_left_field_first_join_uses_field_as_is() {
        let name_join = join_spec("__name__", "user_id", Some("u"));
        assert_eq!(
            effective_left_join_field(&name_join, false, "u", &[]).unwrap(),
            "__name__"
        );
        let field_join = join_spec("dept_id", "__name__", Some("u"));
        assert_eq!(
            effective_left_join_field(&field_join, false, "u", &[]).unwrap(),
            "dept_id"
        );
    }

    #[test]
    fn effective_left_field_chained_name_resolves_to_leading_id() {
        let join = join_spec("__name__", "user_id", Some("u"));
        assert_eq!(
            effective_left_join_field(&join, true, "u", &[]).unwrap(),
            "__name__"
        );
    }

    #[test]
    fn effective_left_field_chained_regular_field_is_prefixed() {
        let join = join_spec("dept_id", "__name__", Some("u"));
        assert_eq!(
            effective_left_join_field(&join, true, "u", &[]).unwrap(),
            "u.dept_id"
        );
    }

    #[test]
    fn effective_left_field_chained_prior_right_name_resolves_to_prefixed_key() {
        let join = join_spec("__name__", "order_id", Some("o"));
        let joined = vec!["o".to_string()];
        assert_eq!(
            effective_left_join_field(&join, true, "u", &joined).unwrap(),
            "o.__name__"
        );
    }

    #[test]
    fn effective_left_field_chained_unknown_name_qualifier_is_rejected() {
        let join = join_spec("__name__", "order_id", Some("x"));
        let joined = vec!["o".to_string()];
        let err = effective_left_join_field(&join, true, "u", &joined).unwrap_err();
        assert!(matches!(err, FireqlError::Unsupported(_)));
    }

    fn row(fields: &[(&str, FireqlValue)]) -> DocOutput {
        DocOutput {
            id: "d1".to_string(),
            path: "c/d1".to_string(),
            data: fields
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        }
    }

    #[test]
    fn retain_projected_fields_keeps_exact_and_alias_prefixed_matches() {
        let mut rows = vec![row(&[
            ("name", FireqlValue::String("Alice".into())),
            ("u.name", FireqlValue::String("Bob".into())),
            ("o.total", FireqlValue::Integer(1)),
            ("username", FireqlValue::String("carol".into())),
        ])];

        retain_projected_fields(
            &mut rows,
            &SelectProjection::Fields(vec!["name".to_string()]),
        );

        let mut keys: Vec<_> = rows[0].data.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["name", "u.name"]);
    }

    #[test]
    fn retain_projected_fields_is_noop_for_wildcard() {
        let mut rows = vec![row(&[
            ("a", FireqlValue::Integer(1)),
            ("b", FireqlValue::Integer(2)),
        ])];

        retain_projected_fields(&mut rows, &SelectProjection::All);

        assert_eq!(rows[0].data.len(), 2);
    }

    #[test]
    fn right_return_fields_keeps_projected_and_join_key_fields() {
        let join = join_spec("__name__", "user_id", Some("u"));
        let mut later = join_spec("product_id", "__name__", Some("o"));
        later.right_alias = Some("p".to_string());
        let projection = SelectProjection::Fields(vec![
            "u.name".to_string(),
            "o.amount".to_string(),
            "o.`unit-price`".to_string(),
            "o.address.city".to_string(),
            "`o.raw`".to_string(),
            "note".to_string(),
        ]);

        let fields = right_return_fields(&projection, &join, &[later], "o");

        assert_eq!(
            fields,
            Some(vec![
                "`o.raw`".to_string(),
                "`unit-price`".to_string(),
                "address.city".to_string(),
                "amount".to_string(),
                "note".to_string(),
                "product_id".to_string(),
                "user_id".to_string(),
            ])
        );
    }

    #[test]
    fn right_return_fields_fetches_whole_documents_for_wildcard() {
        let join = join_spec("__name__", "user_id", Some("u"));

        let fields = right_return_fields(&SelectProjection::All, &join, &[], "o");

        assert_eq!(fields, None);
    }
}
