//! Firestore emulator integration tests.

mod support;

use fireql::{
    write_csv_rows, DocOutput, FireqlError, FireqlOutput, FireqlStream, FireqlValue, Format,
};
use futures::TryStreamExt;
use serde_json::json;
use support::{emulator_project_id, open_db, open_fireql, unique_suffix};

async fn create_test_doc(
    db: &firestore::FirestoreDb,
    collection: &str,
    doc_id: &str,
    data: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let _: serde_json::Value = db
        .fluent()
        .insert()
        .into(collection)
        .document_id(doc_id)
        .object(data)
        .execute()
        .await?;
    Ok(())
}

async fn create_test_doc_at(
    db: &firestore::FirestoreDb,
    parent: &str,
    collection: &str,
    doc_id: &str,
    data: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let _: serde_json::Value = db
        .fluent()
        .insert()
        .into(collection)
        .document_id(doc_id)
        .parent(parent)
        .object(data)
        .execute()
        .await?;
    Ok(())
}

#[tokio::test]
async fn emulator_select_update_delete() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_users_{}", unique_suffix());
    let doc_id = "user1";

    let data = json!({
        "age": 30,
        "active": true,
    });
    create_test_doc(&db, &collection, doc_id, &data).await?;

    let select_sql = format!("SELECT * FROM {collection} WHERE age = 30 LIMIT 10");
    let output = fireql.execute(&select_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, doc_id);
            assert!(rows[0].path.contains(&collection));
        }
        _ => panic!("expected rows"),
    }

    let update_sql = format!("UPDATE {collection} SET active = false WHERE age = 30");
    let output = fireql.execute(&update_sql).await?;
    match output {
        FireqlOutput::Affected { affected } => {
            assert_eq!(affected, 1);
        }
        _ => panic!("expected affected"),
    }

    let delete_sql = format!("DELETE FROM {collection} WHERE age = 30");
    let output = fireql.execute(&delete_sql).await?;
    match output {
        FireqlOutput::Affected { affected } => {
            assert_eq!(affected, 1);
        }
        _ => panic!("expected affected"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_quoted_field_names_are_single_segments() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_quoted_{}", unique_suffix());
    let data = json!({ "first-name": "Alice", "a.b": 1, "a": { "b": 2 } });
    create_test_doc(&db, &collection, "u1", &data).await?;

    let update_sql =
        format!("UPDATE {collection} u SET u.\"a.b\" = 3 WHERE \"first-name\" = 'Alice'");
    match fireql.execute(&update_sql).await? {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        _ => panic!("expected affected"),
    }

    let sql = format!(
        "SELECT \"first-name\", \"a.b\" FROM {collection} WHERE \"first-name\" = 'Alice' AND \"a.b\" = 3 ORDER BY \"a.b\""
    );
    match fireql.execute(&sql).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].data.get("first-name"),
                Some(&FireqlValue::String("Alice".into()))
            );
            assert_eq!(rows[0].data.get("a.b"), Some(&FireqlValue::Integer(3)));
            assert!(!rows[0].data.contains_key("a"));
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_alias_qualified_fields_address_top_level_fields(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_alias_{}", unique_suffix());
    create_test_doc(&db, &collection, "doc1", &json!({ "status": "y" })).await?;

    let update_sql = format!("UPDATE {collection} u SET u.status = 'x' WHERE u.status = 'y'");
    match fireql.execute(&update_sql).await? {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        _ => panic!("expected affected"),
    }

    let select_sql = format!("SELECT u.status FROM {collection} u WHERE u.status = 'x'");
    match fireql.execute(&select_sql).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            match rows[0].data.get("status") {
                Some(FireqlValue::String(status)) => assert_eq!(status, "x"),
                other => panic!("expected updated status, got {other:?}"),
            }
            assert!(!rows[0].data.contains_key("u"));
        }
        _ => panic!("expected rows"),
    }

    let delete_sql = format!("DELETE FROM {collection} c WHERE c.status = 'x'");
    match fireql.execute(&delete_sql).await? {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        _ => panic!("expected affected"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_update_order_by_limit() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_update_limit_{}", unique_suffix());

    for (doc_id, priority) in [
        ("d01", 1),
        ("d02", 2),
        ("d03", 3),
        ("d04", 4),
        ("d05", 5),
        ("d06", 6),
        ("d07", 7),
        ("d08", 8),
    ] {
        create_test_doc(
            &db,
            &collection,
            doc_id,
            &json!({"status": "pending", "priority": priority}),
        )
        .await?;
    }

    let update_sql = format!(
        "UPDATE {collection} SET status = 'done' \
         WHERE status = 'pending' ORDER BY priority DESC LIMIT 5"
    );
    let output = fireql.execute(&update_sql).await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 5),
        other => panic!("expected affected, got {other:?}"),
    }

    let done_sql =
        format!("SELECT priority FROM {collection} WHERE status = 'done' ORDER BY priority DESC");
    let output = fireql.execute(&done_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 5);
            let priorities: Vec<i64> = rows
                .iter()
                .map(|row| match row.data.get("priority") {
                    Some(FireqlValue::Integer(p)) => *p,
                    other => panic!("expected integer priority, got {other:?}"),
                })
                .collect();
            assert_eq!(priorities, vec![8, 7, 6, 5, 4]);
        }
        other => panic!("expected rows, got {other:?}"),
    }

    let pending_sql =
        format!("SELECT priority FROM {collection} WHERE status = 'pending' ORDER BY priority ASC");
    let output = fireql.execute(&pending_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 3);
            let priorities: Vec<i64> = rows
                .iter()
                .map(|row| match row.data.get("priority") {
                    Some(FireqlValue::Integer(p)) => *p,
                    other => panic!("expected integer priority, got {other:?}"),
                })
                .collect();
            assert_eq!(priorities, vec![1, 2, 3]);
        }
        other => panic!("expected rows, got {other:?}"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_insert_select_auto_id_copy() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let source = format!("fireql_insert_source_{suffix}");
    let dest = format!("fireql_insert_dest_{suffix}");

    create_test_doc(
        &db,
        &source,
        "u1",
        &json!({"name": "Alice", "disabled": true, "score": 10}),
    )
    .await?;
    create_test_doc(
        &db,
        &source,
        "u2",
        &json!({"name": "Bob", "disabled": false, "score": 20}),
    )
    .await?;

    let output = fireql
        .execute(&format!(
            "INSERT INTO {dest} SELECT * FROM {source} WHERE disabled = true"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        other => panic!("expected affected, got {other:?}"),
    }

    let output = fireql
        .execute(&format!("SELECT * FROM {dest} WHERE disabled = true"))
        .await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_ne!(rows[0].id, "u1");
            match rows[0].data.get("name") {
                Some(FireqlValue::String(name)) => assert_eq!(name, "Alice"),
                other => panic!("expected copied name, got {other:?}"),
            }
            match rows[0].data.get("score") {
                Some(FireqlValue::Integer(score)) => assert_eq!(*score, 10),
                other => panic!("expected copied score, got {other:?}"),
            }
        }
        other => panic!("expected rows, got {other:?}"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_insert_select_preserves_id_when_name_column_is_used(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let source = format!("fireql_insert_named_source_{suffix}");
    let dest = format!("fireql_insert_named_dest_{suffix}");

    create_test_doc(
        &db,
        &source,
        "preserved_id",
        &json!({"name": "Alice", "disabled": true}),
    )
    .await?;

    let output = fireql
        .execute(&format!(
            "INSERT INTO {dest} (__name__, name) \
             SELECT __name__, name FROM {source} WHERE disabled = true"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        other => panic!("expected affected, got {other:?}"),
    }

    let output = fireql
        .execute(&format!("SELECT * FROM {dest} WHERE name = 'Alice'"))
        .await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, "preserved_id");
            assert_eq!(rows[0].path, format!("{dest}/preserved_id"));
        }
        other => panic!("expected rows, got {other:?}"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_update_writes_dotted_field_as_nested_path(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_update_nested_{}", unique_suffix());
    create_test_doc(
        &db,
        &collection,
        "u1",
        &json!({"key": 1, "profile": {"age": 20, "name": "Alice"}}),
    )
    .await?;

    let output = fireql
        .execute(&format!(
            "UPDATE {collection} SET profile.age = 30 WHERE key = 1"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        other => panic!("expected affected, got {other:?}"),
    }

    let doc: serde_json::Value = db
        .fluent()
        .select()
        .by_id_in(&collection)
        .obj()
        .one("u1")
        .await?
        .expect("document exists");
    assert_eq!(doc["profile"], json!({"age": 30, "name": "Alice"}));

    Ok(())
}

#[tokio::test]
async fn emulator_insert_select_resolves_and_writes_nested_fields(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let source = format!("fireql_insert_nested_source_{suffix}");
    let dest = format!("fireql_insert_nested_dest_{suffix}");

    create_test_doc(
        &db,
        &source,
        "u1",
        &json!({"profile": {"age": 30, "name": "Alice"}, "disabled": true}),
    )
    .await?;

    let output = fireql
        .execute(&format!(
            "INSERT INTO {dest} (__name__, archive.age, archive.name) \
             SELECT __name__, profile.age, profile.name FROM {source} WHERE disabled = true"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        other => panic!("expected affected, got {other:?}"),
    }

    let doc: serde_json::Value = db
        .fluent()
        .select()
        .by_id_in(&dest)
        .obj()
        .one("u1")
        .await?
        .expect("document exists");
    assert_eq!(doc["archive"], json!({"age": 30, "name": "Alice"}));

    Ok(())
}

#[tokio::test]
async fn emulator_insert_select_empty_source_reports_zero() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let source = format!("fireql_insert_empty_source_{suffix}");
    let dest = format!("fireql_insert_empty_dest_{suffix}");

    create_test_doc(&db, &source, "u1", &json!({"disabled": false})).await?;

    let output = fireql
        .execute(&format!(
            "INSERT INTO {dest} SELECT * FROM {source} WHERE disabled = true"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 0),
        other => panic!("expected affected, got {other:?}"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_collection_group_select() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let parent_collection = format!("fireql_parents_{}", unique_suffix());
    let parent_id = "parent1";
    create_test_doc(&db, &parent_collection, parent_id, &json!({"name": "p"})).await?;

    let parent_path = format!(
        "{}/{}/{}",
        db.get_documents_path(),
        parent_collection,
        parent_id
    );
    let post_title = format!("hello-{}", unique_suffix());

    create_test_doc_at(
        &db,
        &parent_path,
        "posts",
        "post1",
        &json!({"title": &post_title, "likes": 1}),
    )
    .await?;

    let select_sql =
        format!("SELECT * FROM collection_group('posts') WHERE title = '{post_title}' LIMIT 5");
    let output = fireql.execute(&select_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert!(rows[0].path.contains("/posts/"));
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_collection_subcollection_queries() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let parents_col = format!("fireql_scoped_parents_{}", unique_suffix());
    let users_col = format!("fireql_scoped_users_{}", unique_suffix());
    let title_a = format!("title-a-{}", unique_suffix());
    let title_b = format!("title-b-{}", unique_suffix());

    create_test_doc(&db, &users_col, "u1", &json!({"name": "JoinUser"})).await?;

    create_test_doc(&db, &parents_col, "a", &json!({"label": "A"})).await?;
    create_test_doc(&db, &parents_col, "b", &json!({"label": "B"})).await?;

    let parent_a = format!("{}/{}/{}", db.get_documents_path(), parents_col, "a");

    create_test_doc_at(
        &db,
        &parent_a,
        "posts",
        "p1",
        &json!({"title": &title_a, "n": 1, "user_id": "u1"}),
    )
    .await?;
    let parent_b = format!("{}/{}/{}", db.get_documents_path(), parents_col, "b");
    create_test_doc_at(
        &db,
        &parent_b,
        "posts",
        "p2",
        &json!({"title": &title_b, "n": 2, "user_id": "u1"}),
    )
    .await?;

    let rel_a_posts = format!("{parents_col}/a/posts");
    let scoped_sql =
        format!("SELECT title, n FROM collection('{rel_a_posts}') WHERE title = '{title_a}'");
    let output = fireql.execute(&scoped_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            match rows[0].data.get("title") {
                Some(FireqlValue::String(s)) => assert_eq!(s, &title_a),
                other => panic!("expected string title, got {other:?}"),
            }
        }
        _ => panic!("expected rows"),
    }

    let join_sql = format!(
        "SELECT p.title, u.name FROM collection('{rel_a_posts}') p \
         INNER JOIN {users_col} u ON u.__name__ = p.user_id WHERE p.title = '{title_a}'"
    );
    let output = fireql.execute(&join_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            match rows[0].data.get("u.name") {
                Some(FireqlValue::String(s)) => assert_eq!(s, "JoinUser"),
                other => panic!("expected u.name, got {other:?}"),
            }
        }
        _ => panic!("expected rows"),
    }

    let group_sql = format!(
        "SELECT title FROM collection_group('posts') WHERE title IN ('{title_a}', '{title_b}') ORDER BY title"
    );
    let output = fireql.execute(&group_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 2);
        }
        _ => panic!("expected rows"),
    }

    let update_sql =
        format!("UPDATE collection('{rel_a_posts}') SET n = 99 WHERE title = '{title_a}'");
    let output = fireql.execute(&update_sql).await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        _ => panic!("expected affected"),
    }

    let check_b_sql =
        format!("SELECT n FROM collection('{parents_col}/b/posts') WHERE title = '{title_b}'");
    let output = fireql.execute(&check_b_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            match rows[0].data.get("n") {
                Some(FireqlValue::Integer(i)) => assert_eq!(*i, 2),
                other => panic!("expected integer n, got {other:?}"),
            }
        }
        _ => panic!("expected rows"),
    }

    let delete_sql = format!("DELETE FROM collection('{rel_a_posts}') WHERE title = '{title_a}'");
    let output = fireql.execute(&delete_sql).await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, 1),
        _ => panic!("expected affected"),
    }

    let verify_sql = format!("SELECT * FROM collection('{rel_a_posts}') WHERE title = '{title_a}'");
    let output = fireql.execute(&verify_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => assert_eq!(rows.len(), 0),
        _ => panic!("expected rows"),
    }

    let verify_b_sql =
        format!("SELECT title FROM collection('{parents_col}/b/posts') WHERE title = '{title_b}'");
    let output = fireql.execute(&verify_b_sql).await?;
    match output {
        FireqlOutput::Rows(rows) => assert_eq!(rows.len(), 1),
        _ => panic!("expected rows"),
    }

    Ok(())
}

/// Covers `executor` JOIN when `join.right_field == "__name__"` and the right-hand
/// `collection(...)` has `parent_path` (subcollection): `doc_path` must include
/// `{documents_path}/{parent_path}/{collection_id}`.
#[tokio::test]
async fn emulator_inner_join_subcollection_right_document_name(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let parents_col = format!("fireql_namejoin_parents_{}", unique_suffix());
    let users_col = format!("fireql_namejoin_users_{}", unique_suffix());
    let post_title = format!("namejoin-{}", unique_suffix());

    create_test_doc(&db, &parents_col, "a", &json!({})).await?;

    let parent_a = format!("{}/{}/{}", db.get_documents_path(), parents_col, "a");
    create_test_doc_at(
        &db,
        &parent_a,
        "posts",
        "doc_for_name",
        &json!({"title": &post_title}),
    )
    .await?;

    create_test_doc(
        &db,
        &users_col,
        "u1",
        &json!({"name": "NameJoinUser", "post_ref": "doc_for_name"}),
    )
    .await?;

    let rel_posts = format!("{parents_col}/a/posts");
    let sql = format!(
        "SELECT p.title, u.name FROM {users_col} u \
         INNER JOIN collection('{rel_posts}') p ON u.post_ref = p.__name__ \
         WHERE u.name = 'NameJoinUser'"
    );
    let output = fireql.execute(&sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            match rows[0].data.get("p.title") {
                Some(FireqlValue::String(s)) => assert_eq!(s, &post_title),
                other => panic!("expected p.title, got {other:?}"),
            }
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_inner_join() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_join_users_{suffix}");
    let orders_col = format!("fireql_join_orders_{suffix}");

    create_test_doc(&db, &users_col, "u1", &json!({"name": "Alice"})).await?;
    create_test_doc(&db, &users_col, "u2", &json!({"name": "Bob"})).await?;

    create_test_doc(
        &db,
        &orders_col,
        "o1",
        &json!({"user_id": "u1", "amount": 100}),
    )
    .await?;
    create_test_doc(
        &db,
        &orders_col,
        "o2",
        &json!({"user_id": "u1", "amount": 200}),
    )
    .await?;
    create_test_doc(
        &db,
        &orders_col,
        "o3",
        &json!({"user_id": "u2", "amount": 50}),
    )
    .await?;

    let sql =
        format!("SELECT * FROM {users_col} u INNER JOIN {orders_col} o ON u.__name__ = o.user_id");
    let output = fireql.execute(&sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 3);
            for row in &rows {
                assert!(row.data.contains_key("u.name"));
                assert!(row.data.contains_key("o.amount"));
            }
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_execute_stream_streams_select_rows() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_stream_users_{suffix}");

    create_test_doc(&db, &users_col, "u1", &json!({"name": "Alice", "age": 30})).await?;
    create_test_doc(&db, &users_col, "u2", &json!({"name": "Bob", "age": 40})).await?;

    // A plain SELECT streams rows as documents arrive.
    let select_sql = format!("SELECT * FROM {users_col} WHERE age >= 0 ORDER BY age");
    match fireql.execute_stream(&select_sql).await? {
        FireqlStream::Rows(rows) => {
            let docs: Vec<DocOutput> = rows.try_collect().await?;
            assert_eq!(docs.len(), 2);
            assert_eq!(docs[0].id, "u1");
            assert_eq!(docs[1].id, "u2");
            assert_eq!(
                docs[0].data.get("name"),
                Some(&FireqlValue::String("Alice".to_string()))
            );
        }
        _ => panic!("expected rows stream"),
    }

    // Aggregation results are returned as a single completed output.
    let agg_sql = format!("SELECT COUNT(*) AS total FROM {users_col}");
    match fireql.execute_stream(&agg_sql).await? {
        FireqlStream::Completed(FireqlOutput::Aggregation(map)) => {
            assert_eq!(map.get("total"), Some(&FireqlValue::Integer(2)));
        }
        _ => panic!("expected completed aggregation"),
    }

    // UPDATE statements are returned as a single completed output.
    let update_sql = format!("UPDATE {users_col} SET age = 99 WHERE age >= 0");
    match fireql.execute_stream(&update_sql).await? {
        FireqlStream::Completed(FireqlOutput::Affected { affected }) => {
            assert_eq!(affected, 2);
        }
        _ => panic!("expected completed affected"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_execute_stream_completes_joined_select() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_stream_join_users_{suffix}");
    let orders_col = format!("fireql_stream_join_orders_{suffix}");

    create_test_doc(&db, &users_col, "u1", &json!({"name": "Alice"})).await?;
    create_test_doc(
        &db,
        &orders_col,
        "o1",
        &json!({"user_id": "u1", "amount": 100}),
    )
    .await?;

    let sql =
        format!("SELECT * FROM {users_col} u INNER JOIN {orders_col} o ON u.__name__ = o.user_id");
    match fireql.execute_stream(&sql).await? {
        FireqlStream::Completed(FireqlOutput::Rows(rows)) => {
            assert_eq!(rows.len(), 1);
            assert!(rows[0].data.contains_key("u.name"));
            assert!(rows[0].data.contains_key("o.amount"));
        }
        _ => panic!("expected completed rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_left_join() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_ljoin_users_{suffix}");
    let orders_col = format!("fireql_ljoin_orders_{suffix}");

    create_test_doc(&db, &users_col, "u1", &json!({"name": "Alice"})).await?;
    create_test_doc(&db, &users_col, "u2", &json!({"name": "Bob"})).await?;
    create_test_doc(&db, &users_col, "u3", &json!({"name": "Charlie"})).await?;

    create_test_doc(
        &db,
        &orders_col,
        "o1",
        &json!({"user_id": "u1", "amount": 100}),
    )
    .await?;

    let sql =
        format!("SELECT * FROM {users_col} u LEFT JOIN {orders_col} o ON u.__name__ = o.user_id");
    let output = fireql.execute(&sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 3);
            let matched: Vec<_> = rows
                .iter()
                .filter(|r| r.data.contains_key("o.amount"))
                .collect();
            assert_eq!(matched.len(), 1);
            assert_eq!(matched[0].id, "u1");
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_join_on_document_name_skips_invalid_keys(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_badkey_users_{suffix}");
    let depts_col = format!("fireql_badkey_depts_{suffix}");

    create_test_doc(&db, &depts_col, "eng", &json!({"title": "Engineering"})).await?;
    create_test_doc(&db, &users_col, "u1", &json!({"dept_id": "eng"})).await?;
    create_test_doc(&db, &users_col, "u2", &json!({"dept_id": ""})).await?;
    create_test_doc(&db, &users_col, "u3", &json!({"dept_id": "a/b"})).await?;
    create_test_doc(&db, &users_col, "u4", &json!({"dept_id": 7})).await?;
    create_test_doc(&db, &users_col, "u5", &json!({"dept_id": true})).await?;

    let inner =
        format!("SELECT * FROM {users_col} u INNER JOIN {depts_col} d ON u.dept_id = d.__name__");
    match fireql.execute(&inner).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, "u1");
        }
        _ => panic!("expected rows"),
    }

    let left =
        format!("SELECT * FROM {users_col} u LEFT JOIN {depts_col} d ON u.dept_id = d.__name__");
    match fireql.execute(&left).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 5);
            let matched: Vec<_> = rows
                .iter()
                .filter(|r| r.data.contains_key("d.title"))
                .collect();
            assert_eq!(matched.len(), 1);
            assert_eq!(matched[0].id, "u1");
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_left_join_csv_keeps_columns_missing_from_first_row(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_ljoin_csv_users_{suffix}");
    let orders_col = format!("fireql_ljoin_csv_orders_{suffix}");

    create_test_doc(&db, &users_col, "u1", &json!({"name": "Alice"})).await?;
    create_test_doc(&db, &users_col, "u2", &json!({"name": "Bob"})).await?;
    create_test_doc(
        &db,
        &orders_col,
        "o1",
        &json!({"user_id": "u2", "amount": 100}),
    )
    .await?;

    let sql =
        format!("SELECT * FROM {users_col} u LEFT JOIN {orders_col} o ON u.__name__ = o.user_id");
    let output = fireql.execute(&sql).await?;
    let FireqlOutput::Rows(rows) = &output else {
        panic!("expected rows");
    };
    assert_eq!(rows[0].id, "u1");
    assert!(!rows[0].data.contains_key("o.amount"));

    let mut buf = Vec::new();
    write_csv_rows(rows, &mut buf)?;
    let written = String::from_utf8(buf)?;
    assert_eq!(written, Format::Csv.format(&output, false)?);

    let mut rdr = csv::Reader::from_reader(written.as_bytes());
    let header = rdr.headers()?.clone();
    let amount_col = header
        .iter()
        .position(|h| h == "data.o.amount")
        .expect("data.o.amount column");
    let records: Vec<csv::StringRecord> = rdr.records().collect::<Result<_, _>>()?;
    assert_eq!(records.len(), 2);
    assert_eq!(&records[0][amount_col], "");
    assert_eq!(&records[1][amount_col], "100");

    Ok(())
}

#[tokio::test]
async fn emulator_chained_join_on_prior_right_document_name(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_cjoin_users_{suffix}");
    let orders_col = format!("fireql_cjoin_orders_{suffix}");
    let items_col = format!("fireql_cjoin_items_{suffix}");

    create_test_doc(&db, &users_col, "u1", &json!({"name": "Alice"})).await?;
    create_test_doc(&db, &users_col, "u2", &json!({"name": "Bob"})).await?;

    create_test_doc(
        &db,
        &orders_col,
        "o1",
        &json!({"user_id": "u1", "amount": 100}),
    )
    .await?;
    create_test_doc(
        &db,
        &orders_col,
        "o2",
        &json!({"user_id": "u2", "amount": 50}),
    )
    .await?;

    create_test_doc(
        &db,
        &items_col,
        "i1",
        &json!({"order_id": "o1", "item_name": "Keyboard"}),
    )
    .await?;
    create_test_doc(
        &db,
        &items_col,
        "i2",
        &json!({"order_id": "o1", "item_name": "Mouse"}),
    )
    .await?;
    create_test_doc(
        &db,
        &items_col,
        "i3",
        &json!({"order_id": "o2", "item_name": "Monitor"}),
    )
    .await?;

    // 2 つ目の JOIN の ON 句で先行する右側テーブル (o) の `__name__` を左辺に
    // 記述しても、結合キーとして解決できることを検証する。
    let sql = format!(
        "SELECT * FROM {users_col} u \
         INNER JOIN {orders_col} o ON u.__name__ = o.user_id \
         INNER JOIN {items_col} i ON i.order_id = o.__name__"
    );
    let output = fireql.execute(&sql).await?;
    match output {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 3);
            let mut item_names: Vec<&str> = rows
                .iter()
                .map(|row| match row.data.get("i.item_name") {
                    Some(FireqlValue::String(s)) => s.as_str(),
                    other => panic!("expected i.item_name, got {other:?}"),
                })
                .collect();
            item_names.sort_unstable();
            assert_eq!(item_names, vec!["Keyboard", "Monitor", "Mouse"]);
            // 先行する右側テーブルのドキュメント ID も参照できる。
            for row in &rows {
                match (row.data.get("o.__name__"), row.data.get("i.order_id")) {
                    (Some(FireqlValue::String(name)), Some(FireqlValue::String(order_id))) => {
                        assert_eq!(name, order_id)
                    }
                    other => panic!("expected o.__name__ / i.order_id, got {other:?}"),
                }
            }
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_join_with_more_keys_than_one_in_chunk() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let users_col = format!("fireql_mjoin_users_{suffix}");
    let orders_col = format!("fireql_mjoin_orders_{suffix}");

    // 70 keys span three 30-value IN chunks on the right side.
    let user_count = 70;
    for i in 0..user_count {
        let user_id = format!("u{i:02}");
        create_test_doc(
            &db,
            &users_col,
            &user_id,
            &json!({"name": format!("user{i}")}),
        )
        .await?;
        create_test_doc(
            &db,
            &orders_col,
            &format!("o{i:02}"),
            &json!({"user_id": user_id, "amount": i, "unit-price": i, "note": "x"}),
        )
        .await?;
    }

    let sql = format!(
        "SELECT u.name, o.amount, o.`unit-price` FROM {users_col} u \
         INNER JOIN {orders_col} o ON u.__name__ = o.user_id"
    );
    match fireql.execute(&sql).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), user_count);
            let mut amounts: Vec<i64> = rows
                .iter()
                .map(|row| {
                    assert_eq!(row.data.len(), 3, "unexpected fields: {:?}", row.data);
                    assert_eq!(row.data.get("o.unit-price"), row.data.get("o.amount"));
                    match (row.data.get("u.name"), row.data.get("o.amount")) {
                        (Some(FireqlValue::String(name)), Some(FireqlValue::Integer(amount))) => {
                            assert_eq!(name, &format!("user{amount}"));
                            *amount
                        }
                        other => panic!("expected u.name / o.amount, got {other:?}"),
                    }
                })
                .collect();
            amounts.sort_unstable();
            assert_eq!(amounts, (0..user_count as i64).collect::<Vec<_>>());
        }
        _ => panic!("expected rows"),
    }

    let sql =
        format!("SELECT * FROM {users_col} u INNER JOIN {orders_col} o ON u.__name__ = o.user_id");
    match fireql.execute(&sql).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), user_count);
            assert!(rows.iter().all(|row| row.data.contains_key("o.note")));
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_or_independent_in_filters() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_or_in_{}", unique_suffix());
    for (id, status, role) in [
        ("a1", "a", "z"),
        ("b1", "b", "z"),
        ("x1", "c", "x"),
        ("y1", "c", "y"),
        ("none", "c", "z"),
    ] {
        create_test_doc(
            &db,
            &collection,
            id,
            &json!({ "status": status, "role": role }),
        )
        .await?;
    }

    let sql = format!("SELECT * FROM {collection} WHERE status IN ('a','b') OR role IN ('x','y')");
    let output = fireql.execute(&sql).await?;
    match output {
        FireqlOutput::Rows(mut rows) => {
            rows.sort_by(|a, b| a.id.cmp(&b.id));
            let ids: Vec<_> = rows.iter().map(|r| r.id.as_str()).collect();
            assert_eq!(ids, vec!["a1", "b1", "x1", "y1"]);
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_or_in_and_array_contains_any() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_or_mixed_{}", unique_suffix());
    for (id, status, tags) in [
        ("by_status", "a", json!(["python"])),
        ("by_tags", "z", json!(["sql", "cli"])),
        ("neither", "z", json!(["python"])),
    ] {
        create_test_doc(
            &db,
            &collection,
            id,
            &json!({ "status": status, "tags": tags }),
        )
        .await?;
    }

    // Independent disjunction filters across OR branches: IN on one side,
    // array-contains-any on the other.
    let sql = format!(
        "SELECT * FROM {collection} WHERE status IN ('a','b') OR array_contains_any(tags, ['sql','cli'])"
    );
    let output = fireql.execute(&sql).await?;
    match output {
        FireqlOutput::Rows(mut rows) => {
            rows.sort_by(|a, b| a.id.cmp(&b.id));
            let ids: Vec<_> = rows.iter().map(|r| r.id.as_str()).collect();
            assert_eq!(ids, vec!["by_status", "by_tags"]);
        }
        _ => panic!("expected rows"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_filters_beyond_legacy_limits() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_filter_limits_{}", unique_suffix());
    for (id, a, b, c) in [("hit", 2, 1, 9), ("low_a", 0, 1, 9), ("miss", 2, 7, 7)] {
        create_test_doc(&db, &collection, id, &json!({ "a": a, "b": b, "c": c })).await?;
    }

    for condition in [
        "a > 1 AND (b IN (1) OR c IN (2))",
        "a IN (1, 2) AND b IN (1, 3)",
        "a > 1 AND b < 2",
        "a > 1 AND b < 2 ORDER BY b",
    ] {
        let sql = format!("SELECT * FROM {collection} WHERE {condition}");
        match fireql.execute(&sql).await? {
            FireqlOutput::Rows(rows) => {
                let ids: Vec<_> = rows.iter().map(|r| r.id.as_str()).collect();
                assert_eq!(ids, vec!["hit"], "{condition}");
            }
            _ => panic!("expected rows"),
        }
    }

    Ok(())
}

#[tokio::test]
async fn emulator_or_with_not_in_is_rejected_by_firestore() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_or_notin_{}", unique_suffix());
    create_test_doc(
        &db,
        &collection,
        "d1",
        &json!({ "status": "a", "role": "x" }),
    )
    .await?;

    // fireql leaves filter limits to Firestore, which rejects NOT_IN combined
    // with OR. Surface that as a Firestore error.
    let sql =
        format!("SELECT * FROM {collection} WHERE status NOT IN ('gone') OR role IN ('x','y')");
    let err = fireql
        .execute(&sql)
        .await
        .expect_err("NOT IN combined with OR must fail at Firestore");
    assert!(
        matches!(err, FireqlError::Firestore(_)),
        "expected Firestore error, got {err}"
    );
    assert!(
        err.to_string().contains("NOT_IN") || err.to_string().to_ascii_lowercase().contains("or"),
        "unexpected error message: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn emulator_rejects_too_many_disjunctions() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_dnf_reject_{}", unique_suffix());
    // 6 x 6 = 36 disjunctions in DNF, over Firestore's limit of 30.
    let sql = format!("SELECT * FROM {collection} WHERE a IN (1,2,3,4,5,6) AND b IN (1,2,3,4,5,6)");
    let err = fireql
        .execute(&sql)
        .await
        .expect_err("more than 30 disjunctions must be rejected by Firestore");
    assert!(
        matches!(err, FireqlError::Firestore(_)),
        "expected Firestore error, got {err}"
    );

    Ok(())
}

#[tokio::test]
async fn emulator_aggregation_count_sum_avg() -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_agg_{}", unique_suffix());
    create_test_doc(
        &db,
        &collection,
        "d1",
        &json!({"score": 10, "active": true}),
    )
    .await?;
    create_test_doc(
        &db,
        &collection,
        "d2",
        &json!({"score": 20, "active": true}),
    )
    .await?;
    create_test_doc(
        &db,
        &collection,
        "d3",
        &json!({"score": 30, "active": false}),
    )
    .await?;

    let count_sql = format!("SELECT COUNT(*) AS total FROM {collection}");
    let output = fireql.execute(&count_sql).await?;
    match output {
        FireqlOutput::Aggregation(data) => {
            assert_eq!(data.get("total"), Some(&FireqlValue::Integer(3)));
        }
        other => panic!("expected aggregation output, got {other:?}"),
    }

    let filter_agg_sql = format!(
        "SELECT COUNT(*) AS cnt, SUM(score) AS total_score, AVG(score) AS avg_score FROM {collection} WHERE active = true"
    );
    let output = fireql.execute(&filter_agg_sql).await?;
    match output {
        FireqlOutput::Aggregation(data) => {
            assert_eq!(data.get("cnt"), Some(&FireqlValue::Integer(2)));
            assert_eq!(data.get("total_score"), Some(&FireqlValue::Integer(30)));
            assert_eq!(data.get("avg_score"), Some(&FireqlValue::Double(15.0)));
        }
        other => panic!("expected aggregation output, got {other:?}"),
    }

    Ok(())
}

const MULTI_BATCH_DOCS: usize = 600;

async fn seed_docs(
    db: &firestore::FirestoreDb,
    collection: &str,
    count: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let writer = db.create_simple_batch_writer().await?;
    for start in (0..count).step_by(500) {
        let mut batch = writer.new_batch();
        for i in start..count.min(start + 500) {
            db.fluent()
                .update()
                .in_col(collection)
                .document_id(format!("d{i:04}"))
                .object(&json!({"n": i, "active": true}))
                .add_to_batch(&mut batch)?;
        }
        batch.write().await?;
    }
    Ok(())
}

async fn count_rows(
    fireql: &fireql::Fireql,
    sql: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    match fireql.execute(sql).await? {
        FireqlOutput::Rows(rows) => Ok(rows.len()),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[tokio::test]
async fn emulator_update_and_delete_span_multiple_batches() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let collection = format!("fireql_multi_batch_{}", unique_suffix());
    seed_docs(&db, &collection, MULTI_BATCH_DOCS).await?;

    let output = fireql
        .execute(&format!(
            "UPDATE {collection} SET active = false WHERE active = true"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, MULTI_BATCH_DOCS as u64),
        other => panic!("expected affected, got {other:?}"),
    }
    assert_eq!(
        count_rows(
            &fireql,
            &format!("SELECT * FROM {collection} WHERE active = false")
        )
        .await?,
        MULTI_BATCH_DOCS
    );

    let output = fireql
        .execute(&format!("DELETE FROM {collection} WHERE active = false"))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, MULTI_BATCH_DOCS as u64),
        other => panic!("expected affected, got {other:?}"),
    }
    assert_eq!(
        count_rows(&fireql, &format!("SELECT * FROM {collection}")).await?,
        0
    );

    Ok(())
}

#[tokio::test]
async fn emulator_insert_select_spans_multiple_batches_and_reports_structured_partial_failure(
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let db = open_db(&project_id).await?;
    let fireql = open_fireql(&project_id).await?;

    let suffix = unique_suffix();
    let source = format!("fireql_multi_insert_source_{suffix}");
    let copy = format!("fireql_multi_insert_copy_{suffix}");
    let named = format!("fireql_multi_insert_named_{suffix}");
    seed_docs(&db, &source, MULTI_BATCH_DOCS).await?;

    let output = fireql
        .execute(&format!(
            "INSERT INTO {copy} SELECT * FROM {source} WHERE active = true"
        ))
        .await?;
    match output {
        FireqlOutput::Affected { affected } => assert_eq!(affected, MULTI_BATCH_DOCS as u64),
        other => panic!("expected affected, got {other:?}"),
    }
    assert_eq!(
        count_rows(&fireql, &format!("SELECT * FROM {copy}")).await?,
        MULTI_BATCH_DOCS
    );

    create_test_doc(&db, &named, "d0042", &json!({"n": -1})).await?;
    let err = fireql
        .execute(&format!(
            "INSERT INTO {named} (__name__, n) SELECT __name__, n FROM {source} WHERE active = true"
        ))
        .await
        .expect_err("colliding id must surface as a partial failure");
    match err {
        FireqlError::PartialFailure {
            affected,
            failed,
            first_error,
        } => {
            assert_eq!(affected, MULTI_BATCH_DOCS as u64 - 1);
            assert_eq!(failed, 1);
            match *first_error {
                FireqlError::Write { document, .. } => {
                    assert!(document.ends_with(&format!("{named}/d0042")), "{document}");
                }
                other => panic!("expected write error, got {other:?}"),
            }
        }
        other => panic!("expected partial failure, got {other:?}"),
    }

    Ok(())
}

#[tokio::test]
async fn emulator_with_database_id_targets_named_database() -> Result<(), Box<dyn std::error::Error>>
{
    let Some(project_id) = emulator_project_id() else {
        return Ok(());
    };
    let database_id = "fireql-secondary";
    let secondary_db = firestore::FirestoreDb::with_options(
        firestore::FirestoreDbOptions::new(project_id.clone()).with_database_id(database_id.into()),
    )
    .await?;
    let secondary =
        fireql::Fireql::new(fireql::FireqlConfig::new(&project_id).with_database_id(database_id))
            .await?;
    let default = open_fireql(&project_id).await?;

    let collection = format!("fireql_database_id_{}", unique_suffix());
    create_test_doc(&secondary_db, &collection, "d1", &json!({"n": 1})).await?;

    let sql = format!("SELECT * FROM {collection}");
    match secondary.execute(&sql).await? {
        FireqlOutput::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, "d1");
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match default.execute(&sql).await? {
        FireqlOutput::Rows(rows) => assert!(rows.is_empty()),
        other => panic!("expected rows, got {other:?}"),
    }

    Ok(())
}
