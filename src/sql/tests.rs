use super::*;

#[test]
fn parse_select_with_filter_order_limit() {
    let stmt = parse_sql("SELECT * FROM users WHERE age >= 18 ORDER BY age DESC LIMIT 10").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.collection.collection_id, "users");
            assert!(select.collection.parent_path.is_none());
            assert!(!select.collection.is_group);
            assert!(matches!(select.projection, SelectProjection::All));
            assert!(select.filter.is_some());
            assert_eq!(select.order_by.len(), 1);
            assert_eq!(select.limit, Some(10));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_collection_group_select() {
    let stmt =
        parse_sql("SELECT name FROM collection_group('profiles') WHERE active = true").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.collection.collection_id, "profiles");
            assert!(select.collection.parent_path.is_none());
            assert!(select.collection.is_group);
            assert!(matches!(select.projection, SelectProjection::Fields(_)));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn update_requires_where() {
    let err = parse_sql("UPDATE users SET status = 'active'").unwrap_err();
    assert!(matches!(err, FireqlError::MissingWhere));
}

#[test]
fn parse_update_with_order_by_and_limit() {
    let stmt = parse_sql("UPDATE users SET status = 'active' WHERE age >= 18 ORDER BY age LIMIT 5")
        .unwrap();
    match stmt {
        StatementAst::Update(update) => {
            assert_eq!(update.order_by.len(), 1);
            assert_eq!(update.order_by[0].field, "age");
            assert!(matches!(update.order_by[0].direction, OrderDirection::Asc));
            assert_eq!(update.limit, Some(5));
        }
        _ => panic!("expected update"),
    }
}

fn parse_select_limit(limit: &str) -> Result<Option<u32>> {
    match parse_sql(&format!("SELECT * FROM users LIMIT {limit}"))? {
        StatementAst::Select(select) => Ok(select.limit),
        _ => panic!("expected select"),
    }
}

#[test]
fn limit_accepts_values_within_i32_range() {
    assert_eq!(parse_select_limit("0").unwrap(), Some(0));
    assert_eq!(parse_select_limit("2147483647").unwrap(), Some(2147483647));
}

#[test]
fn limit_rejects_values_outside_i32_range_or_non_integers() {
    for limit in ["2147483648", "4294967295", "-1", "1.5", "'10'"] {
        let err = parse_select_limit(limit).unwrap_err();
        assert!(
            matches!(err, FireqlError::Unsupported(_)),
            "unexpected result for LIMIT {limit}: {err}"
        );
    }
}

fn parse_update_value(literal: &str) -> Result<SqlValue> {
    match parse_sql(&format!("UPDATE users SET n = {literal} WHERE id = 'a'"))? {
        StatementAst::Update(mut update) => Ok(update.assignments.remove(0).1),
        _ => panic!("expected update"),
    }
}

#[test]
fn integer_literals_at_i64_bounds_are_parsed_as_integers() {
    assert_eq!(
        parse_update_value("9223372036854775807").unwrap(),
        SqlValue::Literal(JsonValue::from(i64::MAX))
    );
    assert_eq!(
        parse_update_value("-9223372036854775808").unwrap(),
        SqlValue::Literal(JsonValue::from(i64::MIN))
    );
}

#[test]
fn integer_literals_beyond_i64_are_rejected() {
    for literal in ["9223372036854775808", "-9223372036854775809"] {
        let err = parse_update_value(literal).unwrap_err();
        assert!(
            matches!(err, FireqlError::Unsupported(_)),
            "unexpected result for {literal}: {err}"
        );
    }
}

#[test]
fn float_literals_are_parsed_as_floats() {
    for (literal, expected) in [
        ("1.5", 1.5),
        ("-2.5", -2.5),
        ("1e3", 1000.0),
        ("2.5E-1", 0.25),
    ] {
        assert_eq!(
            parse_update_value(literal).unwrap(),
            SqlValue::Literal(JsonValue::from(expected))
        );
    }
}

#[test]
fn delete_collection_group_requires_where() {
    let err = parse_sql("DELETE FROM collection_group('logs')").unwrap_err();
    assert!(matches!(err, FireqlError::MissingWhere));
}

#[test]
fn parse_delete_collection_group_with_where() {
    let stmt =
        parse_sql("DELETE FROM collection_group('logs') WHERE created_at < '2023-01-01'").unwrap();
    match stmt {
        StatementAst::Delete(delete) => {
            assert_eq!(delete.collection.collection_id, "logs");
            assert!(delete.collection.parent_path.is_none());
            assert!(delete.collection.is_group);
        }
        _ => panic!("expected delete"),
    }
}

#[test]
fn parse_collection_shorthand() {
    let stmt = parse_sql("SELECT * FROM collection('posts') WHERE draft = false").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.collection.collection_id, "posts");
            assert!(select.collection.parent_path.is_none());
            assert!(!select.collection.is_group);
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_collection_subcollection() {
    let stmt =
        parse_sql("SELECT * FROM collection('users/user1/posts') WHERE author = 'x'").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.collection.collection_id, "posts");
            assert_eq!(
                select.collection.parent_path.as_deref(),
                Some("users/user1")
            );
            assert!(!select.collection.is_group);
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_collection_bare_identifier() {
    let stmt = parse_sql("SELECT * FROM collection(posts) WHERE draft = false").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.collection.collection_id, "posts");
            assert!(select.collection.parent_path.is_none());
            assert!(!select.collection.is_group);
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn unsupported_query_error_is_concise_sql() {
    let err = parse_sql("SELECT * FROM users WHERE a BETWEEN 1 AND 5").unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("a BETWEEN 1 AND 5"), "got: {msg}");
    assert!(!msg.contains("Span"), "error leaks AST debug noise: {msg}");
    assert!(
        !msg.contains("Location"),
        "error leaks AST debug noise: {msg}"
    );
}

#[test]
fn parse_update_delete_collection_subcollection() {
    let u = parse_sql("UPDATE collection('users/user1/posts') SET ok = true WHERE n = 1").unwrap();
    match u {
        StatementAst::Update(up) => {
            assert_eq!(up.collection.collection_id, "posts");
            assert_eq!(up.collection.parent_path.as_deref(), Some("users/user1"));
        }
        _ => panic!("expected update"),
    }
    let d = parse_sql("DELETE FROM collection('users/user1/posts') WHERE n = 1").unwrap();
    match d {
        StatementAst::Delete(del) => {
            assert_eq!(del.collection.collection_id, "posts");
            assert_eq!(del.collection.parent_path.as_deref(), Some("users/user1"));
        }
        _ => panic!("expected delete"),
    }
}

#[test]
fn parse_insert_select_auto_id_copy() {
    let stmt =
        parse_sql("INSERT INTO archived_users SELECT * FROM users WHERE disabled = true").unwrap();

    match stmt {
        StatementAst::InsertSelect(insert) => {
            assert_eq!(insert.collection.collection_id, "archived_users");
            assert!(insert.columns.is_none());
            assert_eq!(insert.source.collection.collection_id, "users");
            assert!(matches!(insert.source.projection, SelectProjection::All));
            assert!(insert.source.filter.is_some());
        }
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn parse_insert_select_subcollections() {
    let stmt = parse_sql(
        "INSERT INTO collection('users/u1/archive') \
             SELECT * FROM collection('users/u1/posts') WHERE published = false",
    )
    .unwrap();

    match stmt {
        StatementAst::InsertSelect(insert) => {
            assert_eq!(insert.collection.collection_id, "archive");
            assert_eq!(insert.collection.parent_path.as_deref(), Some("users/u1"));
            assert_eq!(insert.source.collection.collection_id, "posts");
            assert_eq!(
                insert.source.collection.parent_path.as_deref(),
                Some("users/u1")
            );
        }
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn parse_insert_select_with_id_preservation_columns() {
    let stmt = parse_sql(
        "INSERT INTO archived_users (__name__, name, age) \
             SELECT __name__, name, age FROM users WHERE disabled = true",
    )
    .unwrap();

    match stmt {
        StatementAst::InsertSelect(insert) => {
            assert_eq!(
                insert.columns.as_ref().expect("columns"),
                &vec![
                    "__name__".to_string(),
                    "name".to_string(),
                    "age".to_string()
                ]
            );
            assert!(matches!(
                insert.source.projection,
                SelectProjection::Fields(_)
            ));
        }
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn parse_insert_select_allows_collection_named_collection_with_columns() {
    let stmt = parse_sql("INSERT INTO collection (name) SELECT name FROM users").unwrap();

    match stmt {
        StatementAst::InsertSelect(insert) => {
            assert_eq!(insert.collection.collection_id, "collection");
            assert_eq!(insert.columns.as_ref().expect("columns"), &vec!["name"]);
        }
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn insert_select_name_destination_requires_name_source() {
    let err = parse_sql("INSERT INTO archived_users (__name__, name) SELECT id, name FROM users")
        .unwrap_err();
    assert!(err.to_string().contains("__name__"));
}

#[test]
fn insert_select_name_destination_requires_positional_name_source() {
    let err =
        parse_sql("INSERT INTO archived_users (__name__, name) SELECT name, __name__ FROM users")
            .unwrap_err();
    assert!(err.to_string().contains("same SELECT field position"));
}

#[test]
fn insert_select_rejects_aggregation() {
    let err = parse_sql("INSERT INTO archived_users SELECT COUNT(*) FROM users").unwrap_err();
    assert!(err.to_string().contains("Aggregation is not supported"));
}

#[test]
fn insert_select_rejects_collection_group_source() {
    let err = parse_sql("INSERT INTO archived_users SELECT * FROM collection_group('users')")
        .unwrap_err();
    assert!(err.to_string().contains("collection_group"));
}

#[test]
fn parse_insert_select_collection_named_collection_without_space_before_columns() {
    let stmt = parse_sql("INSERT INTO collection(name) SELECT name FROM users").unwrap();

    match stmt {
        StatementAst::InsertSelect(insert) => {
            assert_eq!(insert.collection.collection_id, "collection");
            assert_eq!(insert.columns.as_ref().expect("columns"), &vec!["name"]);
        }
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn parse_insert_select_collection_named_collection_with_quoted_column() {
    let stmt = parse_sql("INSERT INTO collection(\"name\") SELECT name FROM users").unwrap();

    match stmt {
        StatementAst::InsertSelect(insert) => {
            assert_eq!(insert.collection.collection_id, "collection");
            assert_eq!(insert.columns.as_ref().expect("columns"), &vec!["name"]);
        }
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn parse_join_collection_subcollection() {
    let sql =
        "SELECT * FROM collection('users/user1/posts') p INNER JOIN users u ON u.id = p.author_id";
    parse_sql(sql).unwrap();
}

#[test]
fn collection_path_rejects_invalid() {
    for bad in [
        "",
        "/users/u1/posts",
        "users/u1/posts/",
        "users//u1/posts",
        "users/u1",
    ] {
        let err = parse_sql(&format!("SELECT * FROM collection('{bad}') WHERE x = 1")).unwrap_err();
        assert!(
            err.to_string()
                .contains("expected a relative collection path"),
            "unexpected err for {bad:?}: {err}"
        );
    }
}

#[test]
fn parse_array_contains() {
    let stmt = parse_sql("SELECT * FROM users WHERE array_contains(tags, 'a')").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let filter = select.filter.expect("filter");
            match filter {
                FilterExpr::ArrayContains { field, value } => {
                    assert_eq!(field, "tags");
                    assert_eq!(value, SqlValue::Literal(JsonValue::from("a")));
                }
                _ => panic!("expected array_contains filter"),
            }
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_array_contains_any() {
    let stmt = parse_sql("SELECT * FROM users WHERE array_contains_any(tags, ['a','b'])").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let filter = select.filter.expect("filter");
            match filter {
                FilterExpr::ArrayContainsAny { field, values } => {
                    assert_eq!(field, "tags");
                    assert_eq!(values.len(), 2);
                }
                _ => panic!("expected array_contains_any filter"),
            }
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_ref_value() {
    let stmt = parse_sql("SELECT * FROM users WHERE owner = ref('users/user1')").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let filter = select.filter.expect("filter");
            match filter {
                FilterExpr::Compare { value, .. } => {
                    assert_eq!(value, SqlValue::Reference("users/user1".to_string()));
                }
                _ => panic!("expected compare filter"),
            }
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_timestamp_value() {
    let stmt =
        parse_sql("SELECT * FROM users WHERE created_at >= timestamp('2024-01-01T00:00:00Z')")
            .unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let filter = select.filter.expect("filter");
            match filter {
                FilterExpr::Compare { value, .. } => {
                    let expected = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
                        .unwrap()
                        .with_timezone(&chrono::Utc);
                    assert_eq!(value, SqlValue::Timestamp(expected));
                }
                _ => panic!("expected compare filter"),
            }
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_current_timestamp_value() {
    let stmt = parse_sql("SELECT * FROM users WHERE created_at >= CURRENT_TIMESTAMP").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let filter = select.filter.expect("filter");
            match filter {
                FilterExpr::Compare { value, .. } => {
                    assert_eq!(value, SqlValue::CurrentTimestamp);
                }
                _ => panic!("expected compare filter"),
            }
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_update_with_current_timestamp_assignment() {
    let stmt = parse_sql("UPDATE users SET updated_at = CURRENT_TIMESTAMP WHERE status = 'active'")
        .unwrap();
    match stmt {
        StatementAst::Update(update) => {
            assert_eq!(update.assignments.len(), 1);
            let (field, value) = &update.assignments[0];
            assert_eq!(field, "updated_at");
            assert_eq!(value, &SqlValue::CurrentTimestamp);
        }
        _ => panic!("expected update"),
    }
}

#[test]
fn parse_count_aggregate() {
    let stmt = parse_sql("SELECT COUNT(*) FROM users").unwrap();
    match stmt {
        StatementAst::Select(select) => match select.projection {
            SelectProjection::Aggregations(aggs) => {
                assert_eq!(aggs.len(), 1);
                assert!(matches!(aggs[0].func, Aggregation::Count));
                assert_eq!(aggs[0].alias, "count");
            }
            _ => panic!("expected aggregation"),
        },
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_count_field_is_count_star() {
    let stmt = parse_sql("SELECT COUNT(age) FROM users").unwrap();
    match stmt {
        StatementAst::Select(select) => match select.projection {
            SelectProjection::Aggregations(aggs) => {
                assert_eq!(aggs.len(), 1);
                assert!(matches!(aggs[0].func, Aggregation::Count));
                assert_eq!(aggs[0].alias, "count");
            }
            _ => panic!("expected aggregation"),
        },
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_sum_aggregate_with_alias() {
    let stmt = parse_sql("SELECT SUM(score) AS total FROM users").unwrap();
    match stmt {
        StatementAst::Select(select) => match select.projection {
            SelectProjection::Aggregations(aggs) => {
                assert_eq!(aggs.len(), 1);
                assert_eq!(aggs[0].func, Aggregation::Sum("score".to_string()));
                assert_eq!(aggs[0].alias, "total");
            }
            _ => panic!("expected aggregation"),
        },
        _ => panic!("expected select"),
    }
}

#[test]
fn aggregate_cannot_mix_fields() {
    let err = parse_sql("SELECT name, COUNT(*) FROM users").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn distinct_is_rejected() {
    let err = parse_sql("SELECT DISTINCT name FROM users").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn group_by_is_rejected() {
    let err = parse_sql("SELECT COUNT(*) FROM users GROUP BY team").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn having_is_rejected() {
    let err =
        parse_sql("SELECT COUNT(*) FROM users GROUP BY team HAVING COUNT(*) > 1").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn offset_is_rejected() {
    let err = parse_sql("SELECT * FROM users LIMIT 10 OFFSET 20").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn top_is_rejected() {
    let err = parse_sql("SELECT TOP 5 * FROM users").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn qualify_is_rejected() {
    let err = parse_sql("SELECT * FROM users QUALIFY ROW_NUMBER() OVER () = 1").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn prewhere_is_rejected() {
    let err = parse_sql("SELECT * FROM users PREWHERE active = true").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn cluster_by_is_rejected() {
    let err = parse_sql("SELECT * FROM users CLUSTER BY name").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn sort_by_is_rejected() {
    let err = parse_sql("SELECT * FROM users SORT BY name").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn window_clause_is_rejected() {
    let err = parse_sql("SELECT * FROM users WINDOW w AS (PARTITION BY team)").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn select_into_is_rejected() {
    let err = parse_sql("SELECT * INTO archived FROM users").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn tablesample_is_rejected() {
    let err = parse_sql("SELECT * FROM users TABLESAMPLE BERNOULLI (10)").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn parse_inner_join() {
    let sql = "SELECT * FROM users INNER JOIN orders ON users.id = orders.user_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.collection.collection_id, "users");
            let join = &select.joins;
            assert_eq!(join.len(), 1);
            assert_eq!(join[0].collection.collection_id, "orders");
            assert!(matches!(join[0].join_type, JoinType::Inner));
            assert_eq!(join[0].left_field, "id");
            assert_eq!(join[0].right_field, "user_id");
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_left_join() {
    let sql = "SELECT * FROM users LEFT JOIN orders ON users.id = orders.user_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert!(matches!(join[0].join_type, JoinType::Left));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_plain_join_as_inner() {
    let stmt = parse_sql("SELECT * FROM users u JOIN orders o ON u.id = o.user_id").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert!(matches!(join[0].join_type, JoinType::Inner));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn join_on_rejects_invalid_qualifiers() {
    for sql in [
        "SELECT * FROM users u INNER JOIN orders o ON o.a = o.b",
        "SELECT * FROM users u INNER JOIN orders o ON u.a = u.b",
        "SELECT * FROM users u INNER JOIN orders o ON x.id = o.uid",
        "SELECT * FROM users u INNER JOIN orders o ON u.id = x.uid",
        "SELECT * FROM users u INNER JOIN orders o ON u.id = orders.uid",
        "SELECT * FROM users u INNER JOIN orders o ON u.id = o.uid \
         INNER JOIN items i ON i.oid = x.id",
    ] {
        let err = parse_sql(sql).unwrap_err();
        assert!(matches!(err, FireqlError::Unsupported(_)), "{sql}");
    }
}

#[test]
fn join_rejects_duplicate_alias() {
    for sql in [
        "SELECT * FROM users u LEFT JOIN orders u ON u.id = u.uid",
        "SELECT * FROM users INNER JOIN users ON users.id = users.ref",
        "SELECT * FROM users u INNER JOIN orders o ON u.id = o.uid \
         INNER JOIN items o ON o.id = u.id",
    ] {
        let err = parse_sql(sql).unwrap_err();
        assert!(matches!(err, FireqlError::Unsupported(_)), "{sql}");
    }
}

#[test]
fn join_on_collection_group_document_name_is_rejected() {
    let err = parse_sql(
        "SELECT * FROM users u INNER JOIN collection_group('posts') p ON u.post_id = p.__name__",
    )
    .unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn join_on_collection_group_regular_field_is_accepted() {
    parse_sql(
        "SELECT * FROM users u INNER JOIN collection_group('posts') p ON u.__name__ = p.author_id",
    )
    .unwrap();
}

#[test]
fn parse_join_with_alias() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.id = o.user_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert_eq!(select.alias.as_deref(), Some("u"));
            let join = &select.joins;
            assert_eq!(join[0].left_alias.as_deref(), Some("u"));
            assert_eq!(join[0].right_alias.as_deref(), Some("o"));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_chained_join_reverses_right_table_on_left_side_of_on() {
    let sql = "SELECT * FROM users u \
               INNER JOIN orders o ON u.__name__ = o.user_id \
               INNER JOIN items i ON i.order_id = o.__name__";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert_eq!(join.len(), 2);
            // 2 つ目の JOIN: `i.order_id = o.__name__` は右側テーブル (i) が
            // 左辺にあるため、`o.__name__ = i.order_id` として解釈される。
            assert_eq!(join[1].collection.collection_id, "items");
            assert_eq!(join[1].left_field, "__name__");
            assert_eq!(join[1].left_alias.as_deref(), Some("o"));
            assert_eq!(join[1].right_field, "order_id");
            assert_eq!(join[1].right_alias.as_deref(), Some("i"));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_chained_join_keeps_preceding_table_on_left_side_of_on() {
    let sql = "SELECT * FROM users u \
               INNER JOIN orders o ON u.__name__ = o.user_id \
               INNER JOIN items i ON o.__name__ = i.order_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert_eq!(join.len(), 2);
            assert_eq!(join[1].collection.collection_id, "items");
            assert_eq!(join[1].left_field, "__name__");
            assert_eq!(join[1].left_alias.as_deref(), Some("o"));
            assert_eq!(join[1].right_field, "order_id");
            assert_eq!(join[1].right_alias.as_deref(), Some("i"));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_chained_join_without_alias_reverses_right_table_on_left_side_of_on() {
    let sql = "SELECT * FROM users \
               INNER JOIN orders ON users.id = orders.user_id \
               INNER JOIN items ON items.order_id = orders.id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert_eq!(join.len(), 2);
            // 2 つ目の JOIN: `items.order_id = orders.id` は右側テーブル
            // (items) が左辺にあるため、`orders.id = items.order_id` として
            // 解釈される。
            assert_eq!(join[1].collection.collection_id, "items");
            assert_eq!(join[1].left_field, "id");
            assert_eq!(join[1].left_alias.as_deref(), Some("orders"));
            assert_eq!(join[1].right_field, "order_id");
            assert_eq!(join[1].right_alias.as_deref(), Some("items"));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_chained_join_second_on_referencing_leading_table_is_reversed() {
    let sql = "SELECT * FROM users u \
               INNER JOIN orders o ON u.__name__ = o.user_id \
               INNER JOIN items i ON i.item_ref = u.dept_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert_eq!(join.len(), 2);
            // 2 つ目の JOIN: `i.item_ref = u.dept_id` は右側テーブル (i) が
            // 左辺にあるため、`u.dept_id = i.item_ref` として解釈される。
            assert_eq!(join[1].left_field, "dept_id");
            assert_eq!(join[1].left_alias.as_deref(), Some("u"));
            assert_eq!(join[1].right_field, "item_ref");
            assert_eq!(join[1].right_alias.as_deref(), Some("i"));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_join_rejects_unsupported_join_types() {
    let sql = "SELECT * FROM users RIGHT JOIN orders ON users.id = orders.user_id";
    let err = parse_sql(sql).unwrap_err();
    assert!(err
        .to_string()
        .contains("Only INNER JOIN and LEFT JOIN are supported"));
}

#[test]
fn parse_join_rejects_non_equality_on() {
    let sql = "SELECT * FROM users INNER JOIN orders ON users.id > orders.user_id";
    let err = parse_sql(sql).unwrap_err();
    assert!(err.to_string().contains("Only equality conditions"));
}

#[test]
fn parse_join_rejects_aggregation_with_join() {
    let sql = "SELECT COUNT(*) FROM users INNER JOIN orders ON users.id = orders.user_id";
    let err = parse_sql(sql).unwrap_err();
    assert!(err.to_string().contains("Aggregation"));
}

#[test]
fn parse_join_with_qualified_fields() {
    let sql = "SELECT u.name, o.amount FROM users u INNER JOIN orders o ON u.id = o.user_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => match &select.projection {
            SelectProjection::Fields(fields) => {
                assert_eq!(fields, &["u.name", "o.amount"]);
            }
            _ => panic!("expected fields projection"),
        },
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_join_with_where() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.id = o.user_id WHERE u.active = true";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert!(!select.joins.is_empty());
            assert!(select.filter.is_some());
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_join_with_order_by_and_limit() {
    let sql =
        "SELECT * FROM users u INNER JOIN orders o ON u.id = o.user_id ORDER BY u.name LIMIT 10";
    let err = parse_sql(sql).unwrap_err();
    assert!(err
        .to_string()
        .contains("ORDER BY is not supported with JOIN"));
}

#[test]
fn parse_join_rejects_order_by_with_join() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.id = o.user_id ORDER BY u.name";
    let err = parse_sql(sql).unwrap_err();
    assert!(err
        .to_string()
        .contains("ORDER BY is not supported with JOIN"));
}

#[test]
fn parse_join_rejects_limit_with_join() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.id = o.user_id LIMIT 10";
    let err = parse_sql(sql).unwrap_err();
    assert!(err.to_string().contains("LIMIT is not supported with JOIN"));
}

#[test]
fn join_where_referencing_right_alias_is_rejected() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id \
                   WHERE o.amount > 100";
    let err = parse_sql(sql).unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)), "got: {err:?}");
}

#[test]
fn join_where_referencing_left_alias_is_allowed() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id \
                   WHERE u.active = true";
    assert!(parse_sql(sql).is_ok());
}

#[test]
fn join_where_nested_field_is_allowed() {
    let sql = "SELECT * FROM users u INNER JOIN orders o ON u.__name__ = o.user_id \
                   WHERE profile.age > 18";
    assert!(parse_sql(sql).is_ok());
}

#[test]
fn parse_left_outer_join() {
    let sql = "SELECT * FROM users LEFT OUTER JOIN orders ON users.id = orders.user_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            let join = &select.joins;
            assert!(matches!(join[0].join_type, JoinType::Left));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_join_without_alias() {
    let sql = "SELECT * FROM users INNER JOIN orders ON users.id = orders.user_id";
    let stmt = parse_sql(sql).unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert!(select.alias.is_none());
            let join = &select.joins;
            assert_eq!(join[0].left_alias.as_deref(), Some("users"));
            assert_eq!(join[0].right_alias.as_deref(), Some("orders"));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_join_using_clause_rejected() {
    let sql = "SELECT * FROM users INNER JOIN orders USING (id)";
    let err = parse_sql(sql).unwrap_err();
    assert!(err
        .to_string()
        .contains("Only INNER JOIN and LEFT JOIN are supported"));
}

#[test]
fn select_wildcard_with_fields_is_all() {
    let stmt = parse_sql("SELECT *, name FROM users").unwrap();
    match stmt {
        StatementAst::Select(select) => {
            assert!(matches!(select.projection, SelectProjection::All));
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn delete_using_is_rejected() {
    let err = parse_sql("DELETE FROM users USING orders WHERE flag = true").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn delete_returning_is_rejected() {
    let err = parse_sql("DELETE FROM users WHERE flag = true RETURNING id").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn update_from_is_rejected() {
    let err = parse_sql("UPDATE users SET a = 1 FROM orders WHERE flag = true").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn update_returning_is_rejected() {
    let err = parse_sql("UPDATE users SET a = 1 WHERE flag = true RETURNING id").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn update_or_conflict_clause_is_rejected() {
    let err = parse_sql("UPDATE OR IGNORE users SET a = 1 WHERE flag = true").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn select_with_cte_is_rejected() {
    let err = parse_sql("WITH x AS (SELECT * FROM users) SELECT * FROM x").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn select_fetch_is_rejected() {
    let err = parse_sql("SELECT * FROM users FETCH FIRST 5 ROWS ONLY").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

#[test]
fn select_for_update_is_rejected() {
    let err = parse_sql("SELECT * FROM users FOR UPDATE").unwrap_err();
    assert!(matches!(err, FireqlError::Unsupported(_)));
}

fn assert_unsupported(sql: &str) {
    let err = parse_sql(sql).unwrap_err();
    assert!(
        matches!(err, FireqlError::Unsupported(_)),
        "{sql}: got {err:?}"
    );
}

#[test]
fn limit_by_is_rejected() {
    assert_unsupported("SELECT * FROM users LIMIT 5 BY team");
}

#[test]
fn order_by_nulls_first_is_rejected() {
    assert_unsupported("SELECT * FROM users ORDER BY age NULLS FIRST");
    assert_unsupported("SELECT * FROM users ORDER BY age DESC NULLS LAST");
}

#[test]
fn order_by_with_fill_is_rejected() {
    assert_unsupported("SELECT * FROM users ORDER BY age WITH FILL");
}

#[test]
fn order_by_interpolate_is_rejected() {
    assert_unsupported("SELECT * FROM users ORDER BY age WITH FILL INTERPOLATE (a AS a + 1)");
}

#[test]
fn wildcard_except_is_rejected() {
    assert_unsupported("SELECT * EXCEPT (age) FROM users");
}

#[test]
fn wildcard_replace_is_rejected() {
    assert_unsupported("SELECT * REPLACE (age AS years) FROM users");
}

#[test]
fn qualified_wildcard_is_rejected() {
    assert_unsupported("SELECT o.* FROM users u INNER JOIN orders o ON u.__name__ = o.user_id");
}

#[test]
fn aggregate_order_by_is_rejected() {
    assert_unsupported("SELECT SUM(age ORDER BY name) FROM users");
}

#[test]
fn aggregate_limit_is_rejected() {
    assert_unsupported("SELECT SUM(age LIMIT 1) FROM users");
}

#[test]
fn aggregate_within_group_is_rejected() {
    assert_unsupported("SELECT SUM(age) WITHIN GROUP (ORDER BY name) FROM users");
}

#[test]
fn value_function_distinct_is_rejected() {
    assert_unsupported("SELECT * FROM users WHERE ts = timestamp(DISTINCT '2024-01-01T00:00:00Z')");
}

#[test]
fn value_function_over_is_rejected() {
    assert_unsupported("SELECT * FROM users WHERE owner = ref('users/a') OVER ()");
}

#[test]
fn table_alias_columns_are_rejected() {
    assert_unsupported("SELECT * FROM users AS u(a, b)");
}

#[test]
fn table_hints_are_rejected() {
    assert_unsupported("SELECT * FROM users WITH (NOLOCK)");
}

#[test]
fn empty_projection_is_rejected() {
    assert_unsupported("SELECT FROM users");
}

#[test]
fn quoted_current_timestamp_identifier_is_not_keyword() {
    assert_unsupported("SELECT * FROM users WHERE ts = \"CURRENT_TIMESTAMP\"");
}

#[test]
fn select_all_is_accepted() {
    let stmt = parse_sql("SELECT ALL name FROM users").unwrap();
    match stmt {
        StatementAst::Select(select) => assert!(matches!(
            select.projection,
            SelectProjection::Fields(ref fields) if fields == &["name"]
        )),
        _ => panic!("expected select"),
    }
}

fn parse_where(sql: &str) -> Result<FilterExpr> {
    match parse_sql(sql)? {
        StatementAst::Select(select) => Ok(select.filter.expect("filter")),
        _ => panic!("expected select"),
    }
}

#[test]
fn parse_is_null() {
    let filter = parse_where("SELECT * FROM users WHERE deleted_at IS NULL").unwrap();
    assert!(matches!(
        filter,
        FilterExpr::Unary { ref field, op: UnaryOp::IsNull } if field == "deleted_at"
    ));
}

#[test]
fn parse_is_not_null() {
    let filter = parse_where("SELECT * FROM users WHERE deleted_at IS NOT NULL").unwrap();
    assert!(matches!(
        filter,
        FilterExpr::Unary { ref field, op: UnaryOp::IsNotNull } if field == "deleted_at"
    ));
}

#[test]
fn comparison_with_null_is_rejected() {
    for sql in [
        "SELECT * FROM users WHERE a = NULL",
        "SELECT * FROM users WHERE a > NULL",
        "SELECT * FROM users WHERE a IN (NULL)",
        "SELECT * FROM users WHERE a NOT IN (NULL, 1)",
    ] {
        let err = parse_where(sql).unwrap_err();
        assert!(matches!(err, FireqlError::InvalidQuery(_)), "{sql}: {err}");
        assert!(err.to_string().contains("IS NULL"), "{sql}: {err}");
    }
}

#[test]
fn parse_in_list() {
    let filter = parse_where("SELECT * FROM users WHERE status IN ('a', 'b')").unwrap();
    match filter {
        FilterExpr::InList {
            field,
            values,
            negated,
        } => {
            assert_eq!(field, "status");
            assert_eq!(
                values,
                vec![
                    SqlValue::Literal(serde_json::json!("a")),
                    SqlValue::Literal(serde_json::json!("b")),
                ]
            );
            assert!(!negated);
        }
        other => panic!("expected InList, got {other:?}"),
    }
}

#[test]
fn parse_not_in_list() {
    let filter = parse_where("SELECT * FROM users WHERE age NOT IN (1, 2)").unwrap();
    assert!(matches!(
        filter,
        FilterExpr::InList { ref field, ref values, negated: true }
            if field == "age" && values.len() == 2
    ));
}

fn field_of(filter: &FilterExpr) -> &str {
    match filter {
        FilterExpr::Compare { field, .. } => field,
        other => panic!("expected Compare, got {other:?}"),
    }
}

#[test]
fn chained_and_is_flattened() {
    let filter = parse_where("SELECT * FROM users WHERE a = 1 AND b = 2 AND c = 3").unwrap();
    match filter {
        FilterExpr::And(filters) => {
            let fields: Vec<_> = filters.iter().map(field_of).collect();
            assert_eq!(fields, ["a", "b", "c"]);
        }
        other => panic!("expected And, got {other:?}"),
    }
}

#[test]
fn mixed_and_or_keeps_precedence_and_flattens_each_level() {
    let filter =
        parse_where("SELECT * FROM users WHERE a = 1 OR b = 2 AND c = 3 OR d = 4").unwrap();
    let FilterExpr::Or(filters) = filter else {
        panic!("expected Or");
    };
    assert_eq!(filters.len(), 3);
    assert_eq!(field_of(&filters[0]), "a");
    match &filters[1] {
        FilterExpr::And(inner) => {
            let fields: Vec<_> = inner.iter().map(field_of).collect();
            assert_eq!(fields, ["b", "c"]);
        }
        other => panic!("expected And, got {other:?}"),
    }
    assert_eq!(field_of(&filters[2]), "d");
}

#[test]
fn parenthesized_or_inside_and_is_not_merged() {
    let filter = parse_where("SELECT * FROM users WHERE (a = 1 OR b = 2) AND c = 3").unwrap();
    let FilterExpr::And(filters) = filter else {
        panic!("expected And");
    };
    assert_eq!(filters.len(), 2);
    assert!(matches!(&filters[0], FilterExpr::Or(inner) if inner.len() == 2));
    assert_eq!(field_of(&filters[1]), "c");
}

fn compare_value(sql: &str) -> SqlValue {
    match parse_where(sql).unwrap() {
        FilterExpr::Compare { value, .. } => value,
        other => panic!("expected Compare, got {other:?}"),
    }
}

#[test]
fn parse_numeric_literals() {
    let cases = [
        ("-5", serde_json::json!(-5)),
        ("1.5", serde_json::json!(1.5)),
        ("-2.25", serde_json::json!(-2.25)),
        ("1e3", serde_json::json!(1000.0)),
        ("9223372036854775807", serde_json::json!(i64::MAX)),
        ("-9223372036854775808", serde_json::json!(i64::MIN)),
    ];
    for (literal, expected) in cases {
        let sql = format!("SELECT * FROM users WHERE n = {literal}");
        assert_eq!(
            compare_value(&sql),
            SqlValue::Literal(expected),
            "{literal}"
        );
    }
}

#[test]
fn unary_minus_requires_numeric_literal() {
    let err = parse_where("SELECT * FROM users WHERE n = -'a'").unwrap_err();
    assert!(err.to_string().contains("Unary minus"), "{err}");
}

#[test]
fn duplicate_aggregation_alias_is_rejected() {
    for sql in [
        "SELECT COUNT(*), COUNT(age) FROM users",
        "SELECT SUM(a) AS x, AVG(b) AS x FROM users",
    ] {
        let err = parse_sql(sql).unwrap_err();
        assert!(
            err.to_string().contains("Duplicate aggregation alias"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn duplicate_select_field_is_rejected() {
    let err = parse_sql("SELECT a, a FROM users").unwrap_err();
    assert!(
        err.to_string().contains("Duplicate SELECT field: a"),
        "{err}"
    );
}

#[test]
fn duplicate_set_field_is_rejected() {
    let err = parse_sql("UPDATE users SET a = 1, a = 2 WHERE b = 1").unwrap_err();
    assert!(err.to_string().contains("Duplicate SET field: a"), "{err}");
}

#[test]
fn set_name_is_rejected() {
    let err = parse_sql("UPDATE users SET __name__ = 'x' WHERE b = 1").unwrap_err();
    assert!(err.to_string().contains("SET __name__"), "{err}");
}

#[test]
fn duplicate_order_by_field_is_rejected() {
    for sql in [
        "SELECT * FROM users ORDER BY a, a DESC",
        "DELETE FROM users WHERE b = 1 ORDER BY a, a",
    ] {
        let err = parse_sql(sql).unwrap_err();
        assert!(
            err.to_string().contains("Duplicate ORDER BY field: a"),
            "{sql}: {err}"
        );
    }
}

fn insert_target(sql: &str) -> CollectionSpec {
    match parse_sql(sql).unwrap() {
        StatementAst::InsertSelect(insert) => insert.collection,
        other => panic!("expected insert select, got {other:?}"),
    }
}

#[test]
fn insert_collection_target_allows_parens_inside_quotes() {
    let target = insert_target("INSERT INTO collection('a(b)/c/d)') SELECT * FROM users");
    assert_eq!(target.parent_path.as_deref(), Some("a(b)/c"));
    assert_eq!(target.collection_id, "d)");
}

#[test]
fn insert_collection_target_rejects_unclosed_paren() {
    let err = parse_sql("INSERT INTO collection('a/b/c' SELECT * FROM users").unwrap_err();
    assert!(
        err.to_string().contains("Unclosed collection() target"),
        "{err}"
    );
}

#[test]
fn insert_collection_target_accepts_lowercase_and_extra_whitespace() {
    let target = insert_target(
        "  insert\n  into   collection (  'users/u1/posts'  )\n  select * from users",
    );
    assert_eq!(target.parent_path.as_deref(), Some("users/u1"));
    assert_eq!(target.collection_id, "posts");
}

fn filter_fields(filter: &FilterExpr) -> Vec<&str> {
    match filter {
        FilterExpr::Compare { field, .. }
        | FilterExpr::ArrayContains { field, .. }
        | FilterExpr::ArrayContainsAny { field, .. }
        | FilterExpr::InList { field, .. }
        | FilterExpr::Unary { field, .. } => vec![field.as_str()],
        FilterExpr::And(filters) | FilterExpr::Or(filters) => {
            filters.iter().flat_map(filter_fields).collect()
        }
    }
}

fn parse_select_stmt(sql: &str) -> SelectStatement {
    match parse_sql(sql).unwrap() {
        StatementAst::Select(select) => select,
        _ => panic!("expected select"),
    }
}

#[test]
fn select_strips_alias_from_filter_and_order_by() {
    let select = parse_select_stmt("SELECT * FROM users u WHERE u.name = 'x' ORDER BY u.name");
    assert_eq!(filter_fields(select.filter.as_ref().unwrap()), vec!["name"]);
    assert_eq!(select.order_by[0].field, "name");
}

#[test]
fn select_strips_alias_from_projection() {
    let select = parse_select_stmt("SELECT u.name, u.profile.age FROM users u");
    match select.projection {
        SelectProjection::Fields(fields) => {
            assert_eq!(fields, vec!["name", "profile.age"]);
        }
        other => panic!("expected fields, got {other:?}"),
    }
}

#[test]
fn select_strips_alias_from_aggregation_field() {
    let select = parse_select_stmt("SELECT SUM(u.amount) FROM users u");
    match select.projection {
        SelectProjection::Aggregations(aggs) => {
            assert_eq!(aggs[0].func, Aggregation::Sum("amount".to_string()));
        }
        other => panic!("expected aggregations, got {other:?}"),
    }
}

#[test]
fn select_strips_collection_name_qualifier_without_alias() {
    let select = parse_select_stmt("SELECT * FROM users WHERE users.name = 'x'");
    assert_eq!(filter_fields(select.filter.as_ref().unwrap()), vec!["name"]);
}

#[test]
fn select_keeps_nested_path_not_starting_with_qualifier() {
    let select =
        parse_select_stmt("SELECT * FROM users u WHERE profile.age > 1 AND u.profile.age < 9");
    assert_eq!(
        filter_fields(select.filter.as_ref().unwrap()),
        vec!["profile.age", "profile.age"]
    );
}

#[test]
fn join_select_strips_left_alias_from_filter_but_keeps_projection() {
    let select = parse_select_stmt(
        "SELECT u.name, o.amount FROM users u INNER JOIN orders o ON u.__name__ = o.user_id \
         WHERE u.active = true",
    );
    assert_eq!(
        filter_fields(select.filter.as_ref().unwrap()),
        vec!["active"]
    );
    match select.projection {
        SelectProjection::Fields(fields) => {
            assert_eq!(fields, vec!["u.name", "o.amount"]);
        }
        other => panic!("expected fields, got {other:?}"),
    }
}

#[test]
fn delete_strips_alias_from_filter_and_order_by() {
    match parse_sql("DELETE FROM users u WHERE u.x = 1 ORDER BY u.x LIMIT 1").unwrap() {
        StatementAst::Delete(delete) => {
            assert_eq!(filter_fields(&delete.filter), vec!["x"]);
            assert_eq!(delete.order_by[0].field, "x");
        }
        _ => panic!("expected delete"),
    }
}

#[test]
fn update_strips_alias_from_assignments_filter_and_order_by() {
    match parse_sql("UPDATE users u SET u.status = 'x' WHERE u.status = 'y' ORDER BY u.n LIMIT 1")
        .unwrap()
    {
        StatementAst::Update(update) => {
            assert_eq!(update.assignments[0].0, "status");
            assert_eq!(filter_fields(&update.filter), vec!["status"]);
            assert_eq!(update.order_by[0].field, "n");
        }
        _ => panic!("expected update"),
    }
}

#[test]
fn update_strips_collection_name_qualifier_without_alias() {
    match parse_sql("UPDATE users SET users.status = 'x' WHERE status = 'y'").unwrap() {
        StatementAst::Update(update) => assert_eq!(update.assignments[0].0, "status"),
        _ => panic!("expected update"),
    }
}

#[test]
fn qualified_and_unqualified_duplicates_are_rejected() {
    for (sql, message) in [
        ("SELECT u.a, a FROM users u", "Duplicate SELECT field: a"),
        (
            "UPDATE users u SET u.a = 1, a = 2 WHERE b = 1",
            "Duplicate SET field: a",
        ),
        (
            "DELETE FROM users u WHERE b = 1 ORDER BY u.a, a",
            "Duplicate ORDER BY field: a",
        ),
    ] {
        let err = parse_sql(sql).unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }
}

#[test]
fn qualified_set_name_is_rejected() {
    let err = parse_sql("UPDATE users u SET u.__name__ = 'x' WHERE b = 1").unwrap_err();
    assert!(err.to_string().contains("SET __name__"), "{err}");
}

#[test]
fn field_paths_quote_non_simple_segments() {
    let stmt = parse_sql(
        "SELECT \"first-name\", \"a.b\", a.b FROM users WHERE \"first-name\" = 'x' ORDER BY \"a.b\"",
    )
    .unwrap();
    match stmt {
        StatementAst::Select(select) => {
            match select.projection {
                SelectProjection::Fields(fields) => {
                    assert_eq!(fields, vec!["`first-name`", "`a.b`", "a.b"]);
                }
                other => panic!("expected fields, got {other:?}"),
            }
            match select.filter {
                Some(FilterExpr::Compare { field, .. }) => assert_eq!(field, "`first-name`"),
                other => panic!("expected compare, got {other:?}"),
            }
            assert_eq!(select.order_by[0].field, "`a.b`");
        }
        _ => panic!("expected select"),
    }
}

#[test]
fn field_path_segments_round_trip() {
    let segments = ["a", "first-name", "x.y", "back`tick\\"];
    let path = field_path(segments);
    assert_eq!(path, "a.`first-name`.`x.y`.`back\\`tick\\\\`");
    assert_eq!(field_path_segments(&path), segments);
    assert_eq!(
        field_path_owned(segments.into_iter().map(String::from)),
        path
    );
}

#[test]
fn from_rejects_collection_name_with_slash() {
    let err = parse_sql("SELECT * FROM \"users/u1/posts\"").unwrap_err();
    assert!(err.to_string().contains("users/u1/posts"));
}

#[test]
fn collection_group_rejects_invalid_collection_id() {
    for sql in [
        "SELECT * FROM collection_group('a/b')",
        "SELECT * FROM collection_group('')",
    ] {
        assert!(parse_sql(sql).is_err(), "{sql}");
    }
}

#[test]
fn insert_select_rejects_column_with_slash() {
    let err = parse_sql("INSERT INTO collection(\"a/b/c\") SELECT name FROM users").unwrap_err();
    assert!(err.to_string().contains("collection('path')"));
}

#[test]
fn split_path_validates_document_paths() {
    assert!(split_path("users/u1", PathKind::Document).is_ok());
    for path in ["/users/u1", "users", "users/u1/posts", "users//u1/x", ""] {
        assert!(split_path(path, PathKind::Document).is_err(), "{path}");
    }
}

#[test]
fn qualifier_is_stripped_by_segment_and_quoted_keys_are_kept() {
    let stmt =
        parse_sql("UPDATE users u SET u.\"a.b\" = 1, \"u.name\" = 2 WHERE u.\"first-name\" = 'x'")
            .unwrap();
    match stmt {
        StatementAst::Update(update) => {
            let fields: Vec<_> = update.assignments.iter().map(|(f, _)| f.as_str()).collect();
            assert_eq!(fields, ["`a.b`", "`u.name`"]);
            match update.filter {
                FilterExpr::Compare { field, .. } => assert_eq!(field, "`first-name`"),
                other => panic!("expected compare, got {other:?}"),
            }
        }
        _ => panic!("expected update"),
    }
}
