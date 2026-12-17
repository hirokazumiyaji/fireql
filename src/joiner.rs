use crate::error::{FireqlError, Result};
use crate::output::DocOutput;
use crate::sql::JoinType;
use crate::value::FireqlValue;
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum JoinKey<'a> {
    String(&'a str),
    Integer(i64),
    Boolean(bool),
    Null,
}

impl<'a> JoinKey<'a> {
    pub(crate) fn from_fireql_value(value: &'a FireqlValue) -> std::result::Result<Self, String> {
        match value {
            FireqlValue::String(s) => Ok(JoinKey::String(s)),
            FireqlValue::Integer(i) => Ok(JoinKey::Integer(*i)),
            FireqlValue::Boolean(b) => Ok(JoinKey::Boolean(*b)),
            FireqlValue::Null => Ok(JoinKey::Null),
            other => Err(format!(
                "unsupported Firestore value type used as join key: {other:?}"
            )),
        }
    }

    pub(crate) fn to_json_value(self) -> serde_json::Value {
        match self {
            JoinKey::String(s) => serde_json::Value::String(s.to_string()),
            JoinKey::Integer(i) => serde_json::Value::Number(i.into()),
            JoinKey::Boolean(b) => serde_json::Value::Bool(b),
            JoinKey::Null => serde_json::Value::Null,
        }
    }
}

fn doc_key<'a>(doc: &'a DocOutput, field: &str) -> Result<JoinKey<'a>> {
    if field == "__name__" {
        Ok(JoinKey::String(&doc.id))
    } else {
        doc.data.get(field).map_or_else(
            || Ok(JoinKey::Null),
            |v| {
                JoinKey::from_fireql_value(v).map_err(|reason| FireqlError::UnsupportedJoinKey {
                    field: field.to_string(),
                    reason,
                })
            },
        )
    }
}

pub(crate) fn extract_join_keys<'a>(
    docs: &'a [DocOutput],
    field: &str,
) -> Result<Vec<JoinKey<'a>>> {
    let mut seen = HashSet::new();
    let mut keys = Vec::new();
    for doc in docs {
        let key = doc_key(doc, field)?;
        if key == JoinKey::Null {
            continue;
        }
        if seen.insert(key) {
            keys.push(key);
        }
    }
    Ok(keys)
}

fn prefix_fields(
    data: BTreeMap<String, FireqlValue>,
    prefix: &str,
) -> BTreeMap<String, FireqlValue> {
    data.into_iter()
        .map(|(k, v)| (format!("{prefix}.{k}"), v))
        .collect()
}

fn merge_right(
    mut data: BTreeMap<String, FireqlValue>,
    right_doc: &DocOutput,
    right_prefix: &str,
) -> BTreeMap<String, FireqlValue> {
    data.extend(
        right_doc
            .data
            .iter()
            .map(|(k, v)| (format!("{right_prefix}.{k}"), v.clone())),
    );
    // 結合した右側ドキュメントの ID を `{right_prefix}.__name__`
    // として保持する。先行する右側テーブルの `__name__` を
    // 後続の JOIN の結合キー (`o.__name__` など) や SELECT の
    // 射影に使えるようにするため。ドキュメント自身のフィールド
    // より優先される (Firestore の `__name__` はドキュメント名)。
    data.insert(
        format!("{right_prefix}.__name__"),
        FireqlValue::String(right_doc.id.clone()),
    );
    data
}

pub(crate) struct JoinParams<'a> {
    pub(crate) left_field: &'a str,
    pub(crate) right_field: &'a str,
    pub(crate) join_type: JoinType,
    pub(crate) left_prefix: &'a str,
    pub(crate) right_prefix: &'a str,
    pub(crate) prefix_left: bool,
}

pub(crate) fn hash_join(
    left_docs: Vec<DocOutput>,
    right_docs: &[DocOutput],
    params: &JoinParams<'_>,
) -> Result<Vec<DocOutput>> {
    let JoinParams {
        left_field,
        right_field,
        join_type,
        left_prefix,
        right_prefix,
        prefix_left,
    } = params;
    // Lookups yield a group index rather than a reference into the map so the
    // borrowed left key does not outlive the move of `left_doc`.
    let mut group_of: HashMap<JoinKey<'_>, usize> = HashMap::new();
    let mut groups: Vec<Vec<&DocOutput>> = Vec::new();
    for doc in right_docs {
        let key = doc_key(doc, right_field)?;
        if key == JoinKey::Null {
            continue;
        }
        let next = groups.len();
        let i = *group_of.entry(key).or_insert(next);
        if i == next {
            groups.push(Vec::new());
        }
        groups[i].push(doc);
    }

    let left_data = |data: BTreeMap<String, FireqlValue>| -> BTreeMap<String, FireqlValue> {
        if *prefix_left {
            prefix_fields(data, left_prefix)
        } else {
            data
        }
    };

    let mut result = Vec::new();
    for left_doc in left_docs {
        let matches = match doc_key(&left_doc, left_field)? {
            JoinKey::Null => None,
            key => group_of.get(&key).map(|&i| groups[i].as_slice()),
        };
        let DocOutput { id, path, data } = left_doc;
        match matches.and_then(<[_]>::split_last) {
            Some((last, rest)) => {
                let left_prefixed = left_data(data);
                for right_doc in rest {
                    result.push(DocOutput {
                        id: id.clone(),
                        path: path.clone(),
                        data: merge_right(left_prefixed.clone(), right_doc, right_prefix),
                    });
                }
                result.push(DocOutput {
                    id,
                    path,
                    data: merge_right(left_prefixed, last, right_prefix),
                });
            }
            None if *join_type == JoinType::Left => {
                result.push(DocOutput {
                    id,
                    path,
                    data: left_data(data),
                });
            }
            None => {}
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::FireqlValue;

    fn make_doc(id: &str, data: Vec<(&str, FireqlValue)>) -> DocOutput {
        DocOutput {
            id: id.to_string(),
            path: format!("collection/{id}"),
            data: data.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        }
    }

    fn jp<'a>(
        left_field: &'a str,
        right_field: &'a str,
        join_type: JoinType,
        left_prefix: &'a str,
        right_prefix: &'a str,
        prefix_left: bool,
    ) -> JoinParams<'a> {
        JoinParams {
            left_field,
            right_field,
            join_type,
            left_prefix,
            right_prefix,
            prefix_left,
        }
    }

    #[test]
    fn extract_join_keys_by_name() {
        let docs = vec![
            make_doc("u1", vec![("name", FireqlValue::String("Alice".into()))]),
            make_doc("u2", vec![("name", FireqlValue::String("Bob".into()))]),
        ];
        let keys = extract_join_keys(&docs, "__name__").unwrap();
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&JoinKey::String("u1")));
        assert!(keys.contains(&JoinKey::String("u2")));
    }

    #[test]
    fn extract_join_keys_by_field() {
        let docs = vec![
            make_doc("u1", vec![("dept", FireqlValue::String("eng".into()))]),
            make_doc("u2", vec![("dept", FireqlValue::String("eng".into()))]),
            make_doc("u3", vec![("dept", FireqlValue::String("sales".into()))]),
        ];
        let keys = extract_join_keys(&docs, "dept").unwrap();
        assert_eq!(keys.len(), 2);
    }

    #[test]
    fn hash_join_inner() {
        let left = vec![
            make_doc(
                "u1",
                vec![
                    ("name", FireqlValue::String("Alice".into())),
                    ("dept_id", FireqlValue::String("d1".into())),
                ],
            ),
            make_doc(
                "u2",
                vec![
                    ("name", FireqlValue::String("Bob".into())),
                    ("dept_id", FireqlValue::String("d2".into())),
                ],
            ),
            make_doc(
                "u3",
                vec![
                    ("name", FireqlValue::String("Charlie".into())),
                    ("dept_id", FireqlValue::String("d999".into())),
                ],
            ),
        ];
        let right = vec![
            make_doc(
                "d1",
                vec![("dept_name", FireqlValue::String("Engineering".into()))],
            ),
            make_doc(
                "d2",
                vec![("dept_name", FireqlValue::String("Sales".into()))],
            ),
        ];

        let result = hash_join(
            left,
            &right,
            &jp(
                "dept_id",
                "__name__",
                JoinType::Inner,
                "users",
                "departments",
                true,
            ),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert!(result[0].data.contains_key("users.name"));
        assert!(result[0].data.contains_key("departments.dept_name"));
        assert_eq!(result[0].id, "u1");
    }

    #[test]
    fn hash_join_left() {
        let left = vec![
            make_doc("u1", vec![("dept_id", FireqlValue::String("d1".into()))]),
            make_doc("u2", vec![("dept_id", FireqlValue::String("d999".into()))]),
        ];
        let right = vec![make_doc(
            "d1",
            vec![("dept_name", FireqlValue::String("Engineering".into()))],
        )];

        let result = hash_join(
            left,
            &right,
            &jp(
                "dept_id",
                "__name__",
                JoinType::Left,
                "users",
                "departments",
                true,
            ),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert!(result[0].data.contains_key("departments.dept_name"));
        assert!(!result[1].data.contains_key("departments.dept_name"));
        assert_eq!(result[1].id, "u2");
    }

    #[test]
    fn hash_join_by_document_id() {
        let left = vec![
            make_doc("u1", vec![("order_id", FireqlValue::String("o1".into()))]),
            make_doc("u2", vec![("order_id", FireqlValue::String("o2".into()))]),
        ];
        let right = vec![
            make_doc("o1", vec![("amount", FireqlValue::Integer(100))]),
            make_doc("o2", vec![("amount", FireqlValue::Integer(200))]),
        ];

        let result = hash_join(
            left,
            &right,
            &jp(
                "order_id",
                "__name__",
                JoinType::Inner,
                "users",
                "orders",
                true,
            ),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(
            result[0].data.get("orders.amount"),
            Some(&FireqlValue::Integer(100))
        );
    }

    #[test]
    fn hash_join_left_side_by_document_id() {
        let left = vec![make_doc(
            "u1",
            vec![("name", FireqlValue::String("Alice".into()))],
        )];
        let right = vec![make_doc(
            "r1",
            vec![
                ("user_id", FireqlValue::String("u1".into())),
                ("score", FireqlValue::Integer(95)),
            ],
        )];

        let result = hash_join(
            left,
            &right,
            &jp(
                "__name__",
                "user_id",
                JoinType::Inner,
                "users",
                "reviews",
                true,
            ),
        )
        .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].data.get("reviews.score"),
            Some(&FireqlValue::Integer(95))
        );
    }

    #[test]
    fn hash_join_preserves_right_document_id_as_name_field() {
        let left = vec![make_doc(
            "u1",
            vec![("order_id", FireqlValue::String("o1".into()))],
        )];
        let right = vec![make_doc("o1", vec![("amount", FireqlValue::Integer(100))])];

        let result = hash_join(
            left,
            &right,
            &jp(
                "order_id",
                "__name__",
                JoinType::Inner,
                "users",
                "orders",
                true,
            ),
        )
        .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].data.get("orders.__name__"),
            Some(&FireqlValue::String("o1".into()))
        );
    }

    #[test]
    fn extract_join_keys_with_missing_field() {
        let docs = vec![
            make_doc("u1", vec![("name", FireqlValue::String("Alice".into()))]),
            make_doc("u2", vec![("dept", FireqlValue::String("eng".into()))]),
        ];
        let keys = extract_join_keys(&docs, "dept").unwrap();
        assert_eq!(keys.len(), 1);
        assert!(keys.contains(&JoinKey::String("eng")));
    }

    #[test]
    fn extract_join_keys_empty_docs() {
        let docs: Vec<DocOutput> = vec![];
        let keys = extract_join_keys(&docs, "field").unwrap();
        assert!(keys.is_empty());
    }

    #[test]
    fn hash_join_inner_no_matches() {
        let left = vec![make_doc(
            "u1",
            vec![("dept_id", FireqlValue::String("d999".into()))],
        )];
        let right = vec![make_doc(
            "d1",
            vec![("name", FireqlValue::String("Engineering".into()))],
        )];
        let result = hash_join(
            left,
            &right,
            &jp("dept_id", "__name__", JoinType::Inner, "u", "d", true),
        )
        .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn hash_join_left_all_unmatched() {
        let left = vec![
            make_doc("u1", vec![("dept_id", FireqlValue::String("d999".into()))]),
            make_doc("u2", vec![("dept_id", FireqlValue::String("d998".into()))]),
        ];
        let right: Vec<DocOutput> = vec![];
        let result = hash_join(
            left,
            &right,
            &jp("dept_id", "__name__", JoinType::Left, "u", "d", true),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert!(!result[0].data.contains_key("d.name"));
    }

    #[test]
    fn join_key_to_json_roundtrip() {
        assert_eq!(
            JoinKey::String("hello").to_json_value(),
            serde_json::Value::String("hello".into())
        );
        assert_eq!(JoinKey::Integer(42).to_json_value(), serde_json::json!(42));
        assert_eq!(
            JoinKey::Boolean(true).to_json_value(),
            serde_json::Value::Bool(true)
        );
        assert_eq!(JoinKey::Null.to_json_value(), serde_json::Value::Null);
    }

    #[test]
    fn hash_join_null_keys_do_not_match() {
        let left = vec![make_doc("u1", vec![]), make_doc("u2", vec![])];
        let right = vec![make_doc("d1", vec![])];
        let result = hash_join(
            left,
            &right,
            &jp("dept_id", "id", JoinType::Inner, "l", "r", true),
        )
        .unwrap();
        assert!(
            result.is_empty(),
            "NULL should not match NULL in INNER JOIN"
        );
    }

    #[test]
    fn hash_join_left_null_keys_preserved_without_match() {
        let left = vec![
            make_doc("u1", vec![("dept_id", FireqlValue::String("d1".into()))]),
            make_doc("u2", vec![]),
        ];
        let right = vec![make_doc(
            "d1",
            vec![("name", FireqlValue::String("Eng".into()))],
        )];
        let result = hash_join(
            left,
            &right,
            &jp("dept_id", "__name__", JoinType::Left, "l", "r", true),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert!(result[0].data.contains_key("r.name"));
        assert!(!result[1].data.contains_key("r.name"));
    }

    #[test]
    fn extract_join_keys_excludes_null_from_result() {
        let docs = vec![
            make_doc("u1", vec![("dept", FireqlValue::String("eng".into()))]),
            make_doc("u2", vec![]),
        ];
        let keys = extract_join_keys(&docs, "dept").unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0], JoinKey::String("eng"));
    }

    #[test]
    fn join_key_from_unsupported_type_returns_error() {
        let key = JoinKey::from_fireql_value(&FireqlValue::Double(1.23));
        assert!(key.is_err());

        let array = FireqlValue::Array(vec![]);
        let key = JoinKey::from_fireql_value(&array);
        assert!(key.is_err());
    }

    #[test]
    fn hash_join_already_prefixed_data_not_double_prefixed() {
        let left = vec![DocOutput {
            id: "u1".to_string(),
            path: "users/u1".to_string(),
            data: vec![
                (
                    "users.name".to_string(),
                    FireqlValue::String("Alice".into()),
                ),
                ("orders.amount".to_string(), FireqlValue::Integer(100)),
                (
                    "orders.product_id".to_string(),
                    FireqlValue::String("p1".into()),
                ),
            ]
            .into_iter()
            .collect(),
        }];
        let right = vec![make_doc(
            "p1",
            vec![("product_name", FireqlValue::String("Widget".into()))],
        )];

        let result = hash_join(
            left,
            &right,
            &jp(
                "orders.product_id",
                "__name__",
                JoinType::Inner,
                "users",
                "products",
                false,
            ),
        )
        .unwrap();

        assert_eq!(result.len(), 1);
        assert!(
            result[0].data.contains_key("users.name"),
            "should keep original users.name prefix"
        );
        assert!(
            result[0].data.contains_key("orders.amount"),
            "should keep original orders.amount prefix"
        );
        assert!(
            result[0].data.contains_key("products.product_name"),
            "right side should get products prefix"
        );
        assert!(
            !result[0].data.contains_key("users.users.name"),
            "should NOT double-prefix"
        );
    }

    #[test]
    fn hash_join_one_to_many() {
        let left = vec![make_doc(
            "u1",
            vec![("name", FireqlValue::String("Alice".into()))],
        )];
        let right = vec![
            make_doc(
                "o1",
                vec![
                    ("user_id", FireqlValue::String("u1".into())),
                    ("amount", FireqlValue::Integer(100)),
                ],
            ),
            make_doc(
                "o2",
                vec![
                    ("user_id", FireqlValue::String("u1".into())),
                    ("amount", FireqlValue::Integer(200)),
                ],
            ),
        ];

        let result = hash_join(
            left,
            &right,
            &jp(
                "__name__",
                "user_id",
                JoinType::Inner,
                "users",
                "orders",
                true,
            ),
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        for (row, amount, order_id) in [(&result[0], 100, "o1"), (&result[1], 200, "o2")] {
            assert_eq!(row.id, "u1");
            assert_eq!(row.path, "collection/u1");
            assert_eq!(
                row.data.get("users.name"),
                Some(&FireqlValue::String("Alice".into()))
            );
            assert_eq!(
                row.data.get("orders.amount"),
                Some(&FireqlValue::Integer(amount))
            );
            assert_eq!(
                row.data.get("orders.__name__"),
                Some(&FireqlValue::String(order_id.into()))
            );
        }
    }

    #[test]
    fn hash_join_unsupported_key_type_reports_join_key_error() {
        let left = vec![make_doc("u1", vec![("score", FireqlValue::Double(1.5))])];
        let right = vec![make_doc("d1", vec![])];
        let err = hash_join(
            left,
            &right,
            &jp("score", "__name__", JoinType::Inner, "l", "r", true),
        )
        .unwrap_err();
        match err {
            crate::error::FireqlError::UnsupportedJoinKey { field, .. } => {
                assert_eq!(field, "score");
            }
            other => panic!("expected UnsupportedJoinKey, got {other:?}"),
        }
    }
}
