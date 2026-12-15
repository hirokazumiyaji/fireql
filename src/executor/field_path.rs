use crate::sql::field_path_segments;
use gcloud_sdk::google::firestore::v1::value::ValueType;
use gcloud_sdk::google::firestore::v1::{MapValue, Value};
use std::collections::HashMap;

/// Inserts `value` at the field `path`, creating nested maps so the
/// document body matches what Firestore resolves for the same path in an
/// update mask.
pub(super) fn set_field_path(fields: &mut HashMap<String, Value>, path: &str, value: Value) {
    set_segments(fields, &field_path_segments(path), value);
}

fn set_segments(fields: &mut HashMap<String, Value>, segments: &[String], value: Value) {
    match segments {
        [] => unreachable!("a field path has at least one segment"),
        [last] => {
            fields.insert(last.clone(), value);
        }
        [head, rest @ ..] => {
            let entry = fields.entry(head.clone()).or_insert_with(empty_map);
            if !matches!(entry.value_type, Some(ValueType::MapValue(_))) {
                *entry = empty_map();
            }
            if let Some(ValueType::MapValue(map)) = &mut entry.value_type {
                set_segments(&mut map.fields, rest, value);
            }
        }
    }
}

pub(super) fn get_field_path<'a>(
    fields: &'a HashMap<String, Value>,
    path: &str,
) -> Option<&'a Value> {
    let segments = field_path_segments(path);
    let (first, rest) = segments.split_first().unwrap();
    rest.iter().try_fold(fields.get(first)?, |value, segment| {
        match &value.value_type {
            Some(ValueType::MapValue(map)) => map.fields.get(segment),
            _ => None,
        }
    })
}

fn empty_map() -> Value {
    Value {
        value_type: Some(ValueType::MapValue(MapValue::default())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(value: i64) -> Value {
        Value {
            value_type: Some(ValueType::IntegerValue(value)),
        }
    }

    #[test]
    fn set_field_path_builds_and_merges_nested_maps() {
        let mut fields = HashMap::new();
        set_field_path(&mut fields, "a.b.c", int(1));
        set_field_path(&mut fields, "a.d", int(2));
        set_field_path(&mut fields, "top", int(3));

        assert_eq!(get_field_path(&fields, "a.b.c"), Some(&int(1)));
        assert_eq!(get_field_path(&fields, "a.d"), Some(&int(2)));
        assert_eq!(get_field_path(&fields, "top"), Some(&int(3)));
        assert!(!fields.contains_key("a.b.c"));
    }

    #[test]
    fn set_field_path_replaces_non_map_intermediate() {
        let mut fields = HashMap::new();
        set_field_path(&mut fields, "a", int(1));
        set_field_path(&mut fields, "a.b", int(2));

        assert_eq!(get_field_path(&fields, "a.b"), Some(&int(2)));
    }

    #[test]
    fn get_field_path_returns_none_for_missing_or_non_map() {
        let mut fields = HashMap::new();
        set_field_path(&mut fields, "a", int(1));

        assert_eq!(get_field_path(&fields, "a.b"), None);
        assert_eq!(get_field_path(&fields, "x.y"), None);
    }

    #[test]
    fn quoted_segments_containing_dots_stay_one_key() {
        let mut fields = HashMap::new();
        set_field_path(&mut fields, "a.`b.c`", int(1));

        assert_eq!(get_field_path(&fields, "a.`b.c`"), Some(&int(1)));
        assert_eq!(get_field_path(&fields, "a.b.c"), None);
    }
}
