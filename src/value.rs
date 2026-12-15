use crate::error::FireqlError;
use gcloud_sdk::google::firestore::v1::value::ValueType;
use gcloud_sdk::google::firestore::v1::Value;
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

/// A Firestore field value.
///
/// `Reference` holds the full resource name of the referenced document.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum FireqlValue {
    /// A null value.
    Null,
    /// A boolean.
    Boolean(bool),
    /// A 64-bit integer.
    Integer(i64),
    /// A 64-bit floating point number.
    Double(f64),
    /// A timestamp in UTC.
    Timestamp(chrono::DateTime<chrono::Utc>),
    /// A UTF-8 string.
    String(String),
    /// Raw bytes.
    Bytes(Vec<u8>),
    /// A reference to another document, as its full resource name.
    Reference(String),
    /// A geographic point.
    GeoPoint {
        /// Latitude in degrees.
        latitude: f64,
        /// Longitude in degrees.
        longitude: f64,
    },
    /// An array of values.
    Array(Vec<FireqlValue>),
    /// A map of field names to values.
    Map(BTreeMap<String, FireqlValue>),
}

impl FireqlValue {
    pub(crate) fn from_proto(value: Value) -> crate::error::Result<Self> {
        Ok(match value.value_type {
            None | Some(ValueType::NullValue(_)) => Self::Null,
            Some(ValueType::BooleanValue(b)) => Self::Boolean(b),
            Some(ValueType::IntegerValue(i)) => Self::Integer(i),
            Some(ValueType::DoubleValue(d)) => Self::Double(d),
            Some(ValueType::TimestampValue(ts)) => Self::timestamp_from_parts(ts.seconds, ts.nanos),
            Some(ValueType::StringValue(s)) => Self::String(s),
            Some(ValueType::BytesValue(b)) => Self::Bytes(b),
            Some(ValueType::ReferenceValue(r)) => Self::Reference(r),
            Some(ValueType::GeoPointValue(g)) => Self::GeoPoint {
                latitude: g.latitude,
                longitude: g.longitude,
            },
            Some(ValueType::ArrayValue(arr)) => Self::Array(
                arr.values
                    .into_iter()
                    .map(Self::from_proto)
                    .collect::<crate::error::Result<_>>()?,
            ),
            Some(ValueType::MapValue(map)) => Self::Map(Self::from_document_fields(map.fields)?),
            Some(other) => {
                return Err(FireqlError::Unsupported(format!(
                    "Firestore value type: {other:?}"
                )))
            }
        })
    }

    /// Converts a Firestore / protobuf timestamp into `FireqlValue::Timestamp`.
    ///
    /// `google.protobuf.Timestamp` requires `nanos` in `[0, 999_999_999]`, and
    /// Firestore does not emit negative nanos on the wire. The `max(0)` clamp is
    /// therefore defensive only. Invalid `seconds` fall back to the Unix epoch
    /// instead of panicking so a corrupt timestamp cannot abort an otherwise
    /// successful query.
    fn timestamp_from_parts(seconds: i64, nanos: i32) -> Self {
        let dt = chrono::DateTime::from_timestamp(seconds, nanos.max(0) as u32).unwrap_or_default();
        Self::Timestamp(dt)
    }

    pub(crate) fn from_document_fields(
        fields: HashMap<String, Value>,
    ) -> crate::error::Result<BTreeMap<String, Self>> {
        fields
            .into_iter()
            .map(|(k, v)| Ok((k, Self::from_proto(v)?)))
            .collect()
    }

    /// Renders the value as unquoted text, as used in CSV and table output.
    ///
    /// `Null` becomes an empty string, bytes are base64-encoded, timestamps use
    /// RFC 3339, references become database-relative document paths, and geo
    /// points, arrays and maps are rendered as JSON.
    #[must_use]
    pub fn to_plain_string(&self) -> Cow<'_, str> {
        match self {
            Self::Null => Cow::Borrowed(""),
            Self::Boolean(b) => Cow::Borrowed(if *b { "true" } else { "false" }),
            Self::Integer(i) => Cow::Owned(i.to_string()),
            Self::Double(d) if !d.is_finite() => Cow::Borrowed(non_finite_name(*d)),
            Self::Double(d) => Cow::Owned(d.to_string()),
            Self::String(s) => Cow::Borrowed(s),
            Self::Bytes(b) => {
                use base64::Engine;
                Cow::Owned(base64::engine::general_purpose::STANDARD.encode(b))
            }
            Self::Timestamp(dt) => {
                Cow::Owned(dt.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
            }
            Self::Reference(r) => Cow::Borrowed(to_relative_path(r)),
            Self::GeoPoint { .. } | Self::Array(_) | Self::Map(_) => Cow::Owned(
                serde_json::to_string(&plain_json_value(self))
                    .expect("structured value serialization cannot fail"),
            ),
        }
    }
}

/// JSON has no NaN/Infinity literals (serde_json would emit `null`), so
/// non-finite doubles are written as the JavaScript spellings instead.
fn non_finite_name(d: f64) -> &'static str {
    if d.is_nan() {
        "NaN"
    } else if d > 0.0 {
        "Infinity"
    } else {
        "-Infinity"
    }
}

fn to_relative_path(full_path: &str) -> &str {
    const MARKER: &str = "/documents/";
    if !full_path.starts_with("projects/") {
        return full_path;
    }
    match full_path.find(MARKER) {
        Some(pos) => &full_path[pos + MARKER.len()..],
        None => full_path,
    }
}

// All types serialize with `_firestore_type`. Most include a `value` key,
// but `Null` omits it and `GeoPoint` uses `latitude`/`longitude` instead.
impl Serialize for FireqlValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("_firestore_type", "null")?;
                map.end()
            }
            Self::Boolean(b) => typed_entry(serializer, "boolean", b),
            Self::Integer(i) => typed_entry(serializer, "integer", i),
            Self::Double(d) if !d.is_finite() => {
                typed_entry(serializer, "double", non_finite_name(*d))
            }
            Self::Double(d) => typed_entry(serializer, "double", d),
            Self::String(s) => typed_entry(serializer, "string", s),
            Self::Timestamp(dt) => typed_entry(
                serializer,
                "timestamp",
                &dt.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            ),
            Self::Bytes(b) => typed_entry(serializer, "bytes", b),
            Self::Reference(r) => typed_entry(serializer, "reference", to_relative_path(r)),
            Self::GeoPoint {
                latitude,
                longitude,
            } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("_firestore_type", "geopoint")?;
                map.serialize_entry("latitude", latitude)?;
                map.serialize_entry("longitude", longitude)?;
                map.end()
            }
            Self::Array(arr) => typed_entry(serializer, "array", &TypedArray(arr)),
            Self::Map(inner) => typed_entry(serializer, "map", inner),
        }
    }
}

fn typed_entry<S: Serializer, T: Serialize + ?Sized>(
    serializer: S,
    type_name: &str,
    value: &T,
) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(2))?;
    map.serialize_entry("_firestore_type", type_name)?;
    map.serialize_entry("value", value)?;
    map.end()
}

fn plain_json_value(v: &FireqlValue) -> serde_json::Value {
    match v {
        FireqlValue::Null => serde_json::Value::Null,
        FireqlValue::Boolean(b) => serde_json::Value::from(*b),
        FireqlValue::Integer(i) => serde_json::Value::from(*i),
        FireqlValue::Double(d) if !d.is_finite() => serde_json::Value::from(non_finite_name(*d)),
        FireqlValue::Double(d) => serde_json::json!(*d),
        FireqlValue::String(s) => serde_json::Value::from(s.as_str()),
        FireqlValue::Bytes(b) => {
            use base64::Engine;
            serde_json::Value::from(base64::engine::general_purpose::STANDARD.encode(b))
        }
        FireqlValue::Timestamp(dt) => {
            serde_json::Value::from(dt.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
        }
        FireqlValue::Reference(r) => serde_json::Value::from(to_relative_path(r)),
        FireqlValue::GeoPoint {
            latitude,
            longitude,
        } => serde_json::json!({"latitude": latitude, "longitude": longitude}),
        FireqlValue::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(plain_json_value).collect())
        }
        FireqlValue::Map(map) => {
            let obj: serde_json::Map<String, serde_json::Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), plain_json_value(v)))
                .collect();
            serde_json::Value::Object(obj)
        }
    }
}

struct TypedArray<'a>(&'a [FireqlValue]);

impl Serialize for TypedArray<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for v in self.0 {
            seq.serialize_element(v)?;
        }
        seq.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_clamps_negative_nanos_defensively() {
        // Negative nanos are outside the protobuf Timestamp contract and are
        // not expected from Firestore; clamping documents the defensive path.
        assert_eq!(
            FireqlValue::timestamp_from_parts(1_704_067_200, -1),
            FireqlValue::Timestamp(chrono::DateTime::from_timestamp(1_704_067_200, 0).unwrap())
        );
    }

    #[test]
    fn timestamp_invalid_seconds_fallback_to_epoch() {
        assert_eq!(
            FireqlValue::timestamp_from_parts(i64::MAX, 0),
            FireqlValue::Timestamp(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH)
        );
    }

    #[test]
    fn test_to_relative_path_normal() {
        let full = "projects/p/databases/(default)/documents/users/u1";
        assert_eq!(to_relative_path(full), "users/u1");
    }

    #[test]
    fn test_to_relative_path_nested_collection() {
        let full = "projects/p/databases/(default)/documents/users/u1/posts/p1";
        assert_eq!(to_relative_path(full), "users/u1/posts/p1");
    }

    #[test]
    fn test_to_relative_path_no_documents_prefix() {
        let path = "some/other/path";
        assert_eq!(to_relative_path(path), "some/other/path");
    }

    #[test]
    fn test_serialize_reference_normal() {
        let val =
            FireqlValue::Reference("projects/p/databases/(default)/documents/users/u1".to_string());
        let json = serde_json::to_value(&val).unwrap();
        assert_eq!(json["_firestore_type"], "reference");
        assert_eq!(json["value"], "users/u1");
    }

    #[test]
    fn test_serialize_reference_nested_collection() {
        let val = FireqlValue::Reference(
            "projects/p/databases/(default)/documents/users/u1/posts/p1".to_string(),
        );
        let json = serde_json::to_value(&val).unwrap();
        assert_eq!(json["value"], "users/u1/posts/p1");
    }

    #[test]
    fn test_serialize_reference_fallback() {
        let val = FireqlValue::Reference("some/other/path".to_string());
        let json = serde_json::to_value(&val).unwrap();
        assert_eq!(json["value"], "some/other/path");
    }

    #[test]
    fn test_to_relative_path_non_resource_with_documents_segment() {
        let path = "users/documents/u1";
        assert_eq!(to_relative_path(path), "users/documents/u1");
    }

    #[test]
    fn plain_string_null() {
        assert_eq!(FireqlValue::Null.to_plain_string(), "");
    }

    #[test]
    fn plain_string_boolean() {
        assert_eq!(FireqlValue::Boolean(true).to_plain_string(), "true");
        assert_eq!(FireqlValue::Boolean(false).to_plain_string(), "false");
    }

    #[test]
    fn plain_string_integer() {
        assert_eq!(FireqlValue::Integer(42).to_plain_string(), "42");
        assert_eq!(FireqlValue::Integer(-1).to_plain_string(), "-1");
    }

    #[test]
    fn plain_string_double() {
        assert_eq!(FireqlValue::Double(2.5).to_plain_string(), "2.5");
    }

    #[test]
    fn plain_string_string() {
        assert_eq!(
            FireqlValue::String("hello".to_string()).to_plain_string(),
            "hello"
        );
    }

    #[test]
    fn plain_string_bytes() {
        use base64::Engine;
        let data = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let expected = base64::engine::general_purpose::STANDARD.encode(&data);
        assert_eq!(FireqlValue::Bytes(data).to_plain_string(), expected);
    }

    #[test]
    fn plain_string_timestamp() {
        let dt = chrono::DateTime::from_timestamp(1704067200, 0).unwrap();
        assert_eq!(
            FireqlValue::Timestamp(dt).to_plain_string(),
            "2024-01-01T00:00:00Z"
        );
    }

    #[test]
    fn plain_string_reference_uses_relative_path() {
        assert_eq!(
            FireqlValue::Reference("projects/p/databases/(default)/documents/users/u1".to_string())
                .to_plain_string(),
            "users/u1"
        );
    }

    #[test]
    fn plain_string_reference_fallback() {
        assert_eq!(
            FireqlValue::Reference("some/other/path".to_string()).to_plain_string(),
            "some/other/path"
        );
    }

    #[test]
    fn plain_string_geopoint() {
        let v = FireqlValue::GeoPoint {
            latitude: 40.7128,
            longitude: -74.006,
        };
        assert_eq!(
            v.to_plain_string(),
            r#"{"latitude":40.7128,"longitude":-74.006}"#
        );
    }

    #[test]
    fn plain_string_array() {
        let v = FireqlValue::Array(vec![
            FireqlValue::String("a".to_string()),
            FireqlValue::Integer(1),
        ]);
        assert_eq!(v.to_plain_string(), r#"["a",1]"#);
    }

    #[test]
    fn plain_string_map() {
        let mut m = BTreeMap::new();
        m.insert("key".to_string(), FireqlValue::Integer(42));
        let v = FireqlValue::Map(m);
        assert_eq!(v.to_plain_string(), r#"{"key":42}"#);
    }

    #[test]
    fn non_finite_doubles_serialize_as_named_strings() {
        for (d, name) in [
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            let typed = serde_json::to_value(FireqlValue::Double(d)).unwrap();
            assert_eq!(
                typed,
                serde_json::json!({"_firestore_type": "double", "value": name})
            );
            assert_eq!(FireqlValue::Double(d).to_plain_string(), name);
            let array = FireqlValue::Array(vec![FireqlValue::Double(d)]);
            assert_eq!(array.to_plain_string(), format!(r#"["{name}"]"#));
        }
    }

    #[test]
    fn plain_string_reference_in_array_and_map_uses_relative_path() {
        let reference =
            FireqlValue::Reference("projects/p/databases/(default)/documents/users/u1".to_string());
        let array = FireqlValue::Array(vec![reference.clone()]);
        assert_eq!(array.to_plain_string(), r#"["users/u1"]"#);
        let map = FireqlValue::Map(BTreeMap::from([("ref".to_string(), reference)]));
        assert_eq!(map.to_plain_string(), r#"{"ref":"users/u1"}"#);
    }

    #[test]
    fn from_proto_rejects_unknown_value_type() {
        let value = Value {
            value_type: Some(ValueType::FieldReferenceValue("name".to_string())),
        };
        assert!(matches!(
            FireqlValue::from_proto(value),
            Err(FireqlError::Unsupported(_))
        ));
    }

    #[test]
    fn plain_string_string_with_control_chars() {
        let v = FireqlValue::Array(vec![
            FireqlValue::String("line1\nline2".to_string()),
            FireqlValue::String("tab\there".to_string()),
        ]);
        let result = v.to_plain_string();
        let parsed: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert_eq!(parsed[0], "line1\nline2");
        assert_eq!(parsed[1], "tab\there");
    }
}
