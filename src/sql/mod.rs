mod parser;
mod rewrite;
#[cfg(test)]
mod tests;

pub(crate) use parser::parse_sql;

use crate::error::{FireqlError, Result};
use chrono::{DateTime, Utc};
use serde_json::Value as JsonValue;

#[derive(Debug, Clone)]
pub(crate) enum StatementAst {
    Select(SelectStatement),
    Update(UpdateStatement),
    Delete(DeleteStatement),
    InsertSelect(InsertSelectStatement),
}

#[derive(Debug, Clone)]
pub(crate) struct CollectionSpec {
    pub(crate) collection_id: String,
    pub(crate) parent_path: Option<String>,
    pub(crate) is_group: bool,
}

/// SQL 値式の解析結果。Firestore 固有のリテラル(参照・タイムスタンプ)を
/// JSON センチネルではなく型で表現し、不正状態を表現不能にする。
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SqlValue {
    Literal(JsonValue),
    Reference(String),
    Timestamp(DateTime<Utc>),
    CurrentTimestamp,
}

#[derive(Debug, Clone)]
pub(crate) enum SelectProjection {
    All,
    Fields(Vec<String>),
    Aggregations(Vec<AggregationExpr>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AggregationExpr {
    pub(crate) func: Aggregation,
    pub(crate) alias: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Aggregation {
    Count,
    Sum(String),
    Avg(String),
}

#[derive(Debug, Clone)]
pub(crate) struct SelectStatement {
    pub(crate) collection: CollectionSpec,
    pub(crate) alias: Option<String>,
    pub(crate) projection: SelectProjection,
    pub(crate) filter: Option<FilterExpr>,
    pub(crate) order_by: Vec<OrderBy>,
    pub(crate) limit: Option<u32>,
    pub(crate) joins: Vec<JoinSpec>,
}

#[derive(Debug, Clone)]
pub(crate) struct UpdateStatement {
    pub(crate) collection: CollectionSpec,
    pub(crate) assignments: Vec<(String, SqlValue)>,
    pub(crate) filter: FilterExpr,
    pub(crate) order_by: Vec<OrderBy>,
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone)]
pub(crate) struct DeleteStatement {
    pub(crate) collection: CollectionSpec,
    pub(crate) filter: FilterExpr,
    pub(crate) order_by: Vec<OrderBy>,
    pub(crate) limit: Option<u32>,
}

#[derive(Debug, Clone)]
pub(crate) struct InsertSelectStatement {
    pub(crate) collection: CollectionSpec,
    pub(crate) columns: Option<Vec<String>>,
    pub(crate) source: SelectStatement,
}

#[derive(Debug, Clone)]
pub(crate) struct OrderBy {
    pub(crate) field: String,
    pub(crate) direction: OrderDirection,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum OrderDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum JoinType {
    Inner,
    Left,
}

#[derive(Debug, Clone)]
pub(crate) struct JoinSpec {
    pub(crate) join_type: JoinType,
    pub(crate) collection: CollectionSpec,
    pub(crate) left_field: String,
    pub(crate) right_field: String,
    pub(crate) left_alias: Option<String>,
    pub(crate) right_alias: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) enum FilterExpr {
    Compare {
        field: String,
        op: CompareOp,
        value: SqlValue,
    },
    ArrayContains {
        field: String,
        value: SqlValue,
    },
    ArrayContainsAny {
        field: String,
        values: Vec<SqlValue>,
    },
    InList {
        field: String,
        values: Vec<SqlValue>,
        negated: bool,
    },
    Unary {
        field: String,
        op: UnaryOp,
    },
    And(Vec<Self>),
    Or(Vec<Self>),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum CompareOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum UnaryOp {
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum PathKind {
    CollectionId,
    Collection,
    Document,
}

/// Validates a relative Firestore path, rejecting empty segments and segment
/// counts that cannot name the requested kind.
pub(crate) fn split_path(raw: &str, kind: PathKind) -> Result<()> {
    let mut count = 0usize;
    let mut has_empty = false;
    for segment in raw.split('/') {
        count += 1;
        has_empty |= segment.is_empty();
    }
    let count_ok = match kind {
        PathKind::CollectionId => count == 1,
        PathKind::Collection => !count.is_multiple_of(2),
        PathKind::Document => count.is_multiple_of(2),
    };
    if !count_ok || has_empty {
        let expected = match kind {
            PathKind::CollectionId => "a collection id without '/'",
            PathKind::Collection => "a relative collection path ending in a collection id",
            PathKind::Document => "a relative document path with an even number of segments",
        };
        return Err(FireqlError::Unsupported(format!(
            "Invalid path `{raw}`: expected {expected}"
        )));
    }
    Ok(())
}

pub(crate) fn parse_collection_relative_path(raw: &str) -> Result<(String, Option<String>)> {
    split_path(raw, PathKind::Collection)?;
    Ok(match raw.rsplit_once('/') {
        Some((parent_path, collection_id)) => {
            (collection_id.to_string(), Some(parent_path.to_string()))
        }
        None => (raw.to_string(), None),
    })
}

fn is_simple_field_segment(segment: &str) -> bool {
    let mut chars = segment.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn push_quoted_field_segment(out: &mut String, segment: &str) {
    out.push('`');
    for c in segment.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '`' => out.push_str("\\`"),
            _ => out.push(c),
        }
    }
    out.push('`');
}

fn push_field_segment(out: &mut String, segment: &str) {
    if is_simple_field_segment(segment) {
        out.push_str(segment);
    } else {
        push_quoted_field_segment(out, segment);
    }
}

/// Builds a Firestore field path, backtick-quoting segments that are not
/// simple identifiers so that `first-name` or a literal `a.b` key stay one
/// segment.
pub(crate) fn field_path<'a>(segments: impl IntoIterator<Item = &'a str>) -> String {
    let mut out = String::new();
    for (index, segment) in segments.into_iter().enumerate() {
        if index > 0 {
            out.push('.');
        }
        push_field_segment(&mut out, segment);
    }
    out
}

/// Owned counterpart of [`field_path`] that reuses a single simple segment
/// without reallocating it.
pub(crate) fn field_path_owned(segments: impl IntoIterator<Item = String>) -> String {
    let mut segments = segments.into_iter();
    let Some(first) = segments.next() else {
        return String::new();
    };
    let mut out = if is_simple_field_segment(&first) {
        first
    } else {
        let mut quoted = String::new();
        push_quoted_field_segment(&mut quoted, &first);
        quoted
    };
    for segment in segments {
        out.push('.');
        push_field_segment(&mut out, &segment);
    }
    out
}

/// Inverse of [`field_path`], for evaluating paths against fetched documents.
pub(crate) fn field_path_segments(path: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut chars = path.chars();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        match c {
            '`' => quoted = !quoted,
            '\\' if quoted => {
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            '.' if !quoted => segments.push(std::mem::take(&mut current)),
            c => current.push(c),
        }
    }
    segments.push(current);
    segments
}
