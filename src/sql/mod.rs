mod parser;
mod rewrite;
#[cfg(test)]
mod tests;

pub use parser::parse_sql;

use crate::error::{FireqlError, Result};
use chrono::{DateTime, Utc};
use serde_json::Value as JsonValue;

#[derive(Debug, Clone)]
pub enum StatementAst {
    Select(SelectStatement),
    Update(UpdateStatement),
    Delete(DeleteStatement),
    InsertSelect(InsertSelectStatement),
}

#[derive(Debug, Clone)]
pub struct CollectionSpec {
    pub collection_id: String,
    pub parent_path: Option<String>,
    pub is_group: bool,
}

#[derive(Debug, Clone)]
pub enum Projection {
    All,
    Fields(Vec<String>),
}

/// SQL 値式の解析結果。Firestore 固有のリテラル(参照・タイムスタンプ)を
/// JSON センチネルではなく型で表現し、不正状態を表現不能にする。
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Literal(JsonValue),
    Reference(String),
    Timestamp(DateTime<Utc>),
    CurrentTimestamp,
}

#[derive(Debug, Clone)]
pub enum SelectProjection {
    Fields(Projection),
    Aggregations(Vec<AggregationExpr>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregationExpr {
    pub func: AggregationFunc,
    pub field: Option<String>,
    pub alias: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregationFunc {
    Count,
    Sum,
    Avg,
}

#[derive(Debug, Clone)]
pub struct SelectStatement {
    pub collection: CollectionSpec,
    pub alias: Option<String>,
    pub projection: SelectProjection,
    pub filter: Option<FilterExpr>,
    pub order_by: Vec<OrderBy>,
    pub limit: Option<u32>,
    pub joins: Option<Vec<JoinSpec>>,
}

#[derive(Debug, Clone)]
pub struct UpdateStatement {
    pub collection: CollectionSpec,
    pub assignments: Vec<(String, SqlValue)>,
    pub filter: FilterExpr,
    pub order_by: Vec<OrderBy>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone)]
pub struct DeleteStatement {
    pub collection: CollectionSpec,
    pub filter: FilterExpr,
    pub order_by: Vec<OrderBy>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone)]
pub struct InsertSelectStatement {
    pub collection: CollectionSpec,
    pub columns: Option<Vec<String>>,
    pub source: SelectStatement,
}

#[derive(Debug, Clone)]
pub struct OrderBy {
    pub field: String,
    pub direction: OrderDirection,
}

#[derive(Debug, Clone, Copy)]
pub enum OrderDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum JoinType {
    Inner,
    Left,
}

#[derive(Debug, Clone)]
pub struct JoinSpec {
    pub join_type: JoinType,
    pub collection: CollectionSpec,
    pub left_field: String,
    pub right_field: String,
    pub left_alias: Option<String>,
    pub right_alias: Option<String>,
}

#[derive(Debug, Clone)]
pub enum FilterExpr {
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
    And(Vec<FilterExpr>),
    Or(Vec<FilterExpr>),
}

#[derive(Debug, Clone, Copy)]
pub enum CompareOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Debug, Clone, Copy)]
pub enum UnaryOp {
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum PathKind {
    CollectionId,
    Collection,
    Document,
}

/// Splits a relative Firestore path into its segments, rejecting empty
/// segments and segment counts that cannot name the requested kind.
pub(crate) fn split_path(raw: &str, kind: PathKind) -> Result<Vec<&str>> {
    let segments: Vec<&str> = raw.split('/').collect();
    let count_ok = match kind {
        PathKind::CollectionId => segments.len() == 1,
        PathKind::Collection => !segments.len().is_multiple_of(2),
        PathKind::Document => segments.len().is_multiple_of(2),
    };
    if !count_ok || segments.iter().any(|s| s.is_empty()) {
        let expected = match kind {
            PathKind::CollectionId => "a collection id without '/'",
            PathKind::Collection => "a relative collection path ending in a collection id",
            PathKind::Document => "a relative document path with an even number of segments",
        };
        return Err(FireqlError::Unsupported(format!(
            "Invalid path `{raw}`: expected {expected}"
        )));
    }
    Ok(segments)
}

pub fn parse_collection_relative_path(raw: &str) -> Result<(String, Option<String>)> {
    let segments = split_path(raw, PathKind::Collection)?;
    let collection_id = segments.last().unwrap().to_string();
    let parent_path = if segments.len() == 1 {
        None
    } else {
        Some(segments[..segments.len() - 1].join("/"))
    };
    Ok((collection_id, parent_path))
}

/// Builds a Firestore field path, backtick-quoting segments that are not
/// simple identifiers so that `first-name` or a literal `a.b` key stay one
/// segment.
pub(crate) fn field_path<'a>(segments: impl IntoIterator<Item = &'a str>) -> String {
    segments
        .into_iter()
        .map(|segment| {
            let mut chars = segment.chars();
            let simple = chars
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
            if simple {
                segment.to_string()
            } else {
                let escaped = segment.replace('\\', "\\\\").replace('`', "\\`");
                format!("`{escaped}`")
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Inverse of [`field_path`], for evaluating paths against fetched documents.
pub(crate) fn field_path_segments(path: &str) -> Vec<String> {
    let mut segments = vec![String::new()];
    let mut chars = path.chars();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        match c {
            '`' => quoted = !quoted,
            '\\' if quoted => segments.last_mut().unwrap().extend(chars.next()),
            '.' if !quoted => segments.push(String::new()),
            c => segments.last_mut().unwrap().push(c),
        }
    }
    segments
}
