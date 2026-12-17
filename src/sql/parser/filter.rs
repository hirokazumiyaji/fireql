//! WHERE 句・値式の解析。フィルタ式、配列関数フィルタ、リテラル、
//! ref()/timestamp()/CURRENT_TIMESTAMP などの値関数を扱う。

use super::super::{field_path_owned, CompareOp, FilterExpr, SqlValue, UnaryOp};
use crate::error::{FireqlError, Result};
use chrono::{DateTime, Utc};
use serde_json::Value as JsonValue;
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, InTarget, Value,
};

pub(in crate::sql) fn parse_filter_expr(expr: Expr) -> Result<FilterExpr> {
    match expr {
        Expr::Function(function) => parse_filter_function(function),
        Expr::BinaryOp { left, op, right } => match &op {
            BinaryOperator::And => {
                let left = parse_filter_expr(*left)?;
                let right = parse_filter_expr(*right)?;
                Ok(merge_filters(FilterExpr::And(vec![left, right])))
            }
            BinaryOperator::Or => {
                let left = parse_filter_expr(*left)?;
                let right = parse_filter_expr(*right)?;
                Ok(merge_filters(FilterExpr::Or(vec![left, right])))
            }
            _ => {
                let op = compare_op(&op).ok_or_else(|| {
                    FireqlError::Unsupported(format!("Unsupported binary operator: {op}"))
                })?;
                let field = parse_field_expr(*left)?;
                let value = parse_comparison_value(*right)?;
                Ok(FilterExpr::Compare { field, op, value })
            }
        },
        Expr::In {
            expr,
            target: InTarget::List(list),
            negated,
            global: false,
        } => {
            let field = parse_field_expr(*expr)?;
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                values.push(parse_comparison_value(item)?);
            }
            Ok(FilterExpr::InList {
                field,
                values,
                negated,
            })
        }
        Expr::IsNull(expr) => {
            let field = parse_field_expr(*expr)?;
            Ok(FilterExpr::Unary {
                field,
                op: UnaryOp::IsNull,
            })
        }
        Expr::IsNotNull(expr) => {
            let field = parse_field_expr(*expr)?;
            Ok(FilterExpr::Unary {
                field,
                op: UnaryOp::IsNotNull,
            })
        }
        Expr::Nested(expr) => parse_filter_expr(*expr),
        other => Err(FireqlError::Unsupported(format!(
            "Unsupported WHERE expression: {other}"
        ))),
    }
}

fn compare_op(op: &BinaryOperator) -> Option<CompareOp> {
    match op {
        BinaryOperator::Eq => Some(CompareOp::Eq),
        BinaryOperator::NotEq => Some(CompareOp::NotEq),
        BinaryOperator::Lt => Some(CompareOp::Lt),
        BinaryOperator::LtEq => Some(CompareOp::LtEq),
        BinaryOperator::Gt => Some(CompareOp::Gt),
        BinaryOperator::GtEq => Some(CompareOp::GtEq),
        _ => None,
    }
}

/// Comparing with NULL is never true in SQL, but Firestore would treat it as a
/// null-equality filter, so it is rejected in favor of `IS [NOT] NULL`.
fn parse_comparison_value(expr: Expr) -> Result<SqlValue> {
    let value = parse_value_expr(expr)?;
    if matches!(value, SqlValue::Literal(JsonValue::Null)) {
        return Err(FireqlError::InvalidQuery(
            "Comparison with NULL is not supported; use IS NULL or IS NOT NULL".to_string(),
        ));
    }
    Ok(value)
}

fn parse_filter_function(function: sqlparser::ast::Function) -> Result<FilterExpr> {
    super::reject_function_modifiers(&function, "WHERE function")?;

    let name = super::object_name_to_string(&function.name);
    let name_lower = name.to_ascii_lowercase();
    let args = parse_function_args(function.args)?;

    match name_lower.as_str() {
        "array_contains" => {
            let Ok([field_expr, value_expr]) = <[Expr; 2]>::try_from(args) else {
                return Err(FireqlError::Unsupported(
                    "array_contains(field, value) expects 2 arguments".to_string(),
                ));
            };
            let field = parse_field_expr(field_expr)?;
            let value = parse_value_expr(value_expr)?;
            Ok(FilterExpr::ArrayContains { field, value })
        }
        "array_contains_any" => {
            let mut args = args.into_iter();
            let (Some(field_expr), Some(first_value)) = (args.next(), args.next()) else {
                return Err(FireqlError::Unsupported(
                    "array_contains_any(field, values...) expects at least 2 arguments".to_string(),
                ));
            };
            let rest: Vec<Expr> = args.collect();
            let field = parse_field_expr(field_expr)?;
            let values = if rest.is_empty() {
                parse_value_list_expr(first_value)?
            } else {
                std::iter::once(first_value)
                    .chain(rest)
                    .map(parse_value_expr)
                    .collect::<Result<Vec<_>>>()?
            };
            Ok(FilterExpr::ArrayContainsAny { field, values })
        }
        _ => Err(FireqlError::Unsupported(format!(
            "Unsupported function in WHERE: {name}"
        ))),
    }
}

fn parse_function_args(args: FunctionArguments) -> Result<Vec<Expr>> {
    let arg_list = super::into_function_arg_list(args)?;
    arg_list
        .into_iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
            _ => Err(FireqlError::Unsupported(
                "Only unnamed function arguments are supported".to_string(),
            )),
        })
        .collect()
}

fn parse_value_list_expr(expr: Expr) -> Result<Vec<SqlValue>> {
    match expr {
        Expr::Array(array) => array.elem.into_iter().map(parse_value_expr).collect(),
        Expr::Tuple(items) => items.into_iter().map(parse_value_expr).collect(),
        other => Ok(vec![parse_value_expr(other)?]),
    }
}

/// Flattens nested same-operator composites produced by left-associative
/// parsing (`a AND b AND c` becomes `And([a, b, c])`, not `And([And([a,b]),c])`).
fn merge_filters(expr: FilterExpr) -> FilterExpr {
    match expr {
        FilterExpr::And(filters) => {
            let mut merged = Vec::new();
            for f in filters {
                match f {
                    FilterExpr::And(inner) => merged.extend(inner),
                    other => merged.push(other),
                }
            }
            FilterExpr::And(merged)
        }
        FilterExpr::Or(filters) => {
            let mut merged = Vec::new();
            for f in filters {
                match f {
                    FilterExpr::Or(inner) => merged.extend(inner),
                    other => merged.push(other),
                }
            }
            FilterExpr::Or(merged)
        }
        other => other,
    }
}

pub(in crate::sql) fn parse_field_expr(expr: Expr) -> Result<String> {
    match expr {
        Expr::Identifier(ident) => Ok(field_path_owned([ident.value])),
        Expr::CompoundIdentifier(idents) => Ok(field_path_owned(
            idents.into_iter().map(|ident| ident.value),
        )),
        other => Err(FireqlError::Unsupported(format!(
            "Unsupported field expression: {other}"
        ))),
    }
}

pub(in crate::sql) fn parse_value_expr(expr: Expr) -> Result<SqlValue> {
    match expr {
        Expr::Value(vws) => Ok(SqlValue::Literal(parse_value(vws.value)?)),
        Expr::Function(function) => parse_value_function(function),
        Expr::Identifier(ident) => {
            if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("current_timestamp")
            {
                Ok(SqlValue::CurrentTimestamp)
            } else {
                Err(FireqlError::Unsupported(format!(
                    "Unsupported identifier in value expression: {ident}"
                )))
            }
        }
        Expr::UnaryOp { op, expr } => match op {
            sqlparser::ast::UnaryOperator::Minus => match *expr {
                Expr::Value(vws) => match vws.value {
                    Value::Number(num, _) => {
                        let with_sign = format!("-{num}");
                        Ok(SqlValue::Literal(parse_numeric(&with_sign)?))
                    }
                    _ => Err(FireqlError::Unsupported(
                        "Unary minus only supported for numeric literals".to_string(),
                    )),
                },
                _ => Err(FireqlError::Unsupported(
                    "Unary minus only supported for numeric literals".to_string(),
                )),
            },
            _ => Err(FireqlError::Unsupported(
                "Only unary minus is supported for values".to_string(),
            )),
        },
        other => Err(FireqlError::Unsupported(format!(
            "Unsupported value expression: {other}"
        ))),
    }
}

fn parse_value_function(function: sqlparser::ast::Function) -> Result<SqlValue> {
    super::reject_function_modifiers(&function, "Value function")?;
    let name = super::object_name_to_string(&function.name);
    let name_lower = name.to_ascii_lowercase();
    let args = parse_function_args(function.args)?;

    match name_lower.as_str() {
        "ref" | "reference" => {
            let Ok([arg]) = <[Expr; 1]>::try_from(args) else {
                return Err(FireqlError::Unsupported(
                    "ref(path) expects exactly one argument".to_string(),
                ));
            };
            let path = super::expr_to_string_literal(arg, "ref(path)")?;
            Ok(SqlValue::Reference(path))
        }
        "timestamp" => {
            let Ok([arg]) = <[Expr; 1]>::try_from(args) else {
                return Err(FireqlError::Unsupported(
                    "timestamp(value) expects exactly one argument".to_string(),
                ));
            };
            let value = super::expr_to_string_literal(arg, "timestamp(value)")?;
            let parsed = DateTime::parse_from_rfc3339(&value)
                .map_err(|e| FireqlError::InvalidQuery(format!("Invalid timestamp: {e}")))?;
            Ok(SqlValue::Timestamp(parsed.with_timezone(&Utc)))
        }
        "current_timestamp" => {
            if !args.is_empty() {
                return Err(FireqlError::Unsupported(
                    "CURRENT_TIMESTAMP expects no arguments".to_string(),
                ));
            }
            Ok(SqlValue::CurrentTimestamp)
        }
        _ => Err(FireqlError::Unsupported(format!(
            "Unsupported function in value expression: {name}"
        ))),
    }
}

fn parse_value(value: Value) -> Result<JsonValue> {
    match value {
        Value::SingleQuotedString(s) => Ok(JsonValue::String(s)),
        Value::Number(num, _) => parse_numeric(&num),
        Value::Boolean(b) => Ok(JsonValue::Bool(b)),
        Value::Null => Ok(JsonValue::Null),
        other => Err(FireqlError::Unsupported(format!(
            "Unsupported literal: {other}"
        ))),
    }
}

pub(in crate::sql) fn parse_numeric(input: &str) -> Result<JsonValue> {
    if input.contains(['.', 'e', 'E']) {
        let float = input
            .parse::<f64>()
            .map_err(|_| FireqlError::Unsupported(format!("Invalid float literal: {input}")))?;
        serde_json::Number::from_f64(float)
            .map(JsonValue::Number)
            .ok_or_else(|| FireqlError::Unsupported(format!("Invalid float literal: {input}")))
    } else {
        input
            .parse::<i64>()
            .map(|int| JsonValue::Number(int.into()))
            .map_err(|_| {
                FireqlError::Unsupported(format!(
                    "Integer literal must fit in a signed 64-bit integer: {input}"
                ))
            })
    }
}
