//! FROM 句の解析。コレクション指定（`collection()` / `collection_group()` /
//! 単純名・サブコレクションパス）と JOIN ON 句を CollectionSpec / JoinSpec へ
//! 変換する。

use super::super::{field_path_owned, split_path, CollectionSpec, JoinSpec, JoinType, PathKind};
use crate::error::{FireqlError, Result};
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, ObjectName, ObjectNamePart, TableFactor, TableObject,
    TableWithJoins,
};

pub(in crate::sql) fn parse_table_with_joins(
    table: TableWithJoins,
) -> Result<(CollectionSpec, Option<String>)> {
    let TableWithJoins { relation, joins } = table;
    if !joins.is_empty() {
        return Err(FireqlError::Unsupported(
            "JOIN is not supported".to_string(),
        ));
    }
    parse_table_factor_with_alias(relation)
}

pub(in crate::sql) fn parse_table_with_joins_for_select(
    table: TableWithJoins,
) -> Result<(CollectionSpec, Option<String>, Vec<JoinSpec>)> {
    let TableWithJoins { relation, joins } = table;
    let (collection, alias) = parse_table_factor_with_alias(relation)?;
    let mut join_specs = Vec::with_capacity(joins.len());
    // Chained JOIN では 2 つ目以降の JOIN の ON 句が、先頭テーブルだけでなく
    // それまでに結合した右側テーブル (別名またはコレクション名) を参照し得る。
    // 左右の入れ替え判定に使うため、先行テーブル名の一覧を保持する。
    let mut preceding_names: Vec<String> = Vec::with_capacity(joins.len() + 1);
    preceding_names.push(
        alias
            .clone()
            .unwrap_or_else(|| collection.collection_id.clone()),
    );

    for join in joins {
        let (join_type, on_expr) = match join.join_operator {
            sqlparser::ast::JoinOperator::Join(sqlparser::ast::JoinConstraint::On(on_expr))
            | sqlparser::ast::JoinOperator::Inner(sqlparser::ast::JoinConstraint::On(on_expr)) => {
                (JoinType::Inner, on_expr)
            }
            sqlparser::ast::JoinOperator::LeftOuter(sqlparser::ast::JoinConstraint::On(
                on_expr,
            )) => (JoinType::Left, on_expr),
            sqlparser::ast::JoinOperator::Left(sqlparser::ast::JoinConstraint::On(on_expr)) => {
                (JoinType::Left, on_expr)
            }
            _ => {
                return Err(FireqlError::Unsupported(
                    "Only INNER JOIN and LEFT JOIN are supported".to_string(),
                ))
            }
        };

        let (right_collection, right_alias) = parse_table_factor_with_alias(join.relation)?;
        let (first_qualifier, first_field, second_qualifier, second_field) =
            parse_join_on_expr(on_expr)?;

        // JoinSpec 構築時に right_collection がムーブされるため、先行テーブル
        // 一覧へ登録する名前は先に所有権を持たせておく。
        let right_name = right_alias
            .as_deref()
            .unwrap_or(&right_collection.collection_id)
            .to_string();
        if preceding_names.contains(&right_name) {
            return Err(FireqlError::Unsupported(format!(
                "Duplicate table name or alias in JOIN: {right_name}"
            )));
        }
        let is_preceding_name = |name: &str| preceding_names.iter().any(|p| p == name);

        let (left_alias_on, left_field, right_alias_on, right_field) =
            match (&first_qualifier, &second_qualifier) {
                // ON 句の左辺が右側テーブルで右辺が先行テーブルを指す場合は入れ替える。
                // (例: `... JOIN t3 ON t3.t2_id = t2.id`)
                (Some(fq), Some(sq)) if fq.as_str() == right_name && is_preceding_name(sq) => {
                    (second_qualifier, second_field, first_qualifier, first_field)
                }
                (Some(fq), None) if fq.as_str() == right_name => {
                    (second_qualifier, second_field, first_qualifier, first_field)
                }
                (None, Some(sq)) if is_preceding_name(sq) => {
                    (second_qualifier, second_field, first_qualifier, first_field)
                }
                _ => (first_qualifier, first_field, second_qualifier, second_field),
            };
        if let Some(q) = left_alias_on.as_deref().filter(|q| !is_preceding_name(q)) {
            return Err(FireqlError::Unsupported(format!(
                "JOIN ON clause must reference a preceding table on one side, got: {q}"
            )));
        }
        if let Some(q) = right_alias_on.as_deref().filter(|q| *q != right_name) {
            return Err(FireqlError::Unsupported(format!(
                "JOIN ON clause must reference the joined table `{right_name}` on one side, got: {q}"
            )));
        }
        // Document names are built under a single parent path, which a collection group lacks.
        if right_collection.is_group && right_field == "__name__" {
            return Err(FireqlError::Unsupported(
                "JOIN on __name__ of collection_group() is not supported".to_string(),
            ));
        }

        join_specs.push(JoinSpec {
            join_type,
            collection: right_collection,
            left_field,
            right_field,
            left_alias: left_alias_on.or_else(|| alias.clone()),
            right_alias: right_alias_on.or(right_alias),
        });

        preceding_names.push(right_name);
    }

    Ok((collection, alias, join_specs))
}

fn parse_table_factor_with_alias(factor: TableFactor) -> Result<(CollectionSpec, Option<String>)> {
    match factor {
        TableFactor::Table {
            name,
            alias,
            args,
            sample,
            with_hints,
            ..
        } => {
            super::reject_unsupported_clauses(&[
                (sample.is_some(), "TABLESAMPLE"),
                (!with_hints.is_empty(), "Table hints"),
                (
                    alias.as_ref().is_some_and(|a| !a.columns.is_empty()),
                    "Table alias column list",
                ),
            ])?;
            let alias_str = alias.map(|a| a.name.value);
            if let Some(tfa) = args {
                let func_name = object_name_to_string(&name);
                if func_name.eq_ignore_ascii_case("collection_group") {
                    let spec = parse_collection_group_args(tfa.args)?;
                    return Ok((spec, alias_str));
                }
                if func_name.eq_ignore_ascii_case("collection") {
                    let spec = parse_collection_args(tfa.args)?;
                    return Ok((spec, alias_str));
                }
                return Err(FireqlError::Unsupported(format!(
                    "Table-valued functions are not supported: {func_name}"
                )));
            }

            let collection = parse_object_name(name)?;
            Ok((collection, alias_str))
        }
        other => Err(FireqlError::Unsupported(format!(
            "Unsupported FROM source: {other}"
        ))),
    }
}

fn parse_join_on_expr(expr: Expr) -> Result<(Option<String>, String, Option<String>, String)> {
    match expr {
        Expr::BinaryOp { left, op, right } => {
            if !matches!(op, sqlparser::ast::BinaryOperator::Eq) {
                return Err(FireqlError::Unsupported(
                    "Only equality conditions are supported in JOIN ON clause".to_string(),
                ));
            }
            let (left_table, left_field) = parse_compound_ident_expr(*left)?;
            let (right_table, right_field) = parse_compound_ident_expr(*right)?;
            Ok((left_table, left_field, right_table, right_field))
        }
        _ => Err(FireqlError::Unsupported(
            "Only equality conditions are supported in JOIN ON clause".to_string(),
        )),
    }
}

fn parse_compound_ident_expr(expr: Expr) -> Result<(Option<String>, String)> {
    let unsupported = || {
        FireqlError::Unsupported(
            "JOIN ON clause requires field references in the form table.field or field".to_string(),
        )
    };
    match expr {
        Expr::CompoundIdentifier(idents) => {
            let mut idents = idents.into_iter();
            match (idents.next(), idents.next(), idents.next()) {
                (Some(first), Some(second), None) => Ok((Some(first.value), second.value)),
                _ => Err(unsupported()),
            }
        }
        Expr::Identifier(ident) => Ok((None, ident.value)),
        _ => Err(unsupported()),
    }
}

/// Extracts the single string argument of `collection()` / `collection_group()`,
/// accepting either a string literal (`'posts'`) or a bare identifier (`posts`).
fn collection_function_arg(args: Vec<FunctionArg>, context: &str) -> Result<String> {
    let Ok([arg]) = <[FunctionArg; 1]>::try_from(args) else {
        return Err(FireqlError::Unsupported(format!(
            "{context} expects exactly one argument"
        )));
    };
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => match expr {
            Expr::Value(vws) => super::expr_to_string_literal(Expr::Value(vws), context),
            Expr::Identifier(ident) => Ok(ident.value),
            other => Err(FireqlError::Unsupported(format!(
                "{context} expects a string literal or identifier, got: {other}"
            ))),
        },
        _ => Err(FireqlError::Unsupported(format!(
            "{context} expects a single unnamed argument"
        ))),
    }
}

fn parse_collection_group_args(args: Vec<FunctionArg>) -> Result<CollectionSpec> {
    let collection_id = collection_function_arg(args, "collection_group()")?;
    split_path(&collection_id, PathKind::CollectionId)?;
    Ok(CollectionSpec {
        collection_id,
        parent_path: None,
        is_group: true,
    })
}

pub(in crate::sql) fn parse_collection_args(args: Vec<FunctionArg>) -> Result<CollectionSpec> {
    let raw = collection_function_arg(args, "collection()")?;
    let (collection_id, parent_path) = super::super::parse_collection_relative_path(&raw)?;
    Ok(CollectionSpec {
        collection_id,
        parent_path,
        is_group: false,
    })
}

fn parse_object_name(name: ObjectName) -> Result<CollectionSpec> {
    let mut parts = name.0.into_iter();
    let Some(first) = parts.next() else {
        return Err(FireqlError::Unsupported(
            "Only simple collection names are supported".to_string(),
        ));
    };
    if parts.next().is_some() {
        return Err(FireqlError::Unsupported(
            "Only simple collection names are supported".to_string(),
        ));
    }
    let ObjectNamePart::Identifier(ident) = first else {
        return Err(FireqlError::Unsupported(
            "Only simple collection names are supported".to_string(),
        ));
    };
    split_path(&ident.value, PathKind::CollectionId)?;
    Ok(CollectionSpec {
        collection_id: ident.value,
        parent_path: None,
        is_group: false,
    })
}

pub(in crate::sql) fn parse_insert_target(target: TableObject) -> Result<CollectionSpec> {
    match target {
        TableObject::TableName(name) => parse_object_name(name),
        TableObject::TableFunction(function) => {
            let name = object_name_to_string(&function.name);
            if !name.eq_ignore_ascii_case("collection") {
                return Err(FireqlError::Unsupported(format!(
                    "Unsupported INSERT target function: {name}"
                )));
            }
            let args = super::into_function_arg_list(function.args)?;
            parse_collection_args(args)
        }
        TableObject::TableQuery(_) => Err(FireqlError::Unsupported(
            "INSERT target sub-query is not supported".to_string(),
        )),
    }
}

pub(in crate::sql) fn object_name_to_string(name: &ObjectName) -> String {
    let mut out = String::new();
    let mut first = true;
    for part in &name.0 {
        if let ObjectNamePart::Identifier(ident) = part {
            if !first {
                out.push('.');
            }
            first = false;
            out.push_str(&ident.value);
        }
    }
    out
}

pub(in crate::sql) fn object_name_to_field_path(name: ObjectName) -> String {
    field_path_owned(name.0.into_iter().filter_map(|part| match part {
        ObjectNamePart::Identifier(ident) => Some(ident.value),
        ObjectNamePart::Function(_) => None,
    }))
}
