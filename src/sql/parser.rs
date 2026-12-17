//! SQL 文の解析エントリポイント。ステートメントレベルの構造（SELECT / UPDATE /
//! DELETE / INSERT SELECT）と射影・ORDER BY・LIMIT を扱い、フィルタ/値式は
//! `filter` モジュール、FROM/JOIN は `table` モジュールに委譲する。

mod filter;
mod table;

use super::{
    field_path, field_path_segments, Aggregation, AggregationExpr, CollectionSpec, DeleteStatement,
    FilterExpr, InsertSelectStatement, OrderBy, OrderDirection, SelectProjection, SelectStatement,
    SqlValue, StatementAst, UpdateStatement,
};
use crate::error::{FireqlError, Result};
use sqlparser::ast::{
    AssignmentTarget, Distinct, Expr, FromTable, FunctionArgExpr, FunctionArguments, OrderByExpr,
    OrderByKind, OrderBySort, Query, Select, SelectItem, SetExpr, Statement, Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use table::{object_name_to_field_path, object_name_to_string};

pub(super) use filter::{parse_field_expr, parse_value_expr};
pub(super) use table::{
    parse_collection_args, parse_insert_target, parse_table_with_joins,
    parse_table_with_joins_for_select,
};

pub(super) fn reject_function_modifiers(
    function: &sqlparser::ast::Function,
    context: &str,
) -> Result<()> {
    let has_list_modifiers = matches!(
        &function.args,
        FunctionArguments::List(list)
            if list.duplicate_treatment.is_some() || !list.clauses.is_empty()
    );
    if has_list_modifiers
        || !matches!(function.parameters, FunctionArguments::None)
        || !function.within_group.is_empty()
        || function.null_treatment.is_some()
        || function.filter.is_some()
        || function.over.is_some()
    {
        return Err(FireqlError::Unsupported(format!(
            "{context} modifiers are not supported"
        )));
    }
    Ok(())
}

/// Rejects clauses that sqlparser accepts but fireql does not translate, so
/// they can never be silently dropped (e.g. DELETE USING or TOP would
/// otherwise change the statement's semantics without warning).
fn reject_unsupported_clauses(clauses: &[(bool, &str)]) -> Result<()> {
    if let Some((_, clause)) = clauses.iter().find(|(present, _)| *present) {
        return Err(FireqlError::Unsupported(format!(
            "{clause} is not supported"
        )));
    }
    Ok(())
}

pub(super) fn expr_to_string_literal(expr: Expr, context: &str) -> Result<String> {
    match expr {
        Expr::Value(vws) => match vws.value {
            Value::SingleQuotedString(s) => Ok(s),
            _ => Err(FireqlError::Unsupported(format!(
                "{context} expects a string literal"
            ))),
        },
        _ => Err(FireqlError::Unsupported(format!(
            "{context} expects a string literal"
        ))),
    }
}

pub(super) fn into_function_arg_list(
    args: FunctionArguments,
) -> Result<Vec<sqlparser::ast::FunctionArg>> {
    match args {
        FunctionArguments::List(list) => Ok(list.args),
        FunctionArguments::None => Ok(Vec::new()),
        _ => Err(FireqlError::Unsupported(
            "Subquery function arguments are not supported".to_string(),
        )),
    }
}

pub fn parse_sql(input: &str) -> Result<StatementAst> {
    if let Some(stmt) = super::rewrite::try_parse_insert_collection_function(input)? {
        return Ok(stmt);
    }

    let dialect = GenericDialect {};
    let mut statements =
        Parser::parse_sql(&dialect, input).map_err(|e| FireqlError::SqlParse(e.to_string()))?;

    if statements.len() != 1 {
        return Err(FireqlError::Unsupported(
            "Only a single SQL statement is supported".to_string(),
        ));
    }

    let stmt = statements.remove(0);
    match stmt {
        Statement::Query(query) => parse_query(*query),
        Statement::Update(update) => {
            reject_unsupported_clauses(&[
                (!update.optimizer_hints.is_empty(), "optimizer hints"),
                (update.from.is_some(), "UPDATE ... FROM"),
                (update.returning.is_some(), "RETURNING"),
                (update.output.is_some(), "OUTPUT"),
                (update.or.is_some(), "UPDATE OR ..."),
            ])?;
            let (collection, alias) = parse_table_with_joins(update.table)?;
            let qualifier = table_qualifier(&collection, alias.as_deref());
            let mut filter = update
                .selection
                .map(filter::parse_filter_expr)
                .transpose()?
                .ok_or(FireqlError::MissingWhere)?;
            strip_filter_qualifier(&mut filter, qualifier);
            let assignments = parse_assignments(update.assignments, qualifier)?;
            let (order_by, limit) =
                parse_order_and_limit_from_query_parts(update.order_by, update.limit, qualifier)?;
            Ok(StatementAst::Update(UpdateStatement {
                collection,
                assignments,
                filter,
                order_by,
                limit,
            }))
        }
        Statement::Delete(delete) => {
            reject_unsupported_clauses(&[
                (!delete.optimizer_hints.is_empty(), "optimizer hints"),
                (!delete.tables.is_empty(), "Multi-table DELETE"),
                (delete.using.is_some(), "USING"),
                (delete.returning.is_some(), "RETURNING"),
                (delete.output.is_some(), "OUTPUT"),
            ])?;
            let from = match delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
            };
            let Ok([table]) = <[sqlparser::ast::TableWithJoins; 1]>::try_from(from) else {
                return Err(FireqlError::Unsupported(
                    "Only one FROM source is supported in DELETE".to_string(),
                ));
            };
            let (collection, alias) = parse_table_with_joins(table)?;
            let qualifier = table_qualifier(&collection, alias.as_deref());
            let mut filter = delete
                .selection
                .map(filter::parse_filter_expr)
                .transpose()?
                .ok_or(FireqlError::MissingWhere)?;
            strip_filter_qualifier(&mut filter, qualifier);
            let (order_by, limit) =
                parse_order_and_limit_from_query_parts(delete.order_by, delete.limit, qualifier)?;
            Ok(StatementAst::Delete(DeleteStatement {
                collection,
                filter,
                order_by,
                limit,
            }))
        }
        Statement::Insert(insert) => parse_insert_select(insert, None),
        other => Err(FireqlError::Unsupported(format!(
            "Unsupported statement: {other}"
        ))),
    }
}

pub(super) fn parse_insert_select(
    insert: sqlparser::ast::Insert,
    collection_override: Option<CollectionSpec>,
) -> Result<StatementAst> {
    if !insert.into || insert.has_table_keyword {
        return Err(FireqlError::Unsupported(
            "Only INSERT INTO ... SELECT is supported".to_string(),
        ));
    }
    reject_unsupported_clauses(&[
        (!insert.optimizer_hints.is_empty(), "optimizer hints"),
        (insert.or.is_some(), "INSERT OR ..."),
        (insert.ignore, "INSERT IGNORE"),
        (insert.table_alias.is_some(), "INSERT target alias"),
        (insert.overwrite, "INSERT OVERWRITE"),
        (insert.partitioned.is_some(), "PARTITION"),
        (!insert.after_columns.is_empty(), "AFTER columns"),
        (!insert.assignments.is_empty(), "INSERT ... SET"),
        (insert.on.is_some(), "ON CONFLICT/ON DUPLICATE KEY"),
        (insert.returning.is_some(), "RETURNING"),
        (insert.output.is_some(), "OUTPUT"),
        (insert.replace_into, "REPLACE INTO"),
        (insert.priority.is_some(), "insert priority"),
        (insert.insert_alias.is_some(), "insert alias"),
        (insert.settings.is_some(), "SETTINGS"),
        (insert.format_clause.is_some(), "FORMAT"),
    ])?;

    let collection = match collection_override {
        Some(collection) => collection,
        None => parse_insert_target(insert.table)?,
    };
    if collection.is_group {
        return Err(FireqlError::Unsupported(
            "collection_group() is not supported as INSERT target".to_string(),
        ));
    }

    let source = insert.source.ok_or_else(|| {
        FireqlError::Unsupported("Only INSERT INTO ... SELECT is supported".to_string())
    })?;
    let source = match parse_query(*source)? {
        StatementAst::Select(select) => select,
        _ => {
            return Err(FireqlError::Unsupported(
                "INSERT source must be a SELECT query".to_string(),
            ))
        }
    };

    if source.collection.is_group {
        return Err(FireqlError::Unsupported(
            "collection_group() is not supported in INSERT SELECT".to_string(),
        ));
    }
    if !source.joins.is_empty() {
        return Err(FireqlError::Unsupported(
            "JOIN is not supported in INSERT SELECT".to_string(),
        ));
    }
    let columns = if insert.columns.is_empty() {
        None
    } else {
        Some(
            insert
                .columns
                .into_iter()
                .map(object_name_to_field_path)
                .collect::<Vec<_>>(),
        )
    };
    validate_insert_select_projection(columns.as_deref(), &source.projection)?;

    Ok(StatementAst::InsertSelect(InsertSelectStatement {
        collection,
        columns,
        source,
    }))
}

fn validate_insert_select_projection(
    columns: Option<&[String]>,
    projection: &SelectProjection,
) -> Result<()> {
    // `INSERT INTO collection("a/b") ...` parses as a column list on a
    // collection named `collection`; reject it instead of writing there.
    if let Some(column) = columns.into_iter().flatten().find(|c| c.contains('/')) {
        return Err(FireqlError::Unsupported(format!(
            "INSERT destination column `{column}` cannot contain '/'; use collection('path') for a collection path"
        )));
    }
    match (columns, projection) {
        (None, SelectProjection::All) => Ok(()),
        (None, SelectProjection::Fields(_)) => Err(FireqlError::Unsupported(
            "INSERT SELECT without destination columns requires SELECT *".to_string(),
        )),
        (None, SelectProjection::Aggregations(_))
        | (Some(_), SelectProjection::Aggregations(_)) => Err(FireqlError::Unsupported(
            "Aggregation is not supported in INSERT SELECT".to_string(),
        )),
        (Some(columns), SelectProjection::All) => {
            if columns.is_empty() {
                return Err(FireqlError::Unsupported(
                    "INSERT destination columns cannot be empty".to_string(),
                ));
            }
            Err(FireqlError::Unsupported(
                "INSERT SELECT with destination columns requires explicit SELECT fields"
                    .to_string(),
            ))
        }
        (Some(columns), SelectProjection::Fields(fields)) => {
            if columns.is_empty() {
                return Err(FireqlError::Unsupported(
                    "INSERT destination columns cannot be empty".to_string(),
                ));
            }
            if columns.len() != fields.len() {
                return Err(FireqlError::Unsupported(
                    "INSERT destination columns must match SELECT field count".to_string(),
                ));
            }
            for (idx, column) in columns.iter().enumerate() {
                if column == "__name__" && fields.get(idx).map(String::as_str) != Some("__name__") {
                    return Err(FireqlError::Unsupported(
                        "__name__ destination column requires __name__ at the same SELECT field position"
                            .to_string(),
                    ));
                }
            }
            Ok(())
        }
    }
}

fn parse_query(query: Query) -> Result<StatementAst> {
    reject_unsupported_clauses(&[
        (query.with.is_some(), "WITH (CTE)"),
        (query.fetch.is_some(), "FETCH"),
        (!query.locks.is_empty(), "FOR UPDATE/FOR SHARE"),
        (query.for_clause.is_some(), "FOR XML/JSON/BROWSE"),
        (query.settings.is_some(), "SETTINGS"),
        (query.format_clause.is_some(), "FORMAT"),
        (!query.pipe_operators.is_empty(), "Pipe operators"),
    ])?;

    let order_by_exprs = match query.order_by {
        Some(order_by) => match order_by.kind {
            OrderByKind::Expressions(_) if order_by.interpolate.is_some() => {
                return Err(FireqlError::Unsupported(
                    "INTERPOLATE is not supported".to_string(),
                ))
            }
            OrderByKind::Expressions(exprs) => exprs,
            OrderByKind::All(_) => {
                return Err(FireqlError::Unsupported(
                    "ORDER BY ALL is not supported".to_string(),
                ))
            }
        },
        None => vec![],
    };

    let limit_expr = match query.limit_clause {
        Some(sqlparser::ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => {
            reject_unsupported_clauses(&[
                (offset.is_some(), "OFFSET"),
                (!limit_by.is_empty(), "LIMIT BY"),
            ])?;
            limit
        }
        Some(sqlparser::ast::LimitClause::OffsetCommaLimit { .. }) => {
            return Err(FireqlError::Unsupported(
                "OFFSET is not supported".to_string(),
            ));
        }
        None => None,
    };

    match *query.body {
        SetExpr::Select(select) => parse_select(*select, order_by_exprs, limit_expr),
        other => Err(FireqlError::Unsupported(format!(
            "Only SELECT is supported in queries. Found: {other}"
        ))),
    }
}

fn parse_select(
    mut select: Select,
    order_by_exprs: Vec<OrderByExpr>,
    limit_expr: Option<Expr>,
) -> Result<StatementAst> {
    reject_unsupported_clauses(&[
        (
            matches!(select.distinct, Some(Distinct::Distinct | Distinct::On(_))),
            "DISTINCT",
        ),
        (select.top.is_some(), "TOP"),
        (select.having.is_some(), "HAVING"),
        (select.qualify.is_some(), "QUALIFY"),
        (select.prewhere.is_some(), "PREWHERE"),
        (select.into.is_some(), "SELECT INTO"),
        (select.exclude.is_some(), "EXCLUDE"),
        (!select.optimizer_hints.is_empty(), "optimizer hints"),
        (select.select_modifiers.is_some(), "SELECT modifiers"),
        (select.value_table_mode.is_some(), "SELECT AS STRUCT/VALUE"),
        (!select.lateral_views.is_empty(), "LATERAL VIEW"),
        (!select.connect_by.is_empty(), "CONNECT BY"),
        (!select.cluster_by.is_empty(), "CLUSTER BY"),
        (!select.distribute_by.is_empty(), "DISTRIBUTE BY"),
        (!select.sort_by.is_empty(), "SORT BY"),
        (!select.named_window.is_empty(), "WINDOW"),
    ])?;
    if !matches!(select.group_by, sqlparser::ast::GroupByExpr::Expressions(ref exprs, _) if exprs.is_empty())
    {
        return Err(FireqlError::Unsupported(
            "GROUP BY is not supported".to_string(),
        ));
    }

    if select.from.len() != 1 {
        return Err(FireqlError::Unsupported(
            "Only one FROM source is supported".to_string(),
        ));
    }

    let table = select.from.remove(0);
    let (collection, alias, joins) = parse_table_with_joins_for_select(table)?;
    let qualifier = table_qualifier(&collection, alias.as_deref());
    // JOIN rows keep alias-prefixed keys, so a JOIN projection must stay qualified.
    let projection = parse_projection(select.projection, joins.is_empty().then_some(qualifier))?;

    if !joins.is_empty() && matches!(projection, SelectProjection::Aggregations(_)) {
        return Err(FireqlError::Unsupported(
            "Aggregation with JOIN is not supported".to_string(),
        ));
    }

    let mut filter = select
        .selection
        .map(filter::parse_filter_expr)
        .transpose()?;
    if let Some(filter) = &mut filter {
        strip_filter_qualifier(filter, qualifier);
    }
    let (order_by, limit) =
        parse_order_and_limit_from_query_parts(order_by_exprs, limit_expr, qualifier)?;

    if !joins.is_empty() && !order_by.is_empty() {
        return Err(FireqlError::Unsupported(
            "ORDER BY is not supported with JOIN".to_string(),
        ));
    }
    if !joins.is_empty() && limit.is_some() {
        return Err(FireqlError::Unsupported(
            "LIMIT is not supported with JOIN".to_string(),
        ));
    }

    if let Some(filter) = &filter {
        let right_names: Vec<&str> = joins
            .iter()
            .map(|j| {
                j.right_alias
                    .as_deref()
                    .unwrap_or(j.collection.collection_id.as_str())
            })
            .collect();
        validate_join_filter_aliases(filter, &right_names)?;
    }

    Ok(StatementAst::Select(SelectStatement {
        collection,
        alias,
        projection,
        filter,
        order_by,
        limit,
        joins,
    }))
}

/// The name a statement's own fields may be qualified with: the alias if any,
/// otherwise the collection id.
fn table_qualifier<'a>(collection: &'a CollectionSpec, alias: Option<&'a str>) -> &'a str {
    alias.unwrap_or(&collection.collection_id)
}

/// Fields are addressed relative to the queried collection, so a leading
/// `qualifier.` would otherwise be sent to Firestore as a nested map path.
/// Compared by segment so a quoted `"u.name"` key is never stripped.
fn strip_qualifier(field: &mut String, qualifier: &str) {
    let segments = field_path_segments(field);
    if let [head, rest @ ..] = segments.as_slice() {
        if head == qualifier && !rest.is_empty() {
            *field = field_path(rest.iter().map(String::as_str));
        }
    }
}

fn strip_filter_qualifier(filter: &mut FilterExpr, qualifier: &str) {
    match filter {
        FilterExpr::Compare { field, .. }
        | FilterExpr::ArrayContains { field, .. }
        | FilterExpr::ArrayContainsAny { field, .. }
        | FilterExpr::InList { field, .. }
        | FilterExpr::Unary { field, .. } => strip_qualifier(field, qualifier),
        FilterExpr::And(filters) | FilterExpr::Or(filters) => {
            for f in filters {
                strip_filter_qualifier(f, qualifier);
            }
        }
    }
}

/// In a JOIN query the WHERE filter is pushed to the left (FROM) collection
/// query only, so a field qualified by a joined table's alias (e.g. `o.amount`)
/// would otherwise be sent to Firestore as a left-side map path and silently
/// match nothing. Reject those up front. Unqualified or left-qualified fields,
/// and nested map paths (whose prefix is not a join alias), are left untouched.
fn validate_join_filter_aliases(filter: &FilterExpr, right_names: &[&str]) -> Result<()> {
    match filter {
        FilterExpr::Compare { field, .. }
        | FilterExpr::ArrayContains { field, .. }
        | FilterExpr::ArrayContainsAny { field, .. }
        | FilterExpr::InList { field, .. }
        | FilterExpr::Unary { field, .. } => {
            if let [prefix, _, ..] = field_path_segments(field).as_slice() {
                if right_names.contains(&prefix.as_str()) {
                    return Err(FireqlError::Unsupported(format!(
                        "WHERE cannot reference the joined table `{prefix}`; filters apply to the left (FROM) table only"
                    )));
                }
            }
            Ok(())
        }
        FilterExpr::And(filters) | FilterExpr::Or(filters) => {
            for f in filters {
                validate_join_filter_aliases(f, right_names)?;
            }
            Ok(())
        }
    }
}

#[derive(Clone, Copy)]
enum AggregateKind {
    Count,
    Sum,
    Avg,
}

fn parse_projection(items: Vec<SelectItem>, qualifier: Option<&str>) -> Result<SelectProjection> {
    let unqualify = |field: &mut String| {
        if let Some(qualifier) = qualifier {
            strip_qualifier(field, qualifier);
        }
    };
    let mut fields = Vec::new();
    let mut aggregates = Vec::new();
    let mut has_wildcard = false;
    for item in items {
        match item {
            SelectItem::Wildcard(options) => {
                reject_unsupported_clauses(&[
                    (options.opt_ilike.is_some(), "SELECT * ILIKE"),
                    (options.opt_exclude.is_some(), "SELECT * EXCLUDE"),
                    (options.opt_except.is_some(), "SELECT * EXCEPT"),
                    (options.opt_replace.is_some(), "SELECT * REPLACE"),
                    (options.opt_rename.is_some(), "SELECT * RENAME"),
                    (options.opt_alias.is_some(), "SELECT * AS"),
                ])?;
                has_wildcard = true;
            }
            SelectItem::QualifiedWildcard(_, _) => {
                return Err(FireqlError::Unsupported(
                    "Qualified wildcard (e.g. t.*) is not supported".to_string(),
                ));
            }
            SelectItem::UnnamedExpr(expr) => {
                let expr = match expr {
                    Expr::Function(function) => {
                        reject_function_modifiers(&function, "Aggregate")?;
                        let Some((kind, name_lower)) = aggregate_function(&function) else {
                            return Err(FireqlError::Unsupported(format!(
                                "Unsupported field expression: {function}"
                            )));
                        };
                        let mut agg = parse_aggregate_function(function, kind, name_lower, None)?;
                        unqualify_aggregation(&mut agg.func, unqualify);
                        aggregates.push(agg);
                        continue;
                    }
                    other => other,
                };
                let mut field = parse_field_expr(expr)?;
                unqualify(&mut field);
                fields.push(field);
            }
            SelectItem::ExprWithAlias { expr, alias } => match expr {
                Expr::Function(function) => {
                    reject_function_modifiers(&function, "Aggregate")?;
                    let Some((kind, name_lower)) = aggregate_function(&function) else {
                        return Err(FireqlError::Unsupported(
                            "SELECT field alias is not supported".to_string(),
                        ));
                    };
                    let mut agg =
                        parse_aggregate_function(function, kind, name_lower, Some(alias.value))?;
                    unqualify_aggregation(&mut agg.func, unqualify);
                    aggregates.push(agg);
                }
                _ => {
                    return Err(FireqlError::Unsupported(
                        "SELECT field alias is not supported".to_string(),
                    ));
                }
            },
            SelectItem::ExprWithAliases { .. } => {
                return Err(FireqlError::Unsupported(
                    "SELECT field alias is not supported".to_string(),
                ));
            }
        }
    }

    if !aggregates.is_empty() {
        if has_wildcard || !fields.is_empty() {
            return Err(FireqlError::Unsupported(
                "SELECT cannot mix aggregate functions with normal fields".to_string(),
            ));
        }
        reject_duplicates(
            aggregates.iter().map(|agg| agg.alias.as_str()),
            "aggregation alias",
        )?;
        Ok(SelectProjection::Aggregations(aggregates))
    } else if has_wildcard {
        Ok(SelectProjection::All)
    } else if !fields.is_empty() {
        reject_duplicates(fields.iter().map(String::as_str), "SELECT field")?;
        Ok(SelectProjection::Fields(fields))
    } else {
        Err(FireqlError::Unsupported(
            "SELECT requires at least one projection item".to_string(),
        ))
    }
}

fn unqualify_aggregation(func: &mut Aggregation, unqualify: impl Fn(&mut String)) {
    if let Aggregation::Sum(field) | Aggregation::Avg(field) = func {
        unqualify(field);
    }
}

fn aggregate_function(function: &sqlparser::ast::Function) -> Option<(AggregateKind, String)> {
    let name_lower = object_name_to_string(&function.name).to_ascii_lowercase();
    let kind = match name_lower.as_str() {
        "count" => AggregateKind::Count,
        "sum" => AggregateKind::Sum,
        "avg" => AggregateKind::Avg,
        _ => return None,
    };
    Some((kind, name_lower))
}

fn parse_aggregate_function(
    function: sqlparser::ast::Function,
    kind: AggregateKind,
    name_lower: String,
    alias: Option<String>,
) -> Result<AggregationExpr> {
    let func = match kind {
        AggregateKind::Count => {
            parse_count_arg(function.args)?;
            Aggregation::Count
        }
        AggregateKind::Sum => Aggregation::Sum(parse_single_field_arg(function.args, "SUM")?),
        AggregateKind::Avg => Aggregation::Avg(parse_single_field_arg(function.args, "AVG")?),
    };
    let alias = alias.unwrap_or(name_lower);
    Ok(AggregationExpr { func, alias })
}

fn parse_count_arg(args: FunctionArguments) -> Result<()> {
    let args = into_function_arg_list(args)?;
    if args.len() != 1 {
        return Err(FireqlError::Unsupported(
            "COUNT expects exactly one argument".to_string(),
        ));
    }
    match &args[0] {
        sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => Ok(()),
        sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => match expr {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Value(_) => Ok(()),
            _ => Err(FireqlError::Unsupported(
                "COUNT supports field, literal, or *".to_string(),
            )),
        },
        _ => Err(FireqlError::Unsupported(
            "COUNT supports only unnamed arguments".to_string(),
        )),
    }
}

fn parse_single_field_arg(args: FunctionArguments, label: &str) -> Result<String> {
    let args = into_function_arg_list(args)?;
    if args.len() != 1 {
        return Err(FireqlError::Unsupported(format!(
            "{label} expects exactly one argument"
        )));
    }
    let mut args = args.into_iter();
    let Some(sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))) = args.next()
    else {
        return Err(FireqlError::Unsupported(format!(
            "{label} supports only field arguments"
        )));
    };
    parse_field_expr(expr)
}

fn reject_duplicates<'a>(names: impl IntoIterator<Item = &'a str>, context: &str) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(FireqlError::Unsupported(format!(
                "Duplicate {context}: {name}"
            )));
        }
    }
    Ok(())
}

fn parse_order_and_limit_from_query_parts(
    order_by_exprs: Vec<OrderByExpr>,
    limit_expr: Option<Expr>,
    qualifier: &str,
) -> Result<(Vec<OrderBy>, Option<u32>)> {
    let mut order_by = Vec::new();
    for expr in order_by_exprs {
        let mut order = parse_order_by_expr(expr)?;
        strip_qualifier(&mut order.field, qualifier);
        order_by.push(order);
    }
    // Firestore rejects a query that orders by the same field twice.
    reject_duplicates(order_by.iter().map(|o| o.field.as_str()), "ORDER BY field")?;

    let limit = match limit_expr {
        Some(expr) => parse_limit_expr(expr)?,
        None => None,
    };

    Ok((order_by, limit))
}

fn parse_order_by_expr(expr: OrderByExpr) -> Result<OrderBy> {
    reject_unsupported_clauses(&[
        (expr.options.nulls_first.is_some(), "NULLS FIRST/LAST"),
        (expr.with_fill.is_some(), "WITH FILL"),
    ])?;
    let field = parse_field_expr(expr.expr)?;
    let direction = match expr.options.sort {
        Some(OrderBySort::Asc) | None => OrderDirection::Asc,
        Some(OrderBySort::Desc) => OrderDirection::Desc,
        Some(OrderBySort::Using(_)) => {
            return Err(FireqlError::Unsupported(
                "ORDER BY ... USING is not supported".to_string(),
            ));
        }
    };
    Ok(OrderBy { field, direction })
}

fn parse_limit_expr(expr: Expr) -> Result<Option<u32>> {
    match expr {
        Expr::Value(vws) => match vws.value {
            // Firestore sends LIMIT as an i32, so larger values would wrap to negatives.
            Value::Number(value, _) => value
                .parse::<i32>()
                .ok()
                .and_then(|limit| u32::try_from(limit).ok())
                .map(Some)
                .ok_or_else(|| {
                    FireqlError::Unsupported(format!(
                        "LIMIT must be an integer between 0 and {}",
                        i32::MAX
                    ))
                }),
            _ => Err(FireqlError::Unsupported(
                "LIMIT must be a numeric literal".to_string(),
            )),
        },
        _ => Err(FireqlError::Unsupported(
            "LIMIT must be a numeric literal".to_string(),
        )),
    }
}

fn parse_assignments(
    assignments: Vec<sqlparser::ast::Assignment>,
    qualifier: &str,
) -> Result<Vec<(String, SqlValue)>> {
    let mut result = Vec::with_capacity(assignments.len());
    for assignment in assignments {
        let mut field = match assignment.target {
            AssignmentTarget::ColumnName(name) => object_name_to_field_path(name),
            AssignmentTarget::Tuple(_) => {
                return Err(FireqlError::Unsupported(
                    "Tuple assignment is not supported".to_string(),
                ))
            }
        };
        strip_qualifier(&mut field, qualifier);
        // The document ID is not a field, so it cannot be part of an update mask.
        if field == "__name__" {
            return Err(FireqlError::Unsupported(
                "SET __name__ is not supported".to_string(),
            ));
        }
        let value = parse_value_expr(assignment.value)?;
        result.push((field, value));
    }
    // A repeated field would yield a duplicated update mask path.
    reject_duplicates(result.iter().map(|(field, _)| field.as_str()), "SET field")?;
    Ok(result)
}
