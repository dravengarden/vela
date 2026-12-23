//! Refuses the parts of a statement that `DataFusion` reads but does not carry
//! out, or that it reads in another way than they look. Without this, `TABLESAMPLE` or `WITH ROLLUP` would give a wrong answer
//! that looks right.
//!
//! The patterns name every field, so that a parser with new ones does not
//! compile until someone has looked at them.
use anyhow::{Result, anyhow};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    Query, Select, TableAlias, TableFactor, TableFunctionArgs, TableWithJoins, Value, Visit,
    Visitor,
};
use std::ops::ControlFlow::{self, Break, Continue};

pub(crate) fn check(statement: &Statement) -> Result<()> {
    let found = match statement {
        Statement::Statement(statement) => statement.visit(&mut Ignored),
        Statement::Explain(explain) => return check(&explain.statement),
        // Not allowed to run at all.
        Statement::CreateExternalTable(_)
        | Statement::CreateExternalCatalog(_)
        | Statement::CopyTo(_)
        | Statement::Reset(_) => Continue(()),
    };
    match found {
        Break(what) => Err(anyhow!("SQL error: {what}")),
        Continue(()) => Ok(()),
    }
}

struct Ignored;

type Found = ControlFlow<&'static str>;

fn refuse(present: bool, what: &'static str) -> Found {
    if present { Break(what) } else { Continue(()) }
}

const SAMPLE: &str = "sampling a table is not supported; for whole traces use \
     WHERE trace_id IN (SELECT trace_id FROM trials ORDER BY random() LIMIT 100)";

impl Visitor for Ignored {
    type Break = &'static str;

    fn pre_visit_query(&mut self, query: &Query) -> Found {
        let Query {
            with,
            body: _,
            order_by: _,
            limit_clause: _,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators: _,
        } = query;
        refuse(fetch.is_some(), "FETCH is not supported; use LIMIT")?;
        refuse(
            !locks.is_empty(),
            "FOR UPDATE and FOR SHARE are not supported; nothing here can be locked",
        )?;
        refuse(for_clause.is_some(), "FOR XML/JSON/BROWSE is not supported")?;
        refuse(settings.is_some(), "SETTINGS is not supported")?;
        refuse(format_clause.is_some(), "FORMAT is not supported")?;
        for cte in with.iter().flat_map(|with| &with.cte_tables) {
            refuse(cte.from.is_some(), "FROM after a CTE is not supported")?;
            alias(Some(&cte.alias))?;
        }
        Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> Found {
        let Select {
            select_token: _,
            optimizer_hints: _,
            distinct: _,
            select_modifiers,
            top,
            top_before_distinct: _,
            projection: _,
            exclude,
            into: _,
            from,
            lateral_views,
            prewhere,
            selection: _,
            connect_by,
            group_by,
            cluster_by,
            distribute_by,
            sort_by,
            having: _,
            named_window: _,
            qualify: _,
            window_before_qualify: _,
            value_table_mode,
            flavor: _,
        } = select;
        refuse(
            select_modifiers.is_some(),
            "modifiers after SELECT, such as SQL_NO_CACHE, are not supported",
        )?;
        refuse(top.is_some(), "TOP is not supported; use LIMIT")?;
        refuse(
            exclude.is_some(),
            "EXCLUDE after the select list is not supported; write `* EXCLUDE (...)`",
        )?;
        refuse(
            !lateral_views.is_empty(),
            "LATERAL VIEW is not supported; use unnest(...)",
        )?;
        refuse(prewhere.is_some(), "PREWHERE is not supported; use WHERE")?;
        refuse(
            !connect_by.is_empty(),
            "CONNECT BY is not supported; use WITH RECURSIVE",
        )?;
        refuse(
            !(cluster_by.is_empty() && distribute_by.is_empty() && sort_by.is_empty()),
            "CLUSTER BY, DISTRIBUTE BY and SORT BY are not supported; use ORDER BY",
        )?;
        refuse(
            value_table_mode.is_some(),
            "SELECT AS STRUCT and SELECT AS VALUE are not supported",
        )?;
        let (GroupByExpr::All(modifiers) | GroupByExpr::Expressions(_, modifiers)) = group_by;
        refuse(
            !modifiers.is_empty(),
            "WITH ROLLUP, CUBE and TOTALS are not supported; use GROUP BY ROLLUP (...) or CUBE (...)",
        )?;
        for TableWithJoins { relation: _, joins } in from {
            refuse(
                joins.iter().any(|join| join.global),
                "GLOBAL JOIN is not supported; use JOIN",
            )?;
        }
        Continue(())
    }

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> Found {
        match table {
            TableFactor::Table {
                name: _,
                alias: named,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                refuse(sample.is_some(), SAMPLE)?;
                refuse(
                    !(with_hints.is_empty() && index_hints.is_empty()),
                    "hints on a table are not supported",
                )?;
                refuse(version.is_some(), "a version of a table is not supported")?;
                ordinality(*with_ordinality)?;
                refuse(
                    !partitions.is_empty(),
                    "PARTITION is not supported; filter with WHERE on ts_ms",
                )?;
                refuse(json_path.is_some(), "a path on a table is not supported")?;
                if let Some(TableFunctionArgs { args: _, settings }) = args {
                    refuse(settings.is_some(), "SETTINGS is not supported")?;
                }
                alias(named.as_ref())
            }
            TableFactor::Derived {
                lateral: _,
                subquery: _,
                alias: named,
                sample,
            } => {
                refuse(sample.is_some(), SAMPLE)?;
                alias(named.as_ref())
            }
            TableFactor::Function {
                lateral: _,
                name: _,
                args: _,
                with_ordinality,
                alias: named,
            } => {
                ordinality(*with_ordinality)?;
                alias(named.as_ref())
            }
            // DataFusion refuses what it does not know of these itself.
            _ => Continue(()),
        }
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> Found {
        // Both operators bind alike, so this reads a key of the joined text: NULL.
        if let Expr::BinaryOp { left, op, .. } = expr
            && matches!(op, BinaryOperator::Arrow | BinaryOperator::LongArrow)
            && let Expr::BinaryOp { op, .. } = left.as_ref()
            && *op == BinaryOperator::StringConcat
        {
            return Break("put parentheses around the JSON part: 'x' || (attributes ->> 'key')");
        }
        if let Expr::BinaryOp { op, right, .. } = expr
            && matches!(op, BinaryOperator::Arrow | BinaryOperator::LongArrow)
        {
            refuse(
                text(right).is_some_and(|key| key.starts_with("$.") || key.starts_with("$[")),
                "a path such as '$.a.b' is not supported, it would be read as one key; \
                 write attributes ->> 'a.b' for the key \"a.b\", or attributes -> 'a' ->> 'b' for a nested one",
            )?;
        }
        refuse(
            matches!(expr, Expr::RLike { .. }),
            "REGEXP and RLIKE are not supported; use body ~ 'expression', or ~* to ignore case",
        )?;
        let Expr::Function(function) = expr else {
            return Continue(());
        };
        let Function {
            name,
            uses_odbc_syntax: _,
            parameters,
            args,
            within_group: _,
            filter: _,
            null_treatment: _,
            over: _,
        } = function;
        refuse(
            *parameters != FunctionArguments::None,
            "two lists of arguments, as in quantile(0.9)(x), are not supported; \
             use approx_percentile_cont(x, 0.9)",
        )?;
        let name = name.to_string().to_ascii_lowercase();
        refuse(
            matches!(name.as_str(), "to_char" | "date_format") && !percent_format(args),
            "the format of to_char is like that of strftime: '%Y-%m-%d %H:%M:%S'",
        )?;
        match FOREIGN.iter().find(|(foreign, _)| *foreign == name) {
            Some((_, fix)) => Break(fix),
            None => Continue(()),
        }
    }
}

/// Functions of other databases that people reach for, and what to write here.
const FOREIGN: &[(&str, &str)] = &[
    ("json_extract", JSON),
    ("json_extract_string", JSON),
    ("json_extract_scalar", JSON),
    ("json_extract_path_text", JSON),
    ("json_value", JSON),
    ("jsonb_extract_path_text", JSON),
    (
        "json_valid",
        "json_valid does not exist; ->> gives NULL for text that is not JSON",
    ),
    ("json_each", ELEMENTS),
    ("json_array_elements", ELEMENTS),
    ("jsonb_array_elements", ELEMENTS),
    ("json_array_elements_text", ELEMENTS),
    ("strftime", TIME),
    ("datetime", TIME),
    ("unixepoch", TIME),
    ("time_bucket", TIME),
    (
        "iif",
        "iif does not exist; use CASE WHEN ... THEN ... ELSE ... END",
    ),
    (
        "group_concat",
        "group_concat does not exist; use string_agg(x, ',' ORDER BY ...)",
    ),
    ("rate", RATE),
    ("irate", RATE),
    ("increase", RATE),
];
const JSON: &str = "this function does not exist; use attributes ->> 'key' for text, \
     attributes -> 'a' ->> 'b' for a nested key, or json_get_int, json_get_float and json_get_bool";
const ELEMENTS: &str = "this function does not exist; use unnest(json_get_array(attributes, 'key')) in the select list";
const TIME: &str = "this function does not exist; use to_timestamp_millis(ts_ms), and then \
     date_trunc('hour', t), date_bin(INTERVAL '5 minutes', t) or to_char(t, '%H:%M')";
const RATE: &str = "this function does not exist; use counter_rate(sample, before) ->> 'rate' \
     FROM samples, or ->> 'increase'";

fn text(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => Some(text),
            _ => None,
        },
        _ => None,
    }
}

/// Whether a format given as text has a `%`. Any other argument is left alone.
fn percent_format(args: &FunctionArguments) -> bool {
    let FunctionArguments::List(list) = args else {
        return true;
    };
    match list.args.get(1) {
        Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(format))) => {
            text(format).is_none_or(|format| format.contains('%'))
        }
        _ => true,
    }
}

fn ordinality(present: bool) -> Found {
    refuse(
        present,
        "WITH ORDINALITY is not supported; use row_number() OVER (...)",
    )
}

fn alias(alias: Option<&TableAlias>) -> Found {
    refuse(
        alias.is_some_and(|alias| alias.at.is_some()),
        "AT after the name of a table is not supported",
    )
}
