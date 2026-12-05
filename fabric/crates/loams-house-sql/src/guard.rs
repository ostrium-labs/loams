//! The silent-drop guard (plan HE1 Task 22, step 3; dialect spike §3.1,
//! R10.5).
//!
//! DataFusion's `SqlToRel` ignores some fields of sqlparser's AST without an
//! error: `PREWHERE`, `GROUP BY … WITH TOTALS/ROLLUP/CUBE`, a function's
//! parameters, `SAMPLE`, table versions, and more. Planning such a statement
//! would answer as if the construct were not there. This walk visits every
//! node of a query and, for every field, either lets it through (DataFusion
//! plans it), rewrites it into something DataFusion plans the ClickHouse way,
//! or refuses the statement with `48 NOT_IMPLEMENTED` naming the construct.
//!
//! **Exhaustiveness.** Structs are destructured without `..` and enums matched
//! without a wildcard arm, so a sqlparser upgrade that adds a field or a
//! variant does not compile until someone decides what it means here
//! (`no_ignored_field_reaches_sqltorel`).
//!
//! The rewrites made here:
//! * `PREWHERE p` is folded into `WHERE p AND w` (`p` first);
//! * every function name is resolved to its ClickHouse name (case rules,
//!   aliases, combinators, [`crate::functions`]) and quoted, so DataFusion
//!   looks it up as written; an unknown name is `46`;
//! * every cast (`CAST(x AS T)`, `x::T`, `CAST(x, 'T')`, `_CAST(x, 'T')`)
//!   becomes `_CAST(x, 'T')`, the engine's function with ClickHouse's cast
//!   semantics, never DataFusion's cast (plan HE1 Task 33, R33.2);
//! * `CASE x WHEN a THEN b … END` becomes `caseWithExpression(x, a, b, …,
//!   else)`, as ClickHouse rewrites it (an absent `ELSE` is `NULL`);
//! * a select item without an alias gets ClickHouse's column name as its
//!   alias ([`crate::names`]);
//! * a table aliased `FINAL` (sqlparser's misreading, R2.3) is marked final;
//! * matchers (`* EXCEPT/REPLACE/APPLY`, `COLUMNS(…)`), `untuple(…)` and
//!   aliases inside expressions are let through for [`crate::scope`], which
//!   expands and resolves them after the guard (plan HE1 Task 25); an
//!   `APPLY`'s function is resolved here;
//! * `[a, b]`, `(a, b)` and `{'k': v}` become `array(…)`, `tuple(…)` and
//!   `map(…)`, and the subscripts `a[i]` and `m['k']` become
//!   `arrayElement(…)` (plan HE1 Task 32), which DataFusion plans through the
//!   House's own functions rather than its array and struct planners;
//! * lambda parameters are quoted, so DataFusion keeps their case as the body
//!   uses it, and `mapFilter` with a one-parameter lambda (the entry as a
//!   tuple) is planned as `__ch_mapFilter_tuple`;
//! * `INTERVAL n UNIT` and `EXTRACT(f FROM x)` become ClickHouse's calls
//!   (`toIntervalUnit(n)`, `toYear(x)`, [`crate::temporal`]);
//! * `POSITION(n IN h)`, `SUBSTRING(s FROM a FOR b)`, `TRIM(… FROM s)`,
//!   `LIKE` and `ILIKE` become the functions ClickHouse reads them as
//!   (`position(h, n)`, `substring(s, a, b)`, `trimBoth(s, c)`, `like(…)`,
//!   `notILike(…)`, …), which carry ClickHouse's semantics (plan HE1
//!   Task 31).

use std::collections::BTreeSet;

use datafusion::sql::sqlparser::ast::{
    AccessExpr, Array, BinaryOperator, CaseWhen, CastKind, CeilFloorKind, Cte, DateTimeField,
    DictionaryField, Distinct, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, Join, JoinConstraint, JoinOperator, LambdaFunction,
    LimitClause, Map, MapEntry, NamedWindowDefinition, NamedWindowExpr, ObjectName, ObjectNamePart,
    Offset, OneOrManyWithParens, OrderBy, OrderByExpr, OrderByKind, OrderByOptions, Query, Select,
    SelectFlavor, SelectItem, SetExpr, Setting, Subscript, TableAlias, TableFactor,
    TableFunctionArgs, TableWithJoins, TrimWhereField, UnaryOperator, Value, ValueWithSpan,
    WindowFrame, WindowSpec, WindowType, With,
};
use loams_house_types::ChError;

use crate::functions;
use crate::lex::{Marks, RelationRef};
use crate::names;

/// A statement's own `SETTINGS` (name, value) and `FORMAT`.
pub type StatementOptions = (Vec<(String, String)>, Option<String>);

/// A table a statement reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TableRead {
    /// Its name's parts, unquoted (`[db, t]` or `[t]`).
    pub name: Vec<String>,
    /// Whether it is read with `FINAL`.
    pub final_: bool,
}

/// What the statement reads and calls: the front pins the tables and holds
/// the functions to the security list (plan HE1 Task 39).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Resolution {
    /// The tables, in the order they appear.
    pub tables: Vec<TableRead>,
    /// The ClickHouse functions called, by canonical name.
    pub functions: BTreeSet<String>,
    /// The table functions called (plan HE1 Task 38: `numbers`, `zeros`).
    pub table_functions: BTreeSet<String>,
}

/// The guard's state while it walks one statement.
#[derive(Debug)]
pub struct Guard<'a> {
    marks: &'a Marks,
    /// What the statement reads and calls.
    pub resolution: Resolution,
    /// The statement's subqueries' `_subquery_N` numbers.
    numbers: names::Numbers,
}

fn refuse(what: impl std::fmt::Display) -> ChError {
    ChError::unsupported(what)
}

/// A call of the ClickHouse function `name` on `args`, for the guard to walk
/// (it resolves and quotes the name).
fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|a| FunctionArg::Unnamed(FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// The name `mapFilter` with a one-parameter lambda is planned under (plan
/// HE1 Task 32): the lambda takes each entry as a `Tuple(K, V)`.
pub const MAP_FILTER_TUPLE: &str = "__ch_mapFilter_tuple";

fn one_parameter_lambda_first(args: &FunctionArguments) -> bool {
    let FunctionArguments::List(list) = args else {
        return false;
    };
    match list.args.first() {
        Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Lambda(l)))) => match &l.params {
            OneOrManyWithParens::One(_) => true,
            OneOrManyWithParens::Many(ps) => ps.len() == 1,
        },
        _ => false,
    }
}

/// A refusal for a construct a later HE1 task brings.
fn later(what: &str, task: u32) -> ChError {
    ChError::not_implemented(format!(
        "{what} is not supported by the Loams House engine yet (plan HE1 Task {task})"
    ))
}

/// The function ClickHouse reads `TRIM(…)` as.
pub fn trim_function(side: Option<&TrimWhereField>) -> &'static str {
    match side {
        Some(TrimWhereField::Leading) => "trimLeft",
        Some(TrimWhereField::Trailing) => "trimRight",
        Some(TrimWhereField::Both) | None => "trimBoth",
    }
}

/// The function call a special form is in ClickHouse (plan HE1 Task 31), if
/// `e` is one.
fn special_form(e: &Expr) -> Result<Option<Expr>, ChError> {
    fn b(x: &Expr) -> Expr {
        x.clone()
    }
    Ok(Some(match e {
        Expr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        }
        | Expr::ILike {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            if *any || escape_char.is_some() {
                return Err(refuse("LIKE ANY / ESCAPE"));
            }
            let name = match (matches!(e, Expr::ILike { .. }), *negated) {
                (false, false) => "like",
                (false, true) => "notLike",
                (true, false) => "ilike",
                (true, true) => "notILike",
            };
            call(name, vec![b(expr), b(pattern)])
        }
        Expr::Position { expr, r#in } => call("position", vec![b(r#in), b(expr)]),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            special: _,
            shorthand: _,
        } => {
            let Some(from) = substring_from else {
                return Err(ChError::syntax_error("SUBSTRING(… FOR …) needs FROM"));
            };
            let mut args = vec![b(expr), b(from)];
            args.extend(substring_for.as_deref().map(b));
            call("substring", args)
        }
        Expr::Trim {
            trim_where,
            trim_what,
            expr,
            trim_characters,
        } => {
            if trim_where.is_none() && trim_what.is_some() {
                return Err(ChError::syntax_error(
                    "TRIM(c FROM s) needs BOTH, LEADING or TRAILING",
                ));
            }
            let mut args = vec![b(expr)];
            args.extend(trim_what.as_deref().map(b));
            args.extend(trim_characters.iter().flatten().cloned());
            if args.len() > 2 {
                return Err(ChError::number_of_arguments_doesnt_match(
                    "TRIM takes one set of characters",
                ));
            }
            call(trim_function(trim_where.as_ref()), args)
        }
        // `floor(x)`, `ceil(x, n)`: sqlparser reads these as its own
        // `CEIL`/`FLOOR` forms, ClickHouse as the functions.
        Expr::Ceil { expr, field } | Expr::Floor { expr, field } => {
            let name = if matches!(e, Expr::Ceil { .. }) {
                "ceil"
            } else {
                "floor"
            };
            match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    call(name, vec![b(expr)])
                }
                CeilFloorKind::Scale(scale) => {
                    call(name, vec![b(expr), Expr::Value(scale.clone())])
                }
                CeilFloorKind::DateTimeField(_) => return Err(refuse("CEIL/FLOOR … TO")),
            }
        }
        _ => return Ok(None),
    }))
}

impl<'a> Guard<'a> {
    /// A guard for a statement whose pre-pass gave `marks`.
    pub fn new(marks: &'a Marks) -> Self {
        Self {
            marks,
            resolution: Resolution::default(),
            numbers: names::Numbers::new(),
        }
    }

    /// Walks a top-level query: its `SETTINGS` and `FORMAT` are the
    /// statement's, taken out and returned for the front.
    pub fn top_query(&mut self, q: &mut Query) -> Result<StatementOptions, ChError> {
        let mut settings: Vec<(String, String)> = q
            .settings
            .take()
            .unwrap_or_default()
            .into_iter()
            .map(|Setting { key, value }| (key.value, setting_text(&value)))
            .collect();
        settings.extend(self.marks.settings.iter().cloned());
        let format = q
            .format_clause
            .take()
            .map(|f| match f {
                datafusion::sql::sqlparser::ast::FormatClause::Identifier(i) => i.value,
                datafusion::sql::sqlparser::ast::FormatClause::Null => "Null".to_string(),
            })
            .or_else(|| self.marks.format.clone());
        self.numbers = names::subquery_numbers(q);
        self.query(q)?;
        Ok((settings, format))
    }

    /// Walks a query (a subquery, a CTE's body).
    pub fn query(&mut self, q: &mut Query) -> Result<(), ChError> {
        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = q;
        if let Some(w) = with {
            self.with(w)?;
        }
        self.set_expr(body)?;
        if let Some(ob) = order_by {
            self.order_by(ob)?;
        }
        if let Some(l) = limit_clause {
            match l {
                LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } => {
                    if !limit_by.is_empty() {
                        return Err(later("LIMIT … BY", 34));
                    }
                    if let Some(e) = limit {
                        self.expr(e)?;
                    }
                    if let Some(Offset { value, rows: _ }) = offset {
                        self.expr(value)?;
                    }
                }
                LimitClause::OffsetCommaLimit { offset, limit } => {
                    self.expr(offset)?;
                    self.expr(limit)?;
                }
            }
        }
        if fetch.is_some() {
            return Err(refuse("FETCH"));
        }
        if !locks.is_empty() {
            return Err(refuse("FOR UPDATE / FOR SHARE"));
        }
        if for_clause.is_some() {
            return Err(refuse("FOR XML / FOR JSON"));
        }
        if settings.is_some() {
            return Err(refuse("SETTINGS inside a subquery"));
        }
        if format_clause.is_some() {
            return Err(refuse("FORMAT inside a subquery"));
        }
        if !pipe_operators.is_empty() {
            return Err(refuse("Pipe operators"));
        }
        Ok(())
    }

    fn with(&mut self, w: &mut With) -> Result<(), ChError> {
        let With {
            with_token: _,
            recursive,
            cte_tables,
        } = w;
        if *recursive {
            return Err(refuse("WITH RECURSIVE"));
        }
        for cte in cte_tables {
            let Cte {
                alias,
                query,
                from,
                materialized,
                closing_paren_token: _,
            } = cte;
            self.alias(alias)?;
            if from.is_some() || materialized.is_some() {
                return Err(refuse("CTE options"));
            }
            self.query(query)?;
        }
        Ok(())
    }

    fn order_by(&mut self, ob: &mut OrderBy) -> Result<(), ChError> {
        let OrderBy { kind, interpolate } = ob;
        if interpolate.is_some() {
            return Err(later("INTERPOLATE", 34));
        }
        match kind {
            OrderByKind::All(_) => Err(refuse("ORDER BY ALL")),
            OrderByKind::Expressions(items) => {
                for item in items {
                    self.order_by_expr(item)?;
                }
                Ok(())
            }
        }
    }

    fn order_by_expr(&mut self, o: &mut OrderByExpr) -> Result<(), ChError> {
        let OrderByExpr {
            expr,
            options:
                OrderByOptions {
                    asc: _,
                    nulls_first: _,
                },
            with_fill,
        } = o;
        if with_fill.is_some() {
            return Err(later("WITH FILL", 34));
        }
        self.expr(expr)
    }

    fn set_expr(&mut self, s: &mut SetExpr) -> Result<(), ChError> {
        match s {
            SetExpr::Select(select) => self.select(select),
            SetExpr::Query(q) => self.query(q),
            SetExpr::SetOperation {
                left,
                op: _,
                set_quantifier: _,
                right,
            } => {
                self.set_expr(left)?;
                self.set_expr(right)
            }
            SetExpr::Values(_) => Err(refuse("VALUES as a query")),
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => {
                Err(refuse("A data-changing statement inside a query"))
            }
            SetExpr::Table(_) => Err(refuse("TABLE t as a query")),
        }
    }

    fn select(&mut self, s: &mut Select) -> Result<(), ChError> {
        let Select {
            select_token: _,
            optimizer_hints,
            distinct,
            select_modifiers,
            top,
            top_before_distinct: _,
            projection,
            exclude,
            into,
            from,
            lateral_views,
            prewhere,
            selection,
            connect_by,
            group_by,
            cluster_by,
            distribute_by,
            sort_by,
            having,
            named_window,
            qualify,
            window_before_qualify: _,
            value_table_mode,
            flavor,
        } = s;
        if !optimizer_hints.is_empty() {
            return Err(refuse("Optimizer hints"));
        }
        if select_modifiers.is_some() {
            return Err(refuse("MySQL select modifiers"));
        }
        if top.is_some() {
            return Err(refuse("TOP"));
        }
        if exclude.is_some() {
            return Err(refuse("SELECT … EXCLUDE"));
        }
        if into.is_some() {
            return Err(refuse("SELECT … INTO"));
        }
        if !lateral_views.is_empty() {
            return Err(refuse("LATERAL VIEW"));
        }
        if !connect_by.is_empty() {
            return Err(refuse("CONNECT BY"));
        }
        if !cluster_by.is_empty() || !distribute_by.is_empty() || !sort_by.is_empty() {
            return Err(refuse("CLUSTER BY / DISTRIBUTE BY / SORT BY"));
        }
        if value_table_mode.is_some() {
            return Err(refuse("SELECT AS VALUE / STRUCT"));
        }
        if !matches!(flavor, SelectFlavor::Standard) {
            return Err(refuse("FROM-first SELECT"));
        }
        match distinct {
            None | Some(Distinct::Distinct | Distinct::All) => {}
            Some(Distinct::On(exprs)) => {
                for e in exprs {
                    self.expr(e)?;
                }
            }
        }
        // Names first, from the text as written, before any rewrite. An item
        // with a `COLUMNS` matcher is named once [`crate::scope`] expands it.
        for item in projection.iter_mut() {
            if let SelectItem::UnnamedExpr(e) = item
                && !matches!(e, Expr::Identifier(_))
                && !has_columns_matcher(e)
            {
                let name = names::column_name_numbered(e, &self.numbers);
                let expr = std::mem::replace(e, Expr::Value(Value::Null.into()));
                *item = SelectItem::ExprWithAlias {
                    expr,
                    alias: Ident::with_quote('"', name),
                };
            }
        }
        for item in projection.iter_mut() {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, alias: _ } => {
                    self.expr(e)?
                }
                SelectItem::ExprWithAliases { .. } => {
                    return Err(refuse("A select item with several aliases"));
                }
                SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                    let datafusion::sql::sqlparser::ast::WildcardAdditionalOptions {
                        wildcard_token: _,
                        opt_ilike,
                        opt_exclude,
                        opt_except,
                        opt_replace,
                        opt_rename,
                        opt_alias,
                    } = opts;
                    if opt_ilike.is_some()
                        || opt_exclude.is_some()
                        || opt_rename.is_some()
                        || opt_alias.is_some()
                    {
                        return Err(refuse("* ILIKE / EXCLUDE / RENAME / AS"));
                    }
                    // `EXCEPT` is names (or a quoted regular expression),
                    // expanded by [`crate::scope`].
                    let _ = opt_except;
                    if let Some(r) = opt_replace {
                        for el in &mut r.items {
                            self.replace_element(el)?;
                        }
                    }
                }
            }
        }
        for twj in from.iter_mut() {
            self.table_with_joins(twj)?;
        }
        // PREWHERE folds into WHERE, its conjuncts first (spike q15; plan HE1
        // Task 35 keeps them ahead of FINAL's deduplication).
        if let Some(p) = prewhere.take() {
            *selection = Some(match selection.take() {
                Some(w) => Expr::BinaryOp {
                    left: Box::new(Expr::Nested(Box::new(p))),
                    op: BinaryOperator::And,
                    right: Box::new(Expr::Nested(Box::new(w))),
                },
                None => p,
            });
        }
        if let Some(w) = selection {
            self.expr(w)?;
        }
        match group_by {
            GroupByExpr::All(mods) => {
                if !mods.is_empty() {
                    return Err(later("GROUP BY … WITH ROLLUP / CUBE / TOTALS", 34));
                }
                return Err(refuse("GROUP BY ALL"));
            }
            GroupByExpr::Expressions(exprs, mods) => {
                if !mods.is_empty() {
                    return Err(later("GROUP BY … WITH ROLLUP / CUBE / TOTALS", 34));
                }
                for e in exprs {
                    self.expr(e)?;
                }
            }
        }
        if let Some(h) = having {
            self.expr(h)?;
        }
        for NamedWindowDefinition(_, w) in named_window {
            match w {
                NamedWindowExpr::NamedWindow(_) => {}
                NamedWindowExpr::WindowSpec(spec) => self.window_spec(spec)?,
            }
        }
        if let Some(q) = qualify {
            self.expr(q)?;
        }
        Ok(())
    }

    /// One element of a matcher's `REPLACE (…)` list: a replacement, or a
    /// marker of [`crate::rewrite::matchers`]. An `APPLY`'s function is
    /// resolved here: the marker becomes `__ch_apply('written') AS "internal"`.
    fn replace_element(
        &mut self,
        el: &mut datafusion::sql::sqlparser::ast::ReplaceSelectElement,
    ) -> Result<(), ChError> {
        let marker = |e: &Expr| match e {
            Expr::Identifier(i) => Some(i.value.clone()),
            Expr::Function(f) => Some(f.name.to_string()),
            _ => None,
        };
        match marker(&el.expr).as_deref() {
            Some("__ch_except" | "__ch_except_strict" | "__ch_columns") => Ok(()),
            Some("__ch_apply") => {
                if el.column_name.value == "__ch_lambda" {
                    let Expr::Function(f) = &mut el.expr else {
                        return Err(refuse("APPLY"));
                    };
                    let FunctionArguments::List(list) = &mut f.args else {
                        return Err(refuse("APPLY"));
                    };
                    for a in &mut list.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a {
                            self.expr(x)?;
                        }
                    }
                    return Ok(());
                }
                let written = el.column_name.value.clone();
                if matches!(&el.expr, Expr::Function(_)) {
                    return Err(later(
                        &format!("The parametric function {written}(…)(…)"),
                        28,
                    ));
                }
                let known = functions::resolve(&written).ok_or_else(|| {
                    ChError::unknown_function(format!(
                        "Function with name `{written}` does not exist"
                    ))
                })?;
                self.resolution.functions.insert(known.canonical.clone());
                el.expr = Expr::Function(Function {
                    name: ObjectName::from(vec![Ident::new("__ch_apply")]),
                    uses_odbc_syntax: false,
                    parameters: FunctionArguments::None,
                    args: FunctionArguments::List(FunctionArgumentList {
                        duplicate_treatment: None,
                        args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                            Value::SingleQuotedString(written).into(),
                        )))],
                        clauses: vec![],
                    }),
                    filter: None,
                    null_treatment: None,
                    over: None,
                    within_group: vec![],
                });
                el.column_name = Ident::with_quote('"', functions::internal_name(&known.canonical));
                Ok(())
            }
            _ => self.expr(&mut el.expr),
        }
    }

    fn alias(&mut self, a: &mut TableAlias) -> Result<(), ChError> {
        let TableAlias {
            explicit: _,
            name: _,
            columns,
            at,
        } = a;
        if at.is_some() {
            return Err(refuse("A table alias AT"));
        }
        for c in columns {
            if c.data_type.is_some() {
                return Err(refuse("A typed column alias"));
            }
        }
        Ok(())
    }

    fn table_with_joins(&mut self, t: &mut TableWithJoins) -> Result<(), ChError> {
        let TableWithJoins { relation, joins } = t;
        self.table_factor(relation)?;
        for join in joins {
            let Join {
                relation,
                global: _,
                join_operator,
            } = join;
            self.table_factor(relation)?;
            let constraint = match join_operator {
                JoinOperator::Join(c)
                | JoinOperator::Inner(c)
                | JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::CrossJoin(c)
                | JoinOperator::Semi(c)
                | JoinOperator::LeftSemi(c)
                | JoinOperator::RightSemi(c)
                | JoinOperator::Anti(c)
                | JoinOperator::LeftAnti(c)
                | JoinOperator::RightAnti(c) => c,
                JoinOperator::ArrayJoin
                | JoinOperator::LeftArrayJoin
                | JoinOperator::InnerArrayJoin => {
                    return Err(later("ARRAY JOIN", 35));
                }
                JoinOperator::AsOf { .. } => return Err(later("ASOF JOIN", 35)),
                JoinOperator::CrossApply | JoinOperator::OuterApply => {
                    return Err(refuse("APPLY joins"));
                }
                JoinOperator::StraightJoin(_) => return Err(refuse("STRAIGHT_JOIN")),
            };
            match constraint {
                JoinConstraint::On(e) => self.expr(e)?,
                JoinConstraint::Using(_) | JoinConstraint::None => {}
                JoinConstraint::Natural => return Err(refuse("NATURAL JOIN")),
            }
        }
        Ok(())
    }

    fn table_factor(&mut self, t: &mut TableFactor) -> Result<(), ChError> {
        match t {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                // A table function (plan HE1 Task 38): the safe ones run,
                // `clusterAllReplicas(c, system.t)` reads `system.t`, and
                // everything else is refused.
                let mut function = None;
                if let Some(a) = args {
                    match self.table_function(name, a)? {
                        TableFunction::Safe(f) => function = Some(f),
                        TableFunction::Local(local) => {
                            *name = local;
                            *args = None;
                        }
                    }
                }
                if !with_hints.is_empty()
                    || version.is_some()
                    || *with_ordinality
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || !index_hints.is_empty()
                {
                    return Err(refuse(format!("Table options on {name}")));
                }
                if sample.is_some() {
                    return Err(later("SAMPLE", 35));
                }
                // sqlparser reads `FROM t FINAL` as the alias FINAL (R2.3).
                let mut final_ = false;
                if let Some(a) = alias
                    && a.name.quote_style.is_none()
                    && a.name.value.eq_ignore_ascii_case("final")
                {
                    final_ = true;
                    *alias = None;
                }
                if let Some(a) = alias {
                    self.alias(a)?;
                }
                let written = RelationRef {
                    name: name.to_string(),
                    alias: alias.as_ref().map(|a| a.name.value.clone()),
                };
                final_ |= self.marks.finals.contains(&written);
                let parts = name
                    .0
                    .iter()
                    .map(|p| match p {
                        ObjectNamePart::Identifier(i) => Ok(i.value.clone()),
                        ObjectNamePart::Function(_) => Err(refuse("A function in a table name")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if final_ {
                    return Err(later("FINAL", 27));
                }
                if let Some(f) = function {
                    self.resolution.table_functions.insert(f);
                    return Ok(());
                }
                self.resolution.tables.push(TableRead {
                    name: parts,
                    final_,
                });
                Ok(())
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                if *lateral {
                    return Err(refuse("LATERAL subqueries"));
                }
                if sample.is_some() {
                    return Err(later("SAMPLE", 35));
                }
                if let Some(a) = alias {
                    self.alias(a)?;
                }
                self.query(subquery)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                if let Some(a) = alias {
                    self.alias(a)?;
                }
                self.table_with_joins(table_with_joins)
            }
            TableFactor::TableFunction { expr, .. } => {
                Err(refuse(format!("The table function TABLE({expr})")))
            }
            TableFactor::Function { name, .. } => {
                let written = name.to_string();
                if disabled_table_function(&written) {
                    return Err(disabled(&written));
                }
                Err(refuse(format!("The table function {written}")))
            }
            TableFactor::UNNEST { .. } => Err(refuse("UNNEST in FROM")),
            TableFactor::JsonTable { .. } | TableFactor::OpenJsonTable { .. } => {
                Err(refuse("JSON_TABLE"))
            }
            TableFactor::Pivot { .. } | TableFactor::Unpivot { .. } => {
                Err(refuse("PIVOT / UNPIVOT"))
            }
            TableFactor::MatchRecognize { .. } => Err(refuse("MATCH_RECOGNIZE")),
            TableFactor::XmlTable { .. } => Err(refuse("XMLTABLE")),
            TableFactor::SemanticView { .. } => Err(refuse("SEMANTIC_VIEW")),
        }
    }

    /// Classifies the table function `name(args)` (plan HE1 Task 38).
    fn table_function(
        &mut self,
        name: &ObjectName,
        args: &mut TableFunctionArgs,
    ) -> Result<TableFunction, ChError> {
        let written = match name.0.as_slice() {
            [ObjectNamePart::Identifier(i)] => i.value.clone(),
            _ => return Err(refuse(format!("The table function {name}"))),
        };
        if disabled_table_function(&written) {
            return Err(disabled(&written));
        }
        let TableFunctionArgs { args, settings } = args;
        if settings.is_some() {
            return Err(refuse(format!("SETTINGS in the arguments of {written}")));
        }
        if written == "clusterAllReplicas" {
            return cluster_read(&written, args).map(TableFunction::Local);
        }
        let Some((_, max_args)) = SAFE_TABLE_FUNCTIONS.iter().find(|(n, _)| *n == written) else {
            return Err(refuse(format!("The table function {written}")));
        };
        if args.len() > *max_args {
            return Err(ChError::number_of_arguments_doesnt_match(format!(
                "Table function '{written}' requires at most {max_args} arguments, got {}",
                args.len()
            )));
        }
        for a in args.iter_mut() {
            match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) if constant_count(e) => {
                    self.expr(e)?;
                }
                other => {
                    return Err(refuse(format!(
                        "The argument {other} of table function {written} (only numbers)"
                    )));
                }
            }
        }
        Ok(TableFunction::Safe(written))
    }

    fn window_spec(&mut self, w: &mut WindowSpec) -> Result<(), ChError> {
        let WindowSpec {
            window_name: _,
            partition_by,
            order_by,
            window_frame,
        } = w;
        for e in partition_by {
            self.expr(e)?;
        }
        for o in order_by {
            self.order_by_expr(o)?;
        }
        if let Some(WindowFrame {
            units: _,
            start_bound: _,
            end_bound: _,
        }) = window_frame
        {}
        Ok(())
    }

    fn function(&mut self, f: &mut Function) -> Result<Option<Expr>, ChError> {
        let Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            filter,
            null_treatment,
            over,
            within_group,
        } = f;
        if *uses_odbc_syntax {
            return Err(refuse("ODBC function syntax"));
        }
        if filter.is_some() {
            return Err(refuse("FILTER (WHERE …) on an aggregate"));
        }
        if null_treatment.is_some() {
            return Err(refuse("IGNORE NULLS / RESPECT NULLS"));
        }
        if !within_group.is_empty() {
            return Err(refuse("WITHIN GROUP"));
        }
        let written = match name.0.as_slice() {
            [ObjectNamePart::Identifier(i)] => i.value.clone(),
            _ => return Err(refuse(format!("The qualified function name {name}"))),
        };
        // Resolved by [`crate::scope`] after the guard: a matcher, `untuple`,
        // and an alias inside an expression (`__ch_alias(x, n)`).
        if matches!(parameters, FunctionArguments::None)
            && (written.eq_ignore_ascii_case("columns")
                || written == "untuple"
                || written == "__ch_alias")
        {
            if written != "untuple" && written != "__ch_alias" {
                return Ok(None);
            }
            if let FunctionArguments::List(list) = args {
                let n = if written == "__ch_alias" {
                    1
                } else {
                    list.args.len()
                };
                for a in list.args.iter_mut().take(n) {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a {
                        self.expr(x)?;
                    }
                }
            }
            if written == "untuple" {
                self.resolution.functions.insert("tupleElement".into());
            }
            return Ok(None);
        }
        // A parametric aggregate's parameters (`topK(10)(x)`) are literals,
        // carried in the name it is planned under (plan HE1 Task 28).
        let params = match parameters {
            FunctionArguments::None => Vec::new(),
            FunctionArguments::List(list) if list.duplicate_treatment.is_none() && list.clauses.is_empty() => {
                list.args.iter().map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => param(e),
                    _ => None,
                }).collect::<Option<Vec<_>>>().ok_or_else(|| ChError::bad_arguments(format!(
                    "Parameter for function '{written}' expected to have constant value. Actual: {parameters}"
                )))?
            }
            _ => return Err(refuse(format!("The parameters of {written}"))),
        };
        // They are planned as part of the name (below), not as a call.
        *parameters = FunctionArguments::None;
        // `CAST(x, 'T')`, `_CAST(x, 'T')`: a cast to the ClickHouse type text.
        if (written.eq_ignore_ascii_case("cast") || written == "_CAST")
            && let FunctionArguments::List(list) = args
            && let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(x)),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(t),
                    ..
                }))),
            ] = list.args.as_slice()
            && list.duplicate_treatment.is_none()
            && list.clauses.is_empty()
        {
            let mut x = x.clone();
            self.expr(&mut x)?;
            self.resolution.functions.insert(if written == "_CAST" {
                "_CAST".to_string()
            } else {
                "CAST".to_string()
            });
            return Ok(Some(cast_call(x, t)));
        }
        let known = functions::resolve(&written).ok_or_else(|| {
            ChError::unknown_function(format!("Function with name `{written}` does not exist"))
        })?;
        self.resolution.functions.insert(known.canonical.clone());
        if !params.is_empty() && !known.aggregate {
            return Err(ChError {
                code: 309,
                name: "FUNCTION_CANNOT_HAVE_PARAMETERS",
                message: format!("Function {written} cannot have parameters"),
            });
        }
        // `optimize_injective_functions_inside_uniq` (on by default): an
        // injective function of one argument inside `uniq*` is dropped, so
        // `uniq(toString(x))` hashes `x` (plan HE1 Task 29, R29.6).
        if known.aggregate
            && over.is_none()
            && UNIQ_FUNCTIONS.contains(&known.canonical.as_str())
            && let FunctionArguments::List(list) = args
        {
            for a in &mut list.args {
                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = a {
                    while let Some(inner) = injective_argument(e) {
                        *e = inner;
                    }
                }
            }
        }
        let mut planned = known.canonical.clone();
        // The outermost `-If` of an aggregate is DataFusion's `FILTER (WHERE
        // cond)`, its last argument (plan HE1 Task 28); an inner one, or one
        // over a window, is the `-If` wrapper of `loams-house-exec`.
        if known.aggregate
            && over.is_none()
            && let Some((base, combinators)) = crate::aggregates::split(&known.canonical)
            && combinators.first() == Some(&crate::aggregates::Combinator::If)
            && let FunctionArguments::List(list) = args
            && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(_))) = list.args.last()
            && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(mut cond))) = list.args.pop()
        {
            self.expr(&mut cond)?;
            *filter = Some(Box::new(cond));
            planned = crate::aggregates::AggregateName {
                base,
                combinators: combinators[1..].to_vec(),
                params: Vec::new(),
            }
            .function();
        }
        // ClickHouse's `count()` and `count(*)` count rows: `count(1)` here
        // (the column name was taken from the text before this rewrite), also
        // under combinators (`countOrNull()`). Under `-State` the planned
        // name ends in `()` so the state's type is `AggregateFunction(count)`
        // as ClickHouse's, not the stand-in's (plan HE1 Task 29, R29.5).
        let mut rows_only = false;
        if planned == "count"
            || (known.aggregate
                && crate::aggregates::split(&planned).is_some_and(|(b, _)| b == "count"))
        {
            let one = || {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::Number("1".into(), false).into(),
                )))
            };
            match args {
                FunctionArguments::List(list)
                    if list.args.is_empty()
                        || matches!(
                            list.args.as_slice(),
                            [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                        ) =>
                {
                    list.args = vec![one()];
                    rows_only = true;
                }
                FunctionArguments::None => {
                    *args = FunctionArguments::List(FunctionArgumentList {
                        duplicate_treatment: None,
                        args: vec![one()],
                        clauses: vec![],
                    });
                    rows_only = true;
                }
                _ => {}
            }
        }
        let planned = if known.aggregate {
            let n = crate::aggregates::planned_name(&planned, &params);
            let state = crate::aggregates::split(&planned)
                .is_some_and(|(_, c)| c.contains(&crate::aggregates::Combinator::State));
            if rows_only && state && params.is_empty() {
                format!("{n}()")
            } else {
                n
            }
        } else if known.canonical == "mapFilter" && one_parameter_lambda_first(args) {
            MAP_FILTER_TUPLE.to_string()
        } else {
            functions::internal_name(&planned)
        };
        *name = ObjectName::from(vec![Ident::with_quote('"', planned)]);
        match args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(q) => self.query(q)?,
            FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: _,
                args,
                clauses,
            }) => {
                if !clauses.is_empty() {
                    return Err(refuse(format!("Clauses inside the arguments of {written}")));
                }
                for a in args {
                    match a {
                        FunctionArg::Unnamed(e)
                        | FunctionArg::Named { arg: e, .. }
                        | FunctionArg::ExprNamed { arg: e, .. } => match e {
                            FunctionArgExpr::Expr(x) => self.expr(x)?,
                            FunctionArgExpr::Wildcard => {}
                            FunctionArgExpr::QualifiedWildcard(_)
                            | FunctionArgExpr::WildcardWithOptions(_) => {
                                return Err(refuse(format!("A wildcard argument of {written}")));
                            }
                        },
                    }
                }
            }
        }
        crate::temporal::fold_constant_args(&known.canonical, args);
        match over {
            None | Some(WindowType::NamedWindow(_)) => {}
            Some(WindowType::WindowSpec(spec)) => self.window_spec(spec)?,
        }
        Ok(None)
    }

    /// Walks (and rewrites) an expression.
    pub fn expr(&mut self, e: &mut Expr) -> Result<(), ChError> {
        if let Some(call) = special_form(e)? {
            *e = call;
            return self.expr(e);
        }
        match e {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => Ok(()),
            Expr::Value(v) => match &v.value {
                Value::Number(..)
                | Value::SingleQuotedString(_)
                | Value::Boolean(_)
                | Value::Null => Ok(()),
                other => Err(refuse(format!("The literal {other}"))),
            },
            Expr::Nested(x) | Expr::IsNull(x) | Expr::IsNotNull(x) => self.expr(x),
            Expr::UnaryOp { op, expr } => match op {
                UnaryOperator::Minus | UnaryOperator::Plus | UnaryOperator::Not => self.expr(expr),
                other => Err(refuse(format!("The operator {other}"))),
            },
            Expr::BinaryOp { left, op, right } => {
                if names::operator_function(op).is_none() {
                    return Err(refuse(format!("The operator {op}")));
                }
                self.expr(left)?;
                self.expr(right)
            }
            Expr::InList {
                expr,
                list,
                negated: _,
            } => {
                self.expr(expr)?;
                list.iter_mut().try_for_each(|x| self.expr(x))
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated: _,
            } => {
                self.expr(expr)?;
                self.query(subquery)
            }
            Expr::Between {
                expr,
                negated: _,
                low,
                high,
            } => {
                self.expr(expr)?;
                self.expr(low)?;
                self.expr(high)
            }
            // Rewritten to function calls by `special_form` above.
            Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::Position { .. }
            | Expr::Substring { .. }
            | Expr::Trim { .. } => Err(ChError::logical_error(format!(
                "{e} reached the guard unrewritten"
            ))),
            Expr::Cast {
                kind,
                expr,
                data_type,
                array,
                format,
            } => {
                if matches!(kind, CastKind::TryCast | CastKind::SafeCast)
                    || *array
                    || format.is_some()
                {
                    return Err(refuse("TRY_CAST / SAFE_CAST / CAST … FORMAT"));
                }
                // `1::String` casts the literal's text (`CAST('1', 'String')`).
                let x = match (&*kind, expr.as_ref()) {
                    (
                        CastKind::DoubleColon,
                        Expr::Value(ValueWithSpan {
                            value: Value::Number(n, _),
                            ..
                        }),
                    ) => string_literal(n),
                    _ => {
                        let mut x = expr.as_ref().clone();
                        self.expr(&mut x)?;
                        x
                    }
                };
                let target = crate::context::type_text(data_type);
                self.resolution.functions.insert("CAST".to_string());
                *e = cast_call(x, &target);
                Ok(())
            }
            Expr::Case {
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => {
                if let Some(x) = operand {
                    self.expr(x)?;
                    let mut args = vec![x.as_ref().clone()];
                    for CaseWhen { condition, result } in conditions.iter_mut() {
                        self.expr(condition)?;
                        self.expr(result)?;
                        args.push(condition.clone());
                        args.push(result.clone());
                    }
                    match else_result {
                        Some(x) => {
                            self.expr(x)?;
                            args.push(x.as_ref().clone());
                        }
                        None => args.push(Expr::Value(Value::Null.into())),
                    }
                    self.resolution
                        .functions
                        .insert("caseWithExpression".to_string());
                    *e = engine_call("caseWithExpression", args);
                    return Ok(());
                }
                for CaseWhen { condition, result } in conditions {
                    self.expr(condition)?;
                    self.expr(result)?;
                }
                if let Some(x) = else_result {
                    self.expr(x)?;
                }
                Ok(())
            }
            Expr::Tuple(items) => {
                *e = call("tuple", std::mem::take(items));
                self.expr(e)
            }
            Expr::Array(Array { elem, named: _ }) => {
                *e = call("array", std::mem::take(elem));
                self.expr(e)
            }
            Expr::Function(f) => {
                if let Some(replacement) = self.function(f)? {
                    *e = replacement;
                }
                Ok(())
            }
            Expr::Subquery(q) => self.query(q),
            Expr::Exists {
                subquery,
                negated: _,
            } => self.query(subquery),
            Expr::Lambda(LambdaFunction {
                params,
                body,
                syntax: _,
            }) => {
                let params: Vec<&mut _> = match params {
                    OneOrManyWithParens::One(p) => vec![p],
                    OneOrManyWithParens::Many(ps) => ps.iter_mut().collect(),
                };
                for p in params {
                    if p.data_type.is_some() {
                        return Err(refuse("Typed lambda parameters"));
                    }
                    p.name.quote_style = Some('"');
                }
                self.expr(body)
            }
            // `INTERVAL n UNIT` and `EXTRACT(f FROM x)` are the calls ClickHouse
            // makes of them (plan HE1 Task 30, [`crate::temporal`]).
            Expr::Interval(iv) => {
                *e = crate::temporal::interval_call(iv)?;
                self.expr(e)
            }
            Expr::Extract {
                field,
                syntax: _,
                expr,
            } => {
                *e = crate::temporal::extract_call(field, (**expr).clone())?;
                self.expr(e)
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                let mut out = std::mem::replace(root.as_mut(), Expr::Value(Value::Null.into()));
                for access in std::mem::take(access_chain) {
                    out = match access {
                        AccessExpr::Subscript(Subscript::Index { index }) => {
                            call("arrayElement", vec![out, index])
                        }
                        AccessExpr::Dot(Expr::Identifier(i)) => call(
                            "tupleElement",
                            vec![out, Expr::Value(Value::SingleQuotedString(i.value).into())],
                        ),
                        AccessExpr::Dot(Expr::Value(ValueWithSpan {
                            value: Value::Number(n, l),
                            ..
                        })) => call(
                            "tupleElement",
                            vec![out, Expr::Value(Value::Number(n, l).into())],
                        ),
                        AccessExpr::Subscript(Subscript::Slice { .. }) => {
                            return Err(refuse("Array slices (`a[i:j]`); use arraySlice"));
                        }
                        AccessExpr::Dot(other) => {
                            return Err(refuse(format!("The field access .{other}")));
                        }
                    };
                }
                *e = out;
                self.expr(e)
            }
            Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_) => Err(refuse("IS TRUE / IS FALSE / IS UNKNOWN")),
            Expr::IsDistinctFrom(..) | Expr::IsNotDistinctFrom(..) => {
                Err(refuse("IS [NOT] DISTINCT FROM"))
            }
            Expr::JsonAccess { .. } => Err(refuse("JSON access operators")),
            Expr::IsNormalized { .. } => Err(refuse("IS NORMALIZED")),
            Expr::InUnnest { .. } => Err(refuse("IN UNNEST")),
            Expr::SimilarTo { .. } => Err(refuse("SIMILAR TO")),
            Expr::RLike { .. } => Err(refuse("RLIKE / REGEXP")),
            Expr::AnyOp { .. } | Expr::AllOp { .. } => Err(refuse("ANY / ALL comparisons")),
            Expr::Convert { .. } => Err(refuse("CONVERT")),
            Expr::AtTimeZone { .. } => Err(refuse("AT TIME ZONE")),
            Expr::Ceil { .. } | Expr::Floor { .. } => Err(refuse("CEIL/FLOOR … TO")),
            Expr::Overlay { .. } => Err(refuse("OVERLAY")),
            Expr::Collate { .. } => Err(refuse("COLLATE")),
            Expr::Prefixed { .. } => Err(refuse("Prefixed literals")),
            Expr::TypedString(_) => Err(refuse("Typed string literals (DATE '…')")),
            Expr::GroupingSets(_) | Expr::Cube(_) | Expr::Rollup(_) => {
                Err(later("GROUPING SETS / CUBE / ROLLUP", 34))
            }
            Expr::Struct { .. } => Err(refuse("STRUCT literals")),
            Expr::Named { .. } => Err(refuse("Named expressions")),
            Expr::Dictionary(fields) => {
                let mut args = Vec::with_capacity(fields.len() * 2);
                for DictionaryField { key, value } in std::mem::take(fields) {
                    args.push(match key.quote_style {
                        Some('\'') => Expr::Value(Value::SingleQuotedString(key.value).into()),
                        _ => Expr::Identifier(key),
                    });
                    args.push(*value);
                }
                *e = call("map", args);
                self.expr(e)
            }
            Expr::Map(Map { entries }) => {
                let mut args = Vec::with_capacity(entries.len() * 2);
                for MapEntry { key, value } in std::mem::take(entries) {
                    args.push(*key);
                    args.push(*value);
                }
                *e = call("map", args);
                self.expr(e)
            }
            Expr::MatchAgainst { .. } => Err(refuse("MATCH … AGAINST")),
            Expr::Wildcard(_) | Expr::QualifiedWildcard(..) => Ok(()),
            Expr::OuterJoin(_) => Err(refuse("(+) outer joins")),
            Expr::Prior(_) => Err(refuse("PRIOR")),
            Expr::MemberOf(_) => Err(refuse("MEMBER OF")),
        }
    }
}

/// A call of the engine's function `name` (registered under that name),
/// already resolved: the guard does not walk its name again.
fn engine_call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::with_quote('"', functions::internal_name(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|a| FunctionArg::Unnamed(FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// `_CAST(x, 't')`; a string literal cast to `String` stays the literal (a
/// bound `{p:String}` parameter), which Task 24's literal rules read as a
/// constant.
fn cast_call(x: Expr, t: &str) -> Expr {
    if t == "String"
        && matches!(
            &x,
            Expr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(_),
                ..
            })
        )
    {
        return x;
    }
    engine_call("_CAST", vec![x, string_literal(t)])
}

/// A string literal.
fn string_literal(s: &str) -> Expr {
    Expr::Value(Value::SingleQuotedString(s.to_string()).into())
}

/// Whether `e` holds a `COLUMNS(…)` matcher (outside subqueries).
fn has_columns_matcher(e: &Expr) -> bool {
    struct Find(bool);
    impl crate::scope::Walk for Find {
        fn expr(&mut self, e: &mut Expr) -> Result<(), ChError> {
            if let Expr::Function(f) = e
                && f.name.to_string().eq_ignore_ascii_case("columns")
            {
                self.0 = true;
                return Ok(());
            }
            crate::scope::children(e, self)
        }
        fn query(&mut self, _q: &mut Query) -> Result<(), ChError> {
            Ok(())
        }
    }
    let mut f = Find(false);
    let _ = crate::scope::Walk::expr(&mut f, &mut e.clone());
    f.0
}

/// The table functions the engine runs, with their most arguments (plan HE1
/// Task 38): they read nothing outside the statement.
pub const SAFE_TABLE_FUNCTIONS: &[(&str, usize)] = &[
    ("numbers", 3),
    ("numbers_mt", 3),
    ("zeros", 1),
    ("zeros_mt", 1),
];

/// The table functions that reach outside the namespace: `344`, never built
/// (D1558; `conformance/clickhouse/matrix/classes.toml`'s `disabled` table
/// functions, `disabled_table_functions_match_the_matrix`).
pub const DISABLED_TABLE_FUNCTIONS: &[&str] = &[
    "file",
    "fileCluster",
    "filesystem",
    "url",
    "urlCluster",
    "remote",
    "remoteSecure",
    "cluster",
    "clusterAllReplicas",
    "mysql",
    "postgresql",
    "odbc",
    "jdbc",
    "sqlite",
    "mongodb",
    "redis",
    "hdfs",
    "hdfsCluster",
    "hive",
    "s3",
    "s3Cluster",
    "gcs",
    "oss",
    "cosn",
    "azureBlobStorage",
    "azureBlobStorageCluster",
    "executable",
    "dictionary",
    "ytsaurus",
    "arrowFlight",
    "arrowflight",
    "bigquery",
    "arrowstream",
    "loop",
    "eval",
    "fuzzJSON",
    "fuzzQuery",
    "viewIfPermitted",
    "viewExplain",
];

/// The prefixes of disabled table functions (the matrix's `prefixes`).
pub const DISABLED_TABLE_FUNCTION_PREFIXES: &[&str] = &[
    "iceberg",
    "deltaLake",
    "hudi",
    "paimon",
    "prometheusQuery",
    "timeSeries",
    "mergeTree",
];

/// Whether `name` is a table function that reaches outside the namespace.
/// Case is ignored, so no spelling slips past the refusal.
/// `clusterAllReplicas(c, system.t)` is the one form read locally
/// ([`Guard`]'s `cluster_read`, HE1 R9.62); it is checked before this.
pub fn disabled_table_function(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    (lower != "clusterallreplicas"
        && DISABLED_TABLE_FUNCTIONS
            .iter()
            .any(|d| d.eq_ignore_ascii_case(name)))
        || DISABLED_TABLE_FUNCTION_PREFIXES
            .iter()
            .any(|p| lower.starts_with(&p.to_ascii_lowercase()))
}

fn disabled(name: &str) -> ChError {
    ChError::support_is_disabled(format!(
        "Table function {name} is disabled in the Loams House: it reaches outside the namespace"
    ))
}

/// What a table function in `FROM` turned out to be.
enum TableFunction {
    /// One of [`SAFE_TABLE_FUNCTIONS`], by name.
    Safe(String),
    /// A local table to read in its place.
    Local(ObjectName),
}

/// `clusterAllReplicas(<cluster>, system.<t>)` as `system.<t>` (HE1 R9.62):
/// every cluster of a one-node House is that node. Any other form reaches
/// another table's data or another host, and is `344`.
fn cluster_read(written: &str, args: &[FunctionArg]) -> Result<ObjectName, ChError> {
    let cluster_name = |e: &Expr| {
        matches!(
            e,
            Expr::Identifier(_)
                | Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(_),
                    ..
                })
        )
    };
    if let [
        FunctionArg::Unnamed(FunctionArgExpr::Expr(c)),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::CompoundIdentifier(parts))),
    ] = args
        && cluster_name(c)
        && let [db, table] = parts.as_slice()
        && db.value == "system"
    {
        return Ok(ObjectName::from(vec![
            Ident::new("system"),
            Ident::new(table.value.clone()),
        ]));
    }
    Err(disabled(written))
}

/// A table function's count argument: a number literal (`numbers(10)`,
/// `numbers(18446744073709551615)`).
fn constant_count(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Value(ValueWithSpan {
            value: Value::Number(..),
            ..
        })
    )
}

fn setting_text(v: &Expr) -> String {
    match v {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s),
            ..
        }) => s.clone(),
        other => other.to_string(),
    }
}

/// The aggregates `UniqInjectiveFunctionsEliminationPass` rewrites.
const UNIQ_FUNCTIONS: &[&str] = &[
    "uniq",
    "uniqExact",
    "uniqHLL12",
    "uniqCombined",
    "uniqCombined64",
    "uniqTheta",
];

/// One-argument functions whose `isInjective` is true and which keep their
/// argument's nullability (so the `Null` combinator skips the same rows):
/// `toString`, `negate`, `bitNot`, `reverse`, `materialize`, `hex`,
/// `UUIDNumToString`, `IPv6NumToString` and `IPv4NumToString` (26.9's
/// `src/Functions`). `tuple` is left alone: `tuple(Nullable)` is not
/// `Nullable`.
const INJECTIVE_UNARY: &[&str] = &[
    "toString",
    "negate",
    "bitNot",
    "reverse",
    "materialize",
    "hex",
    "UUIDNumToString",
    "IPv6NumToString",
    "IPv4NumToString",
];

/// The argument of `e` when `e` is a call of an injective one-argument
/// function (`toString(x)` → `x`).
fn injective_argument(e: &Expr) -> Option<Expr> {
    let Expr::Function(f) = e else {
        return None;
    };
    if f.over.is_some() || f.filter.is_some() || !matches!(f.parameters, FunctionArguments::None) {
        return None;
    }
    let name = f.name.to_string();
    let known = functions::resolve(name.trim_matches('"'))?;
    if known.aggregate || !INJECTIVE_UNARY.contains(&known.canonical.as_str()) {
        return None;
    }
    let FunctionArguments::List(list) = &f.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    match list.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(x))] => Some(x.clone()),
        _ => None,
    }
}

/// A parametric aggregate's parameter: a literal number or string, possibly
/// negated, or a bound query parameter (`_CAST(7, 'UInt8')`).
fn param(e: &Expr) -> Option<crate::aggregates::Param> {
    use crate::aggregates::Param;
    match e {
        Expr::Value(ValueWithSpan {
            value: Value::Number(n, _),
            ..
        }) => crate::aggregates::number(n),
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
            ..
        }) => Some(Param::String(s.clone())),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match param(expr)? {
            Param::UInt(v) => i64::try_from(v)
                .ok()
                .and_then(i64::checked_neg)
                .map(Param::Int),
            Param::Float(v) => Some(Param::Float(-v)),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => param(expr),
        Expr::Nested(inner) => param(inner),
        Expr::Function(f) => {
            let name = f.name.to_string();
            if !(name == "_CAST" || name.eq_ignore_ascii_case("cast")) {
                return None;
            }
            match &f.args {
                FunctionArguments::List(list) => match list.args.first() {
                    Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(x))) => param(x),
                    _ => None,
                },
                _ => None,
            }
        }
        Expr::Cast { expr, .. } => param(expr),
        _ => None,
    }
}
