//! Which columns an SQL text gives, and which columns of its tables each of them is made from.
//!
//! Whatever cannot be told is said to be unclear; nothing is guessed.

use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;

use sqlparser::ast::*;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

/// How much of a value can still be seen in what is made from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Seen {
    /// It only decides or is counted.
    Counted,
    /// Behind `mask_pii`, `tokenize_pii` or `hash_pii`.
    Masked,
    Raw,
}

/// Table and column.
pub type Origins = BTreeMap<(String, String), Seen>;

#[derive(Debug, Clone, Default)]
pub struct SqlColumn {
    pub name: String,
    pub from: Origins,
    /// The formula; `None` for a value taken over as it is.
    pub how: Option<String>,
    /// Why `from` may be wrong or incomplete.
    pub unclear: Option<String>,
    /// It has no name of its own, and the engine makes one up.
    pub nameless: bool,
}

impl SqlColumn {
    pub fn plain(name: &str, table: &str) -> Self {
        let from = Origins::from([((table.to_string(), name.to_string()), Seen::Raw)]);
        Self { name: name.to_string(), from, ..Self::default() }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Relation {
    pub columns: Vec<SqlColumn>,
    /// Tables that may give more columns, under the names they have there.
    pub rest: Vec<String>,
    pub unclear: Option<String>,
}

impl Relation {
    pub fn is_complete(&self) -> bool {
        self.rest.is_empty() && self.unclear.is_none()
    }

    /// `None` if there is no such column.
    fn column(&self, name: &str) -> Option<SqlColumn> {
        let found = self.columns.iter().find(|c| c.name == name).or_else(|| self.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)));
        if let Some(c) = found {
            return Some(c.clone());
        }
        if self.is_complete() {
            return None;
        }
        let from = self.rest.iter().map(|t| ((t.clone(), name.to_string()), Seen::Raw)).collect();
        let unclear = match (&self.unclear, self.rest.as_slice()) {
            (Some(u), _) => Some(u.clone()),
            (None, [_]) => None,
            (None, all) => Some(format!("'{name}' may come from {}", all.join(" or "))),
        };
        Some(SqlColumn { name: name.to_string(), from, unclear, ..SqlColumn::default() })
    }

    fn rename(&mut self, names: &[TableAliasColumnDef]) {
        for (c, n) in self.columns.iter_mut().zip(names) {
            c.name = plain(&n.name);
            c.nameless = false;
        }
    }
}

/// What a statement writes into a table.
#[derive(Debug, Clone)]
pub struct Write {
    pub table: String,
    pub gives: Relation,
}

/// The columns of one query. `table` tells what a table holds.
pub fn query_columns(sql: &str, table: &dyn Fn(&str) -> Relation) -> Result<Relation, String> {
    match parse(sql)?.as_slice() {
        [Statement::Query(q)] => Ok(Resolver::new(table).query(q)),
        _ => Err("it is not one SELECT".to_string()),
    }
}

/// Columns that are written in one query and that none of its tables has, each with the names to choose
/// from. Only what is sure: nothing is said where a table may have more columns. `ORDER BY` is left out.
pub fn unknown_columns(sql: &str, table: &dyn Fn(&str) -> Relation) -> Vec<(String, Vec<String>)> {
    let Ok(all) = parse(sql) else { return Vec::new() };
    let [Statement::Query(q)] = all.as_slice() else { return Vec::new() };
    let mut r = Resolver::new(table);
    r.query(q);
    r.unknown
}

/// One value, with the columns it can use.
pub fn value_columns(sql: &str, columns: Relation) -> SqlColumn {
    let parsed = Parser::new(&GenericDialect {}).try_with_sql(sql).and_then(|mut p| p.parse_expr());
    match parsed {
        Ok(e) => {
            let none = |_: &str| Relation::default();
            let mut r = Resolver::new(&none);
            r.scopes.push(Scope { tables: vec![(None, columns)], merged: Vec::new() });
            r.value(&e)
        }
        // It may be made from anything.
        Err(e) => SqlColumn {
            from: columns.columns.into_iter().flat_map(|c| c.from).collect(),
            how: Some(one_line(sql)),
            unclear: Some(format!("the formula cannot be read: {e}")),
            ..SqlColumn::default()
        },
    }
}

/// What a script writes, with the statements that nobody can look into.
pub fn script_writes(sql: &str, table: &dyn Fn(&str) -> Relation) -> (Vec<Write>, Vec<String>) {
    let statements = match parse(sql) {
        Ok(s) => s,
        Err(_) => return (Vec::new(), vec![one_line(sql)]),
    };
    let (mut writes, mut unclear) = (Vec::new(), Vec::new());
    for s in &statements {
        let mut r = Resolver::new(table);
        match s {
            Statement::Insert(Insert { table: TableObject::TableName(name), columns, source: Some(q), .. }) => {
                let mut gives = r.query(q);
                if !columns.is_empty() {
                    if gives.is_complete() && gives.columns.len() == columns.len() {
                        for (c, n) in gives.columns.iter_mut().zip(columns) {
                            c.name = last(n);
                        }
                    } else {
                        let why = "the order of its columns is not known".to_string();
                        gives.columns = columns.iter().map(|n| SqlColumn { name: last(n), unclear: Some(why.clone()), ..SqlColumn::default() }).collect();
                        gives = Relation { columns: gives.columns, ..Relation::default() };
                    }
                } else {
                    // The columns go by their place, and only the database knows their names.
                    gives.unclear = Some("INSERT does not name the columns".to_string());
                }
                writes.push(Write { table: full(name), gives });
            }
            Statement::CreateTable(c) if c.query.is_some() => {
                let gives = r.query(c.query.as_ref().expect("checked"));
                writes.push(Write { table: full(&c.name), gives });
            }
            Statement::Update(u) => {
                let TableFactor::Table { name, .. } = &u.table.relation else {
                    unclear.push(one_line(&s.to_string()));
                    continue;
                };
                let mut from = vec![u.table.clone()];
                if let Some(UpdateTableFromKind::BeforeSet(t) | UpdateTableFromKind::AfterSet(t)) = &u.from {
                    from.extend(t.iter().cloned());
                }
                let scope = r.scope(&from);
                r.scopes.push(scope);
                let mut columns = Vec::new();
                for a in &u.assignments {
                    let value = r.value(&a.value);
                    match &a.target {
                        AssignmentTarget::ColumnName(n) => columns.push(SqlColumn { name: last(n), ..value }),
                        AssignmentTarget::Tuple(all) => columns.extend(all.iter().map(|n| SqlColumn { name: last(n), ..value.clone() })),
                    }
                }
                writes.push(Write { table: full(name), gives: Relation { columns, ..Relation::default() } });
            }
            Statement::Merge(_) | Statement::Call(_) | Statement::Execute { .. } => unclear.push(one_line(&s.to_string())),
            // The rest moves no values into a column: DELETE, TRUNCATE, SET, CREATE INDEX, …
            Statement::Insert(_) => unclear.push(one_line(&s.to_string())),
            _ => {}
        }
    }
    (writes, unclear)
}

fn parse(sql: &str) -> Result<Vec<Statement>, String> {
    let sql = if sql.contains("${") { crate::sql_names::readable(sql) } else { sql.to_string() };
    Parser::parse_sql(&GenericDialect {}, &sql).map_err(|e| format!("the SQL cannot be read: {e}"))
}

/// A name as the engine takes it: small letters, unless it is in quotes.
fn plain(i: &Ident) -> String {
    if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() }
}

fn full(name: &ObjectName) -> String {
    name.0.iter().map(|p| p.as_ident().map_or_else(|| p.to_string(), plain)).collect::<Vec<_>>().join(".")
}

fn last(name: &ObjectName) -> String {
    name.0.last().map_or_else(String::new, |p| p.as_ident().map_or_else(|| p.to_string(), plain))
}

pub fn one_line(sql: &str) -> String {
    sql.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn add(into: &mut Origins, from: Origins, seen: Seen) {
    for (k, s) in from {
        let s = s.min(seen);
        into.entry(k).and_modify(|x| *x = (*x).max(s)).or_insert(s);
    }
}

#[derive(Debug, Clone, Default)]
struct Scope {
    tables: Vec<(Option<String>, Relation)>,
    /// Columns that a join with USING makes one of.
    merged: Vec<String>,
}

struct Resolver<'a> {
    table: &'a dyn Fn(&str) -> Relation,
    /// `WITH`, the innermost last.
    named: Vec<HashMap<String, Relation>>,
    /// The innermost last.
    scopes: Vec<Scope>,
    unknown: Vec<(String, Vec<String>)>,
}

impl<'a> Resolver<'a> {
    fn new(table: &'a dyn Fn(&str) -> Relation) -> Self {
        Self { table, named: Vec::new(), scopes: Vec::new(), unknown: Vec::new() }
    }

    fn query(&mut self, q: &Query) -> Relation {
        self.named.push(HashMap::new());
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            let name = plain(&cte.alias.name);
            if let (true, SetExpr::SetOperation { left, .. }) = (q.with.as_ref().is_some_and(|w| w.recursive), &*cte.query.body) {
                // What the first part gives is what the second part finds under this name.
                let mut start = self.set(left);
                start.rename(&cte.alias.columns);
                self.name(&name, start);
            }
            let mut r = self.query(&cte.query);
            r.rename(&cte.alias.columns);
            self.name(&name, r);
        }
        let out = self.set(&q.body);
        self.named.pop();
        out
    }

    fn name(&mut self, name: &str, r: Relation) {
        self.named.last_mut().expect("pushed by the query").insert(name.to_string(), r);
    }

    fn set(&mut self, e: &SetExpr) -> Relation {
        match e {
            SetExpr::Select(s) => self.select(s),
            SetExpr::Query(q) => self.query(q),
            SetExpr::Values(v) => {
                let n = v.rows.first().map_or(0, |r| r.content.len());
                let how = Some("a fixed value".to_string());
                Relation { columns: (1..=n).map(|i| SqlColumn { name: format!("column{i}"), how: how.clone(), ..SqlColumn::default() }).collect(), ..Relation::default() }
            }
            SetExpr::SetOperation { left, op, right, set_quantifier } => {
                let (mut l, r) = (self.set(left), self.set(right));
                if !matches!(op, SetOperator::Union) {
                    // The rows are those of the left side.
                    return l;
                }
                let by_name = matches!(set_quantifier, SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName);
                let by_place = !by_name && l.is_complete() && r.is_complete() && l.columns.len() == r.columns.len();
                for (i, c) in r.columns.into_iter().enumerate() {
                    let same = if by_place { l.columns.get_mut(i) } else { l.columns.iter_mut().find(|x| x.name.eq_ignore_ascii_case(&c.name)) };
                    match same {
                        Some(x) => merge(x, c),
                        None => l.columns.push(c),
                    }
                }
                l.rest.extend(r.rest);
                l.rest.sort();
                l.rest.dedup();
                l.unclear = l.unclear.or(r.unclear);
                l
            }
            other => Relation { unclear: Some(format!("cannot follow '{}'", one_line(&other.to_string()))), ..Relation::default() },
        }
    }

    fn select(&mut self, s: &Select) -> Relation {
        let scope = self.scope(&s.from);
        self.scopes.push(scope);
        let mut out = Relation::default();
        if !s.lateral_views.is_empty() {
            out.unclear = Some("cannot follow LATERAL VIEW".to_string());
        }
        if s.projection.is_empty() {
            self.all(None, &WildcardAdditionalOptions::default(), &mut out);
        }
        for item in &s.projection {
            match item {
                SelectItem::UnnamedExpr(e) => {
                    let name = match e {
                        Expr::Identifier(i) => Some(plain(i)),
                        Expr::CompoundIdentifier(p) => p.last().map(plain),
                        _ => None,
                    };
                    let value = self.value(e);
                    out.columns.push(SqlColumn { nameless: name.is_none(), name: name.unwrap_or_else(|| one_line(&e.to_string())), ..value });
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let value = self.value(expr);
                    out.columns.push(SqlColumn { name: plain(alias), ..value });
                }
                SelectItem::Wildcard(o) => self.all(None, o, &mut out),
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => self.all(Some(&last(n)), o, &mut out),
                other => out.unclear = Some(format!("cannot follow '{other}'")),
            }
        }
        // These give no values; only their names are looked at. What is after WHERE can use the names
        // of the results too.
        if let Some(e) = &s.selection {
            self.value(e);
        }
        let known = self.unknown.len();
        if let GroupByExpr::Expressions(all, _) = &s.group_by {
            all.iter().for_each(|e| drop(self.value(e)));
        }
        if let Some(e) = &s.having {
            self.value(e);
        }
        let later = self.unknown.split_off(known);
        self.unknown.extend(later.into_iter().filter(|(n, _)| !out.columns.iter().any(|c| c.name.eq_ignore_ascii_case(n))));
        self.scopes.pop();
        out
    }

    /// `*`, or `t.*`.
    fn all(&mut self, only: Option<&str>, options: &WildcardAdditionalOptions, out: &mut Relation) {
        let scope = self.scopes.last().cloned().unwrap_or_default();
        let mut found = Relation::default();
        let mut seen: Vec<String> = Vec::new();
        let mut any = false;
        for (alias, r) in &scope.tables {
            if only.is_some_and(|o| !alias.as_ref().is_some_and(|a| a.eq_ignore_ascii_case(o))) {
                continue;
            }
            any = true;
            for c in &r.columns {
                let one = only.is_none() && scope.merged.iter().any(|m| m.eq_ignore_ascii_case(&c.name));
                if one && seen.contains(&c.name.to_lowercase()) {
                    continue;
                }
                if one {
                    seen.push(c.name.to_lowercase());
                }
                found.columns.push(c.clone());
            }
            found.rest.extend(r.rest.iter().cloned());
            found.unclear = found.unclear.or(r.unclear.clone());
        }
        if !any {
            found.unclear = Some(format!("'{}.*' names no table", only.unwrap_or_default()));
        }
        let mut without: Vec<String> = Vec::new();
        if let Some(e) = &options.opt_except {
            without.extend(std::iter::once(&e.first_element).chain(&e.additional_elements).map(plain));
        }
        match &options.opt_exclude {
            Some(ExcludeSelectItem::Single(n)) => without.push(last(n)),
            Some(ExcludeSelectItem::Multiple(all)) => without.extend(all.iter().map(last)),
            None => {}
        }
        found.columns.retain(|c| !without.iter().any(|w| w.eq_ignore_ascii_case(&c.name)));
        for r in options.opt_replace.iter().flat_map(|r| &r.items) {
            let (value, name) = (self.value(&r.expr), plain(&r.column_name));
            found.columns.iter_mut().filter(|c| c.name.eq_ignore_ascii_case(&name)).for_each(|c| *c = SqlColumn { name: c.name.clone(), ..value.clone() });
        }
        let renamed: &[IdentWithAlias] = match &options.opt_rename {
            Some(RenameSelectItem::Single(one)) => std::slice::from_ref(one),
            Some(RenameSelectItem::Multiple(all)) => all,
            None => &[],
        };
        for r in renamed {
            found.columns.iter_mut().filter(|c| c.name.eq_ignore_ascii_case(&r.ident.value)).for_each(|c| c.name = plain(&r.alias));
        }
        if options.opt_ilike.is_some() {
            found.unclear = Some("cannot follow * ILIKE".to_string());
        }
        out.columns.append(&mut found.columns);
        out.rest.append(&mut found.rest);
        out.rest.sort();
        out.rest.dedup();
        out.unclear = out.unclear.take().or(found.unclear);
    }

    fn scope(&mut self, from: &[TableWithJoins]) -> Scope {
        // A LATERAL subquery sees the tables before it, so they are in place while it is read.
        self.scopes.push(Scope::default());
        for t in from {
            self.with_joins(t);
        }
        self.scopes.pop().expect("pushed above")
    }

    fn here(&mut self) -> &mut Scope {
        self.scopes.last_mut().expect("in a scope")
    }

    fn with_joins(&mut self, t: &TableWithJoins) {
        let first = self.here().tables.len();
        self.factor(&t.relation);
        for j in &t.joins {
            let before = self.here().tables.len();
            self.factor(&j.relation);
            use JoinOperator::*;
            match &j.join_operator {
                Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) | StraightJoin(c)
                | AsOf { constraint: c, .. } => {
                    let names: Vec<String> = match c {
                        JoinConstraint::Using(names) => names.iter().map(last).collect(),
                        JoinConstraint::Natural => {
                            let tables = &self.here().tables;
                            let has = |t: &[(Option<String>, Relation)], n: &str| t.iter().any(|(_, r)| r.columns.iter().any(|c| c.name.eq_ignore_ascii_case(n)));
                            let right = tables[before..].iter().flat_map(|(_, r)| &r.columns);
                            right.map(|c| c.name.clone()).filter(|n| has(&tables[..before], n)).collect()
                        }
                        JoinConstraint::On(e) => {
                            self.value(e);
                            Vec::new()
                        }
                        JoinConstraint::None => Vec::new(),
                    };
                    self.here().merged.extend(names);
                }
                // Only one side gives columns.
                Semi(c) | LeftSemi(c) | Anti(c) | LeftAnti(c) => {
                    if let JoinConstraint::On(e) = c {
                        self.value(e);
                    }
                    self.here().tables.truncate(before);
                }
                RightSemi(_) | RightAnti(_) => {
                    self.here().tables.drain(first..before);
                }
                _ => {}
            }
        }
    }

    fn factor(&mut self, f: &TableFactor) {
        let name_of = |a: &Option<TableAlias>| a.as_ref().map(|a| plain(&a.name));
        let (alias, mut r, names) = match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                let text = full(name);
                let named = self.named.iter().rev().find_map(|n| n.get(&text)).cloned();
                (Some(name_of(alias).unwrap_or_else(|| last(name))), named.unwrap_or_else(|| (self.table)(&text)), alias)
            }
            TableFactor::Derived { subquery, alias, .. } => (name_of(alias), self.query(subquery), alias),
            TableFactor::NestedJoin { table_with_joins, alias: None } => return self.with_joins(table_with_joins),
            TableFactor::UNNEST { alias, array_exprs, .. } => {
                let columns = array_exprs.iter().map(|e| SqlColumn { nameless: true, how: Some(one_line(&f.to_string())), ..self.value(e) }).collect();
                (name_of(alias), Relation { columns, ..Relation::default() }, alias)
            }
            other => {
                let alias = match other {
                    TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::TableFunction { alias, .. } => alias,
                    _ => &None,
                };
                let how = one_line(&other.to_string());
                let named = alias.iter().flat_map(|a| &a.columns).map(|c| SqlColumn { name: plain(&c.name), how: Some(how.clone()), ..SqlColumn::default() });
                let columns: Vec<_> = named.collect();
                let unclear = columns.is_empty().then(|| format!("cannot follow '{how}'"));
                (name_of(alias), Relation { columns, unclear, ..Relation::default() }, alias)
            }
        };
        if let Some(a) = names {
            r.rename(&a.columns);
        }
        self.here().tables.push((alias, r));
    }

    /// A column by its name, from the innermost query that has it.
    fn find(&mut self, parts: &[Ident]) -> SqlColumn {
        let name = parts.last().map(plain).unwrap_or_default();
        for scope in self.scopes.iter().rev() {
            if let [.., table, _] = parts {
                let of = |a: &Option<String>| a.as_ref().is_some_and(|a| a.eq_ignore_ascii_case(&table.value));
                if let Some(c) = scope.tables.iter().filter(|(a, _)| of(a)).find_map(|(_, r)| r.column(&name)) {
                    return c;
                }
                // `a.b` can be a field of the column `a` as well.
                let first = plain(&parts[0]);
                if let Some(c) = scope.tables.iter().filter(|(_, r)| r.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&first))).find_map(|(_, r)| r.column(&first)) {
                    return SqlColumn { how: Some(parts.iter().map(|p| p.to_string()).collect::<Vec<_>>().join(".")), ..c };
                }
                continue;
            }
            let has = |r: &Relation| r.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&name));
            let mut found: Vec<&Relation> = scope.tables.iter().map(|(_, r)| r).filter(|r| has(r)).collect();
            let sure = !found.is_empty();
            if !sure {
                found = scope.tables.iter().map(|(_, r)| r).filter(|r| !r.is_complete()).collect();
            }
            let mut all = found.iter().filter_map(|r| r.column(&name));
            let Some(mut first) = all.next() else { continue };
            for c in all {
                merge(&mut first, c);
            }
            if found.len() > 1 && !scope.merged.iter().any(|m| m.eq_ignore_ascii_case(&name)) {
                let tables: Vec<&str> = first.from.keys().map(|(t, _)| t.as_str()).collect();
                first.unclear.get_or_insert_with(|| format!("'{name}' may come from {}", tables.join(" or ")));
            }
            return first;
        }
        let text = parts.iter().map(|p| p.value.as_str()).collect::<Vec<_>>().join(".");
        let tables = || self.scopes.iter().flat_map(|s| &s.tables);
        let sure = tables().all(|(_, r)| r.is_complete() && !r.columns.iter().any(|c| c.nameless));
        if sure && tables().next().is_some() && !self.unknown.iter().any(|(t, _)| *t == text) {
            let of = |a: &Option<String>| match parts {
                [.., table, _] => a.as_ref().is_some_and(|a| a.eq_ignore_ascii_case(&table.value)),
                _ => true,
            };
            let mut has: Vec<String> = tables().filter(|(a, _)| of(a)).flat_map(|(_, r)| &r.columns).map(|c| c.name.clone()).collect();
            has.sort();
            has.dedup();
            self.unknown.push((text.clone(), has));
        }
        SqlColumn { name, unclear: Some(format!("no table has the column '{text}'")), ..SqlColumn::default() }
    }

    fn value(&mut self, e: &Expr) -> SqlColumn {
        match e {
            Expr::Nested(e) => return self.value(e),
            Expr::Identifier(i) => return self.find(std::slice::from_ref(i)),
            Expr::CompoundIdentifier(p) => return self.find(p),
            _ => {}
        }
        let mut found = Found { all: self, from: Origins::new(), unclear: None, seen: vec![Seen::Raw], skip: 0 };
        let _ = e.visit(&mut found);
        SqlColumn { from: found.from, unclear: found.unclear, how: Some(one_line(&e.to_string())), ..SqlColumn::default() }
    }
}

/// The same column from another place.
fn merge(into: &mut SqlColumn, c: SqlColumn) {
    add(&mut into.from, c.from, Seen::Raw);
    into.unclear = into.unclear.take().or(c.unclear);
    into.how = match (into.how.take(), c.how) {
        (Some(a), Some(b)) if a != b => Some(format!("{a} / {b}")),
        (a, b) => a.or(b),
    };
}

/// Collects the columns in a formula.
struct Found<'r, 'a> {
    all: &'r mut Resolver<'a>,
    from: Origins,
    unclear: Option<String>,
    /// How much shows of a column at this depth, the innermost last.
    seen: Vec<Seen>,
    /// Depth below something that has been dealt with as a whole.
    skip: usize,
}

const COUNTS: [&str; 10] =
    ["count", "count_if", "approx_distinct", "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "grouping"];
const MASKS: [&str; 3] = ["mask_pii", "tokenize_pii", "hash_pii"];

impl Found<'_, '_> {
    fn now(&self) -> Seen {
        *self.seen.last().expect("never empty")
    }

    fn take(&mut self, c: SqlColumn, seen: Seen) {
        add(&mut self.from, c.from, seen);
        self.unclear = self.unclear.take().or(c.unclear);
    }

    fn query(&mut self, q: &Query) {
        let r = self.all.query(q);
        self.unclear = self.unclear.take().or(r.unclear);
        let now = self.now();
        r.columns.into_iter().for_each(|c| self.take(c, now));
    }
}

impl Visitor for Found<'_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        if self.skip == 0 {
            self.query(q);
        }
        self.skip += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.skip -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        if self.skip > 0 {
            self.skip += 1;
            return ControlFlow::Continue(());
        }
        let mut now = self.now();
        match e {
            Expr::Identifier(i) => {
                let c = self.all.find(std::slice::from_ref(i));
                self.take(c, now);
            }
            Expr::CompoundIdentifier(p) => {
                let c = self.all.find(p);
                self.take(c, now);
            }
            Expr::Function(f) => {
                let name = last(&f.name);
                if COUNTS.contains(&name.as_str()) {
                    now = Seen::Counted;
                } else if MASKS.contains(&name.as_str()) {
                    now = now.min(Seen::Masked);
                }
                if f.over.is_some() || f.filter.is_some() {
                    // Rows are chosen and sorted by these; their values do not get into the result.
                    let mut decide = Found { all: &mut *self.all, from: Origins::new(), unclear: None, seen: vec![Seen::Counted], skip: 0 };
                    let _ = f.over.visit(&mut decide);
                    let _ = f.filter.visit(&mut decide);
                    let (from, unclear) = (decide.from, decide.unclear);
                    self.seen.push(now);
                    let _ = f.args.visit(self);
                    self.seen.pop();
                    self.take(SqlColumn { from, unclear, ..SqlColumn::default() }, Seen::Counted);
                    self.skip = 1;
                    return ControlFlow::Continue(());
                }
            }
            _ => {}
        }
        self.seen.push(now);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
        if self.skip > 0 {
            self.skip -= 1;
        } else {
            self.seen.pop();
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `t` and `u` with known columns; any other table without.
    fn table(name: &str) -> Relation {
        let of = |cols: &[&str]| Relation { columns: cols.iter().map(|c| SqlColumn::plain(c, name)).collect(), ..Relation::default() };
        match name {
            "t" => of(&["id", "name", "amt", "ccy"]),
            "u" => of(&["ccy", "rate", "name"]),
            _ => Relation { rest: vec![name.to_string()], ..Relation::default() },
        }
    }

    /// `a=t.id b=~t.name(mask_pii(name))`: `~` masked, `#` counted, `?` unclear.
    fn show(r: &Relation) -> String {
        let one = |c: &SqlColumn| {
            let from: Vec<String> = c.from.iter().map(|((t, c), s)| format!("{}{t}.{c}", match s { Seen::Raw => "", Seen::Masked => "~", Seen::Counted => "#" })).collect();
            format!("{}={}{}", c.name, from.join("+"), if c.unclear.is_some() { "?" } else { "" })
        };
        let mut out: Vec<String> = r.columns.iter().map(one).collect();
        out.extend(r.rest.iter().map(|t| format!("*{t}")));
        out.extend(r.unclear.iter().map(|_| "?".to_string()));
        out.join(" ")
    }

    #[test]
    fn every_column_is_followed_to_its_tables() {
        for (sql, expected) in [
            ("SELECT id AS k, name customer FROM t", "k=t.id customer=t.name"),
            ("SELECT * FROM t", "id=t.id name=t.name amt=t.amt ccy=t.ccy"),
            ("SELECT t.*, u.rate * amt AS hkd FROM t JOIN u ON t.ccy = u.ccy", "id=t.id name=t.name amt=t.amt ccy=t.ccy hkd=t.amt+u.rate"),
            ("SELECT * EXCEPT (amt, ccy) FROM t", "id=t.id name=t.name"),
            ("SELECT * FROM t JOIN u USING (ccy)", "id=t.id name=t.name amt=t.amt ccy=t.ccy rate=u.rate name=u.name"),
            ("SELECT ccy FROM t JOIN u USING (ccy)", "ccy=t.ccy+u.ccy"),
            ("SELECT t.id FROM t LEFT SEMI JOIN u ON t.ccy = u.ccy", "id=t.id"),
            ("WITH a AS (SELECT id, amt * 2 AS x FROM t), b(k, v) AS (SELECT * FROM a) SELECT v FROM b", "v=t.amt"),
            ("SELECT s.n FROM (SELECT upper(name) AS n FROM t) s", "n=t.name"),
            ("SELECT id AS a FROM t UNION ALL SELECT rate FROM u", "a=t.id+u.rate"),
            ("SELECT id AS a FROM t EXCEPT SELECT rate FROM u", "a=t.id"),
            ("SELECT mask_pii(name) AS m, concat('x', tokenize_pii(name)) AS n, mask_pii(name) || name AS o FROM t", "m=~t.name n=~t.name o=t.name"),
            ("SELECT count(name) AS n, count(*) AS m, max(name) AS x FROM t", "n=#t.name m= x=t.name"),
            ("SELECT sum(amt) OVER (PARTITION BY name ORDER BY id) AS s, row_number() OVER (ORDER BY id) AS r FROM t", "s=t.amt+#t.id+#t.name r=#t.id"),
            ("SELECT (SELECT max(rate) FROM u WHERE u.ccy = t.ccy) AS r FROM t WHERE name = 'x'", "r=u.rate"),
            ("SELECT CASE WHEN name IN (SELECT name FROM u) THEN amt END AS c FROM t", "c=t.amt+t.name+u.name"),
            ("SELECT cust, x.name AS n FROM x", "cust=x.cust n=x.name"),
            ("SELECT * FROM x", "*x"),
            ("SELECT cust FROM x JOIN y ON x.a = y.a", "cust=x.cust+y.cust?"),
            ("SELECT rate FROM x JOIN u ON x.a = u.ccy", "rate=u.rate"),
            ("SELECT nothing FROM t", "nothing=?"),
            ("SELECT name FROM t, u", "name=t.name+u.name?"),
            ("WITH RECURSIVE r AS (SELECT id, amt FROM t UNION ALL SELECT id, amt + 1 FROM r) SELECT * FROM r", "id=t.id amt=t.amt"),
            ("SELECT v FROM (VALUES (1, 'a')) AS q(k, v)", "v="),
            ("SELECT amt FROM t WHERE amt > $limit", "amt=t.amt"),
            ("SELECT a.id FROM ${env.schema}.acct_${param.region} a", "id=${env.schema}.acct_${param.region}.id"),
            ("SELECT l.n FROM t, LATERAL (SELECT t.name || u.name AS n FROM u) l", "n=t.name+u.name"),
        ] {
            assert_eq!(show(&query_columns(sql, &table).unwrap()), expected, "{sql}");
        }
        assert!(query_columns("SELEC", &table).is_err());
        let r = query_columns("SELECT Id, amt * 2 FROM t", &table).unwrap();
        assert!(r.columns[0].how.is_none() && r.columns[1].nameless && r.columns[1].how.as_deref() == Some("amt * 2"));
    }

    #[test]
    fn only_columns_that_are_surely_not_there_are_named() {
        for (sql, expected) in [
            ("SELECT id FROM t WHERE nam = 'x'", "nam"),
            ("SELECT t.rate FROM t JOIN u ON t.ccy = u.cy", "u.cy t.rate"),
            ("SELECT id FROM t LEFT SEMI JOIN u ON t.ccy = u.cy", "u.cy"),
            ("SELECT id FROM t UNION ALL SELECT rat FROM u", "rat"),
            ("WITH a AS (SELECT id AS k FROM t) SELECT k FROM a WHERE id > 1", "id"),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.ccy = t.ccy AND u.x = 1)", "u.x"),
            ("SELECT sum(amt) AS s FROM t GROUP BY nme HAVING s > 1", "nme"),
            ("SELECT upper(name) AS n, count(*) AS c FROM t GROUP BY n HAVING c > 1", ""),
            ("SELECT ID, T.Name FROM t WHERE Amt > $limit AND current_date > '2026-01-01'", ""),
            ("SELECT id, x FROM t JOIN other o ON o.y = t.id", ""),
            ("SELECT id, i FROM t CROSS JOIN (SELECT unnest(range(0, 3)) AS i) k WHERE i > 0", ""),
            ("SELECT id, v FROM t CROSS JOIN (SELECT upper('a')) k WHERE v = 'A'", ""),
            ("SELECT q.v FROM (VALUES (1, 'a')) AS q(k, v) WHERE q.k = 1", ""),
            ("SELECT id FROM t WHERE amt = (SELECT max(amt) FROM t b WHERE b.ccy = t.ccy)", ""),
            ("SELECT id FROM t ORDER BY nothing", ""),
        ] {
            let found: Vec<String> = unknown_columns(sql, &table).into_iter().map(|(n, _)| n).collect();
            assert_eq!(found.join(" "), expected, "{sql}");
        }
        assert_eq!(unknown_columns("SELECT u.nam FROM t, u", &table), [("u.nam".to_string(), ["ccy", "name", "rate"].map(String::from).to_vec())]);
    }

    #[test]
    fn a_formula_that_cannot_be_read_may_use_everything() {
        let c = value_columns("mask_pii(name) + amt", table("t"));
        assert_eq!((c.from[&("t".into(), "name".into())], c.from[&("t".into(), "amt".into())]), (Seen::Masked, Seen::Raw));
        let c = value_columns("name ((", table("t"));
        assert!(c.unclear.is_some() && c.from.len() == 4);
    }

    #[test]
    fn scripts_tell_what_they_write() {
        let sql = "TRUNCATE TABLE a.b; INSERT INTO a.b (k, v) SELECT id, amt * 2 FROM t; INSERT INTO c SELECT id FROM t;
            UPDATE d SET flag = u.rate FROM u WHERE d.ccy = u.ccy; CREATE TABLE e AS SELECT name FROM t; CALL calc_risk(1)";
        let (writes, unclear) = script_writes(sql, &table);
        let shown: Vec<String> = writes.iter().map(|w| format!("{}: {}", w.table, show(&w.gives))).collect();
        assert_eq!(shown, ["a.b: k=t.id v=t.amt", "c: id=t.id ?", "d: flag=u.rate", "e: name=t.name"]);
        assert_eq!(unclear, ["CALL calc_risk(1)"]);
        assert_eq!(script_writes("BEGIN whatever(; END", &table).1.len(), 1);
    }
}
