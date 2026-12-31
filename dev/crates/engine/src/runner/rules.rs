//! What a file of rules says about a source: its rows are cleaned and checked after they were read,
//! whatever they were read from, and then all of them together.

use chrono::NaiveDate;
use datafusion::common::DFSchema;
use ir::dictionary::Asset;
use ir::rules::{About, with_params, Rule, Rules};
use operators::RejectRows;
use sha2::{Digest, Sha256};

use super::format::Judgement;
use super::totals::Load;
use super::*;
use crate::cleaner::{has_aggregate, RuleStep};
use crate::codes::cleaning_context;

/// The record that conditions belong to: a source with rules has one kind of rows.
const ONLY: usize = 0;

/// Names as expressions see them: in small letters, as SQL takes names without quotes. Oracle and
/// Db2 give theirs in capitals. Two that only differ in that stay as they are.
fn visible(schema: &Schema) -> Vec<String> {
    let all: Vec<String> = schema.fields().iter().map(|f| f.name().to_lowercase()).collect();
    let twice = |n: &String| all.iter().filter(|o| *o == n).count() > 1;
    all.iter().zip(schema.fields()).map(|(n, f)| if twice(n) { f.name().clone() } else { n.clone() }).collect()
}

/// The same for names in quotes in `sql`.
fn as_visible(sql: &str, names: &[String]) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(at) = rest.find(['\'', '"']) {
        let quote = rest.as_bytes()[at] as char;
        let end = rest[at + 1..].find(quote).map_or(rest.len(), |e| at + e + 2);
        out += &rest[..at];
        let text = &rest[at..end];
        let known = |n: &&String| quote == '"' && text.len() > 2 && !names.iter().any(|n| *n == text[1..text.len() - 1]) && n.eq_ignore_ascii_case(&text[1..text.len() - 1]);
        match names.iter().find(known) {
            Some(n) => out += &format!("\"{n}\""),
            None => out += text,
        }
        rest = &rest[end..];
    }
    out + rest
}

/// Clean and check rows by themselves: a preview, or the rows of a `toml test`. Conditions about all
/// rows are left out, because a few rows cannot meet them.
pub(crate) fn clean_rows(rules: &Rules, root: &Path, rows: RecordBatch) -> Result<(RecordBatch, Vec<(usize, String)>)> {
    let step = row_step(rules, root, &rows.schema())?;
    let done = step.apply(&rows)?;
    Ok((done.valid, done.bad))
}

fn row_step(rules: &Rules, root: &Path, schema: &SchemaRef) -> Result<RuleStep> {
    let names = visible(schema);
    let at = |name: &str| names.iter().position(|n| n.eq_ignore_ascii_case(name));
    for n in rules.names() {
        if at(&n).is_none() {
            bail!("{}: there is no column '{n}' (columns: {})", rules.path, names.join(", "));
        }
    }
    let sql = |s: &str| as_visible(s, &names);
    let ctx = cleaning_context(root);
    let clean = rules.columns.iter().filter_map(|c| Some((at(&c.name)?, sql(c.clean.as_ref()?)))).collect();
    let mut checks: Vec<(String, String, String)> =
        rules.columns.iter().filter_map(|c| c.check.as_ref().map(|r| (c.name.clone(), r.text.clone(), sql(&r.sql)))).collect();
    let mut step = RuleStep::new(&ctx, schema, &names, clean).with_context(|| rules.path.clone())?;
    for r in &rules.check {
        let own = sql(&r.sql);
        let expr = parse(&ctx, step.seen(), &own).with_context(|| at_rule(rules, r))?;
        if !has_aggregate(&expr) {
            checks.push((String::new(), r.text.clone(), own));
        }
    }
    step.check(&ctx, checks).with_context(|| rules.path.clone())?;
    Ok(step)
}

fn at_rule(rules: &Rules, r: &Rule) -> String {
    format!("{}: \"{}\"", rules.path, r.text)
}

/// The totals of an earlier load have the types of those of this one.
fn parse(ctx: &SessionContext, seen: &Schema, sql: &str) -> Result<Expr> {
    let sql = ir::format::replace_last(sql, str::to_string).map_err(anyhow::Error::msg)?;
    Ok(ctx.parse_sql_expr(&sql, &DFSchema::try_from(seen.clone())?)?)
}

/// Check a file of rules by itself, and say what it is for.
pub(super) fn check_file(rules: &Rules, defaults: &ir::ProjectDefaults) -> Result<String> {
    let About::Named(asset) = &rules.about else { return Ok(format!("rules for {}, for sources that name it in format_file", rules.about)) };
    ir::rules::rules_for(asset, defaults).map_err(anyhow::Error::msg)?;
    if let Asset::Dataset(name) = asset {
        let known = ir::dataset::dataset_nodes(defaults);
        let Some(nodes) = known.get(name).filter(|n| !n.writers.is_empty()) else {
            let all: Vec<_> = known.iter().filter(|(_, n)| !n.writers.is_empty()).map(|(n, _)| n.as_str()).collect();
            bail!("no pipeline in pipelines/ writes dataset '{name}'; those that are written: {}", all.join(", "));
        };
        let columns = ir::dataset::known_columns(name, &nodes.writers, defaults);
        check_columns(rules, &columns, &defaults.root)?;
    }
    let readers = ir::dataset::readers_of(asset, defaults);
    Ok(match readers.is_empty() {
        true => format!("rules for {}, but no pipeline reads it yet under this name", rules.about),
        false => format!("rules for {}, read by {}", rules.about, readers.join(", ")),
    })
}

/// Compile the rules of a source whose columns are all known, to find mistakes before it runs.
pub(super) fn check_rules(stage: &StageNode, root: &Path) -> Result<()> {
    let Some(rules) = &stage.rules else { return Ok(()) };
    let Some(known) = ir::rules::known_columns(stage) else { return Ok(()) };
    check_columns(rules, &known, root)
}

fn check_columns(rules: &Rules, known: &[(String, Option<ir::FieldType>)], root: &Path) -> Result<()> {
    if known.is_empty() {
        return Ok(());
    }
    let field = |(n, t): &(String, Option<ir::FieldType>)| Some(Field::new(n, crate::convert::field_type_to_arrow(t.as_ref()?), true));
    let Some(fields) = known.iter().map(field).collect::<Option<Vec<_>>>() else { return Ok(()) };
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let step = row_step(rules, root, &schema)?;
    let names = visible(&schema);
    let plain = SessionContext::new();
    register_builtin_udfs(&plain);
    for (r, _) in rules.conditions() {
        let sql = as_visible(&r.sql, &names);
        whole_condition(&plain, root, step.seen(), &sql).with_context(|| at_rule(rules, r))?;
    }
    Ok(())
}

/// `None` for a condition about single rows. `code()` is not there for all rows together.
fn whole_condition(plain: &SessionContext, root: &Path, seen: &Schema, sql: &str) -> Result<Option<Expr>> {
    let ctx = cleaning_context(root);
    let expr = parse(&ctx, seen, sql)?;
    if !has_aggregate(&expr) {
        return Ok(None);
    }
    match parse(plain, seen, sql) {
        Ok(e) => Ok(Some(e)),
        Err(_) => bail!("code() is for the columns; it cannot be used in a condition about all rows"),
    }
}

impl Executor<'_> {
    /// Columns of a Parquet file that the node does not take, but its rules look at. They are taken
    /// away again by [`Self::apply_rules`].
    pub(super) fn with_rule_columns(&self, stage: &StageNode, files: &[PathBuf], declared: &[ColumnSpec]) -> Result<Vec<ColumnSpec>> {
        let mut out = declared.to_vec();
        let (Some(rules), Some(first), false) = (&stage.rules, files.first(), declared.is_empty() || self.without_rules) else { return Ok(out) };
        let footer = parquet::Footer::read(first)?;
        for n in rules.names() {
            if out.iter().any(|c| c.name.eq_ignore_ascii_case(&n)) {
                continue;
            }
            let found = footer.schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(&n));
            // One that is not there is named when the rules are applied.
            let Some(f) = found else { continue };
            let Some(field_type) = field_type_of(f.data_type()) else {
                bail!("{}: column '{}' is {}, which cannot be checked while [schema] leaves it out", rules.path, f.name(), f.data_type());
            };
            out.push(ColumnSpec { name: f.name().clone(), field_type, nullable: true, pii: false });
        }
        Ok(out)
    }

    /// Clean and check what `stage` has read.
    pub(super) async fn apply_rules(&mut self, stage: &StageNode, rules: &Rules) -> Result<()> {
        let id = stage.id.as_str();
        let label = self.source_label(stage)?;
        let table = normalize_table_ref(id);
        let given = self.ctx.table_provider(table.as_str()).await?.schema();
        let step = Arc::new(row_step(rules, &self.ir.defaults.root, &given)?);
        let routed = self.collect_bad || self.ir.rejects_are_read(id);
        let earlier = self.source_counts.get(id).map_or(0, |c| c.reject_rows);

        let mut refused = 0;
        if step.has_work() && !self.all_rows_pass(&table, &given, &step).await {
            let (raw_rows, bad) = self.clean_source(id, &table, &label, step.clone()).await?;
            refused = bad.rows();
            let counts = self.source_counts.entry(id.to_string()).or_insert(SourceCounts { raw_rows, valid_rows: raw_rows, reject_rows: 0 });
            counts.reject_rows += refused;
            counts.valid_rows -= refused.min(counts.valid_rows);
            let counts = SourceCounts { reject_rows: refused, ..*counts };
            if refused > 0 && !routed {
                let why = self.bad_rows(id, &bad, Some(counts))?;
                bail!("{why}. The rules are in '{}'", rules.path);
            }
            self.add_rejects(id, bad)?;
        } else if routed {
            let none = self.write_all(vec![RejectRows::default().take_batch()?])?;
            self.add_rejects(id, none)?;
        }

        // Conditions about all rows see the names as the rules write them.
        let seen = format!("{table}__rules");
        let names = visible(&given);
        let all = self.ctx.table(table.as_str()).await?;
        let columns = given.fields().iter().zip(&names).map(|(f, n)| Expr::Column(Column::new_unqualified(f.name())).alias(n)).collect::<Vec<_>>();
        self.ctx.register_table(&seen, all.select(columns)?.into_view())?;
        let judged = self.judge_rules(stage, rules, &label, &step, &seen, refused + earlier).await;
        self.ctx.deregister_table(&seen)?;
        judged?;
        self.take_away_rule_columns(stage, &table, &given).await
    }

    /// Most data has nothing to clean and no bad row. Then it is not copied: a Parquet file is read
    /// for the columns of the checks only.
    async fn all_rows_pass(&self, table: &str, given: &Schema, step: &RuleStep) -> bool {
        if step.cleans() {
            return false;
        }
        let names = visible(given);
        let columns: Vec<String> = given.fields().iter().zip(&names).map(|(f, n)| format!("{} AS {}", quote(f.name()), quote(n))).collect();
        let bad: Vec<String> = step.conditions().map(|c| format!("NOT ({c})")).collect();
        let sql = format!("SELECT count(*) FROM (SELECT {} FROM {}) WHERE {}", columns.join(", "), quote(table), bad.join(" OR "));
        // A value that a condition cannot take is found row by row.
        self.count_sql(&sql).await.is_ok_and(|n| n == 0)
    }

    /// Gives the number of rows that were read, and the bad ones.
    async fn clean_source(&mut self, id: &str, table: &str, label: &str, step: Arc<RuleStep>) -> Result<(u64, StageData)> {
        let all = format!("SELECT * FROM {}", quote(table));
        let work = {
            let (label, step) = (label.to_string(), step.clone());
            move |b: RecordBatch| -> Result<(RecordBatch, RejectRows, usize)> {
                let done = step.apply(&b)?;
                let mut bad = RejectRows::default();
                for (i, why) in done.bad {
                    let (file, row) = place_of(&b, i).unwrap_or_else(|| (label.clone(), 0));
                    bad.push(&file, if row > 0 { row } else { -(i as i64 + 1) }, row_text(&b, i), why);
                }
                Ok((done.valid, bad, b.num_rows()))
            }
        };
        struct Written {
            good: StageWriter,
            bad: StageWriter,
            rows: u64,
        }
        let start = || Written { good: self.store.writer(), bad: self.store.writer(), rows: 0 };
        let written = self
            .map_in_order(table, &all, work, start, |w, (good, mut bad, rows)| {
                bad.number_from(w.rows as i64);
                w.rows += rows as u64;
                w.good.push(good)?;
                w.bad.push(bad.take_batch()?)
            })
            .await?;
        let mut bad = written.bad;
        bad.push(RejectRows::default().take_batch()?)?;
        let mut good = written.good;
        good.push(RecordBatch::new_empty(step.output().clone()))?;
        self.register(id, good.finish()?)?;
        Ok((written.rows, bad.finish()?))
    }

    /// Rows that could not be read are there already.
    fn add_rejects(&mut self, id: &str, more: StageData) -> Result<()> {
        let table = format!("{id}_reject");
        let Some(before) = self.tables.get(&table).cloned() else { return self.register(&table, more) };
        let mut out = self.store.writer();
        out.push(RejectRows::default().take_batch()?)?;
        for b in before.read()?.chain(more.read()?) {
            out.push(b?)?;
        }
        self.register(&table, out.finish()?)
    }

    async fn judge_rules(&mut self, stage: &StageNode, rules: &Rules, label: &str, step: &RuleStep, table: &str, left_out: u64) -> Result<()> {
        let id = stage.id.as_str();
        let names = visible(step.output());
        let plain = SessionContext::new();
        register_builtin_udfs(&plain);
        let root = self.ir.defaults.root.clone();
        let mut judgement = Judgement::default();
        if rules.use_last() {
            judgement.load = self.rules_load(stage, rules, label)?;
        }
        let mut skipped = Vec::new();
        for (r, warn) in rules.conditions() {
            let sql = as_visible(&r.sql, &names);
            let expr = whole_condition(&plain, &root, step.seen(), &sql).with_context(|| at_rule(rules, r))?;
            if expr.is_none() && !warn {
                continue;
            }
            let read = |sql: &str| parse(&plain, step.seen(), sql);
            if !judgement.add(ONLY, "", (&r.text, &sql, warn), &read).with_context(|| at_rule(rules, r))? {
                skipped.push(r.text.clone());
            }
        }
        if !skipped.is_empty() {
            self.warn(format!("source '{id}': '{label}' has no earlier load to compare with, so this is not checked: {}", skipped.join("; ")));
        }
        if left_out > 0 {
            judgement.do_not_keep();
        }
        self.judge(id, label, &rules.path, &judgement, &[ONLY], table).await
    }

    /// Where the totals of this load go. What is read must be the same thing on another day, so its
    /// name is taken as the pipeline writes it, with the date still open.
    fn rules_load(&self, stage: &StageNode, rules: &Rules, label: &str) -> Result<Option<Load>> {
        let params = &self.resolved.params;
        let fixed: HashMap<String, String> =
            params.iter().filter(|(_, v)| !matches!(v.param_type, ir::FieldType::Date | ir::FieldType::Timestamp)).map(|(n, v)| (n.clone(), v.value.clone())).collect();
        let mut day = self.flow_date();
        let series = match (&stage.dataset, &stage.kind) {
            (Some(d), _) => {
                let folder = format!("/{}/", d.name.replace('.', "/"));
                let uri = expand_uri_template(stage.path_templates().first().copied().unwrap_or_default(), self.resolved)?;
                let of = |s: &str| NaiveDate::parse_from_str(s.get(..8)?, "%Y%m%d").ok();
                day = uri.replace('\\', "/").rsplit_once(&folder).and_then(|(_, rest)| of(rest)).or(day);
                with_params(d.part.as_deref().unwrap_or("all"), &fixed)
            }
            (None, StageKind::SourceDb { sql: Some(sql), table: None, .. }) => {
                let mut used: Vec<String> = fixed.iter().filter(|(n, _)| names_param(sql, n)).map(|(n, v)| format!("{n}={v}")).collect();
                used.sort();
                std::iter::once(format!("{}.{}", self.ir.id, stage.id)).chain(used).collect::<Vec<_>>().join(",")
            }
            _ => with_params(stage.path_templates().first().copied().unwrap_or_default(), &fixed),
        };
        let Some(day) = day else { return Ok(None) };
        Load::of(self.resolved, &rules.path, &folder_name(&series), day, label).map(Some)
    }

    /// What is read, for messages.
    fn source_label(&self, stage: &StageNode) -> Result<String> {
        Ok(match (&stage.dataset, &stage.kind) {
            (Some(d), _) => match &d.part {
                Some(p) => format!("{} {}", d.name, expand_uri_template(p, self.resolved)?),
                None => d.name.clone(),
            },
            (None, StageKind::SourceDb { table: None, .. }) => stage.id.clone(),
            _ => {
                let what = expand_uri_template(stage.path_templates().first().copied().unwrap_or_default(), self.resolved)?;
                match &stage.kind {
                    StageKind::SourceDb { .. } => what,
                    _ => what.rsplit(['/', '\\']).find(|n| !n.is_empty()).unwrap_or_default().to_string(),
                }
            }
        })
    }

    async fn take_away_rule_columns(&mut self, stage: &StageNode, table: &str, given: &Schema) -> Result<()> {
        let StageKind::SourceParquet { schema, .. } = &stage.kind else { return Ok(()) };
        if schema.is_empty() || schema.len() == given.fields().len() {
            return Ok(());
        }
        let own: Vec<Expr> = schema.iter().map(|c| Expr::Column(Column::new_unqualified(&c.name))).collect();
        if let Some(data) = self.tables.get(table).cloned() {
            let at = schema.iter().map(|c| Ok(given.index_of(&c.name)?)).collect::<Result<Vec<_>>>()?;
            let mut out = self.store.writer();
            out.push(RecordBatch::new_empty(data.schema().clone()).project(&at)?)?;
            for b in data.read()? {
                out.push(b?.project(&at)?)?;
            }
            return self.register(table, out.finish()?);
        }
        let df = self.ctx.table(table).await?.select(own)?;
        self.ctx.deregister_table(table)?;
        self.ctx.register_table(table, df.into_view())?;
        Ok(())
    }
}

/// The file and row that a reader noted down.
fn place_of(b: &RecordBatch, i: usize) -> Option<(String, i64)> {
    let cell = |n: &str| b.column_by_name(n).map(|c| format_cell(c, i));
    Some((cell("_source_file")?, cell("_source_row")?.parse().ok()?))
}

/// A row as JSON, with every value as a text.
fn row_text(b: &RecordBatch, i: usize) -> String {
    let schema = b.schema();
    let cells = schema.fields().iter().zip(b.columns()).map(|(f, c)| {
        let value = if c.is_null(i) { serde_json::Value::Null } else { format_cell(c, i).into() };
        format!("{}: {value}", serde_json::Value::from(f.name().as_str()))
    });
    format!("{{{}}}", cells.collect::<Vec<_>>().join(", "))
}

/// Whether a query uses `$name`.
fn names_param(sql: &str, name: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_';
    sql.match_indices(&format!("${name}")).any(|(at, m)| !sql[at + m.len()..].starts_with(word)) || sql.contains(&format!("${{param.{name}}}"))
}

/// A folder for a series. Different names must not end in the same folder.
fn folder_name(series: &str) -> String {
    let plain = |c: char| c.is_alphanumeric() || "-_.=".contains(c);
    if series.len() <= 80 && !series.starts_with('.') && series.chars().all(plain) {
        return series.to_string();
    }
    let short: String = series.chars().map(|c| if plain(c) { c } else { '_' }).collect::<String>().trim_matches(['_', '.']).chars().take(40).collect();
    let sum = Sha256::digest(series.as_bytes());
    format!("{short}-{}", sum.iter().take(6).map(|b| format!("{b:02x}")).collect::<String>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_in_quotes_follow_the_columns() {
        let names = vec!["cust_id".to_string(), "Älter".to_string()];
        assert_eq!(as_visible("\"CUST_ID\" = 'CUST_ID' and \"Other\" > 1", &names), "\"cust_id\" = 'CUST_ID' and \"Other\" > 1");
        assert_eq!(as_visible("a = 'it''s \"CUST_ID\"' and x", &names), "a = 'it''s \"CUST_ID\"' and x");
    }

    #[test]
    fn different_series_have_different_folders() {
        assert_eq!(folder_name("all"), "all");
        assert_ne!(folder_name("in/a_b.xlsx"), folder_name("in_a/b.xlsx"));
        assert!(names_param("select 1 where a = $region", "region") && !names_param("a = $region_id", "region"));
    }
}
