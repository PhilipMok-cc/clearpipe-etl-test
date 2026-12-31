//! Sources described by a format file: finds the version for each file, reads and cleans it, and
//! judges the conditions about the whole file.

use std::cell::RefCell;

use chrono::NaiveDate;
use connectors::fixed::DoubleByte;
use connectors::{stream_fixed, FixedSpec, FixedType, TextEncoding};
use datafusion::arrow::csv::WriterBuilder;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use ir::format::{ColumnSource, dotted_names, full_name, replace_last, FormatBody, FormatFile, FormatRecord, PartValue, FILE_FACTS};
use ir::pieces::Parts;
use operators::{stream_csv_kinds, text_column, BatchStep, CsvCarry, CsvCheck, CsvKind, CsvKindsSpec};

use super::fixed::double_byte_notes;
use super::totals::Load;
use super::*;
use crate::convert::markdown_table_to_batch;
use crate::codes::cleaning_context;
use crate::cleaner::{bind, expand, has_aggregate, output_schema, parse_check, Cleaner, FileValues};

/// How many bad rows an error message shows; the others are in the file it names.
const SHOWN: usize = 3;

/// Compile every expression, so that mistakes are found before a file arrives.
pub(super) fn check_expressions(format: &FormatFiles) -> Result<()> {
    let ctx = cleaning_context(&format.root);
    let plain = SessionContext::new();
    register_builtin_udfs(&plain);
    for v in &format.versions {
        let mut file = FileValues::new();
        for part in v.name.iter().flat_map(|n| n.sample()) {
            file.insert(part.0, part.1.sql());
        }
        file.extend(facts("x", NaiveDate::default().and_hms_opt(0, 0, 0).unwrap_or_default()));
        Cleaner::new(&ctx, format, v, &file)?;
        for (c, key) in v.check.iter().map(|c| (c, "check")).chain(v.warn.iter().map(|c| (c, "warn"))) {
            let at = || format!("{}: {key} \"{}\"", v.path, c.text);
            let expr = parse_check(&ctx, &v.records[c.record], &c.sql, &file).with_context(at)?;
            let all_rows = key == "warn" || has_aggregate(&expr);
            if all_rows && parse_check(&plain, &v.records[c.record], &c.sql, &file).is_err() {
                bail!("{}: code() is for the columns; it cannot be used in a condition about the whole file", at());
            }
            let one_piece = v.parts.is_some() && dotted_names(&c.sql).iter().any(|(f, n)| f == "file" && ["part", "name", "arrived_at"].contains(&n.as_str()));
            if one_piece && all_rows {
                bail!("{}: it is judged for all pieces together, so it cannot use file.part, file.name or file.arrived_at", at());
            }
        }
    }
    Ok(())
}

/// The values of [`FILE_FACTS`].
fn facts(name: &str, arrived: chrono::NaiveDateTime) -> [(String, String); 2] {
    let values = [format!("'{}'", name.replace('\'', "''")), format!("TIMESTAMP '{}'", arrived.format("%Y-%m-%d %H:%M:%S"))];
    let mut values = values.into_iter();
    FILE_FACTS.map(|f| (f.to_string(), values.next().unwrap_or_default()))
}

/// File, kind of record, row and reason.
pub(crate) type Refused = (String, String, usize, String);

/// Clean the rows of `inputs`, by kind of record, as if they had been read from `file`. For
/// `toml test`: conditions about the whole file are left out, because a few rows cannot meet them.
pub(crate) fn clean_tables(
    format: &FormatFiles,
    file: Option<&str>,
    day: Option<NaiveDate>,
    inputs: &HashMap<String, pipemd::MarkdownTable>,
) -> Result<(HashMap<String, RecordBatch>, Vec<Refused>)> {
    let ctx = cleaning_context(&format.root);
    if let (None, Some(n)) = (file, format.versions.iter().find_map(|v| v.name.as_ref())) {
        bail!("say which file the rows are from: file = \"...\", with a name like '{}'", n.text);
    }
    let name = file.unwrap_or("test");
    let (version, parts) = format.choose(name, day).map_err(|m| anyhow::anyhow!("WRONG_FILE: {m}"))?;
    let mut values: FileValues = parts.into_iter().map(|(n, v)| (n, v.sql())).collect();
    values.extend(facts(name, day.unwrap_or_default().and_hms_opt(0, 0, 0).unwrap_or_default()));
    let cleaner = Cleaner::new(&ctx, format, version, &values)?;
    let main = |r: &FormatRecord| inputs.get(&r.name).or_else(|| inputs.get("main").filter(|_| version.records.len() == 1));
    if let Some(n) = inputs.keys().find(|n| !version.records.iter().any(|r| r.name == **n) && !(*n == "main" && version.records.len() == 1)) {
        bail!("there is no kind of record '{n}' in '{}'", version.path);
    }
    let (mut out, mut refused) = (HashMap::new(), Vec::new());
    for (i, r) in version.records.iter().enumerate() {
        if r.columns.is_empty() || !format.read.iter().any(|o| o.name == r.name) {
            continue;
        }
        let given = main(r);
        let rows = given.map_or(0, |t| t.rows.len());
        let columns = version.read_columns(i);
        // A column goes by its plain name in the table of its own record.
        let plain = |c: &str| c.strip_prefix(&format!("{}.", r.name)).filter(|_| !r.name.is_empty()).unwrap_or(c).to_string();
        if let Some(h) = given.and_then(|t| t.headers.iter().find(|h| !columns.iter().any(|c| plain(&c.name).eq_ignore_ascii_case(h)))) {
            let known: Vec<_> = columns.iter().map(|c| plain(&c.name)).collect();
            bail!("the input has a column '{h}', but '{}' reads [{}]", version.path, known.join(", "));
        }
        let cell = |c: &str, row: usize| -> Option<String> {
            let own = given.and_then(|t| Some(t.rows[row][t.headers.iter().position(|h| h.eq_ignore_ascii_case(&plain(c)))?].clone()));
            let from_other = || {
                let (record, column) = c.split_once('.')?;
                let t = inputs.get(record)?;
                let text = t.rows.first()?[t.headers.iter().position(|h| h.eq_ignore_ascii_case(column))?].clone()?;
                if r.layout.is_some() {
                    return Some(text);
                }
                // As in the file, so it is read here with its pattern, as the reader does it.
                let (spec, pattern) = version.carried_column(record, column);
                match pattern {
                    Some(p) => p.parse(text.trim()).map(|t| if spec.field_type == FieldType::Date { t.date().to_string() } else { t.to_string() }),
                    None => Some(text),
                }
            };
            own.unwrap_or_else(from_other).filter(|v| !v.trim().is_empty())
        };
        let table = pipemd::MarkdownTable {
            headers: columns.iter().map(|c| c.name.clone()).collect(),
            rows: (0..rows).map(|row| columns.iter().map(|c| cell(&c.name, row)).collect()).collect(),
        };
        let hints = columns.iter().map(|c| (c.name.clone(), c.field_type.clone())).collect();
        let done = cleaner.apply(i, markdown_table_to_batch(&table, &hints)?)?;
        refused.extend(done.bad.into_iter().map(|(row, why)| (name.to_string(), r.name.clone(), row + 1, why)));
        let place = format.read.iter().position(|o| o.name == r.name).unwrap_or_default();
        out.insert(r.name.clone(), expand(format, place, done.valid)?);
    }
    Ok((out, refused))
}

/// A file, or the pieces of one that are loaded as if they were one.
struct FileSet<'f> {
    /// For messages: `cust_20261226_*.csv` for pieces.
    name: String,
    version: &'f FormatFile,
    files: Vec<(PathBuf, Vec<(String, PartValue)>)>,
}

fn file_name(path: &Path) -> String {
    path.file_name().unwrap_or_default().to_string_lossy().into_owned()
}

/// A file with what is needed to read it.
struct Prepared<'f> {
    set: FileSet<'f>,
    cleaners: Vec<Arc<Cleaner>>,
    /// Conditions about all rows.
    whole: Judgement,
    /// Where the rows of each kind go.
    places: Vec<Option<usize>>,
}

/// One file to read, for a thread of its own.
struct Reading {
    path: PathBuf,
    version: Arc<FormatFile>,
    cleaner: Arc<Cleaner>,
    step: Arc<dyn BatchStep>,
    places: Vec<Option<usize>>,
    through: Option<Arc<dyn Through>>,
    threads: usize,
}

impl Executor<'_> {
    pub(super) async fn run_format_source(
        &mut self,
        stage: &StageNode,
        uri: &str,
        format: &FormatFiles,
        preflight: Option<&PreflightConfig>,
    ) -> Result<()> {
        let id = stage.id.as_str();
        let extension = if stage.kind.file_format() == Some("fixed") { "dat" } else { "csv" };
        let paths = self.source_files(id, uri, extension, preflight)?;
        let routed = self.collect_bad || self.ir.rejects_are_read(id);
        let table = |name: &str| if name.is_empty() { id.to_string() } else { format!("{id}_{name}") };
        let through = self.through(stage)?;
        // Each starts with an empty batch, so that its columns are known without any rows.
        let writers = |exec: &Self, given: &[ir::format::FormatOutput]| -> Result<Vec<StageWriter>> {
            let one = |o: &ir::format::FormatOutput| {
                let mut w = exec.store.writer();
                w.push(RecordBatch::new_empty(output_schema(&o.schema)))?;
                Ok(w)
            };
            given.iter().map(one).collect()
        };
        let mut expressions = format.versions.iter().flat_map(FormatFile::expressions);
        if stage.remote.is_some() && expressions.any(|(_, sql)| dotted_names(sql).contains(&("file".into(), "arrived_at".into()))) {
            bail!("file.arrived_at is not known for files from a server, where it would be another time on every run");
        }
        let cleaning = cleaning_context(&format.root);
        let mut files = Vec::new();
        for set in self.sets(stage, format, &paths)? {
            let version = set.version;
            let mut cleaners = Vec::new();
            let mut whole = Judgement::default();
            for (n, (path, parts)) in set.files.iter().enumerate() {
                let mut file: FileValues = parts.iter().map(|(n, v)| (n.clone(), v.sql())).collect();
                file.extend(facts(&file_name(path), self.arrived_at(path)?));
                cleaners.push(Arc::new(Cleaner::new(&cleaning, format, version, &file)?));
                if n == 0 {
                    whole = self.whole_file_checks(&cleaning, format, version, &file, &set, id)?;
                }
            }
            let places = version.records.iter().map(|r| {
                let place = format.read.iter().position(|o| o.name == r.name);
                place.filter(|_| !r.columns.is_empty())
            });
            files.push(Prepared { places: places.collect(), set, cleaners, whole });
        }
        let guessed = files.iter().any(|f| matches!(f.set.version.body, FormatBody::Fixed { encoding: None, .. }));
        // Conditions about the whole file need all rows at once.
        if self.flow.streamed.contains(id) && format.outputs.len() == 1 && format.rows.is_none() && files.iter().all(|f| f.whole.is_empty()) {
            let sets = files.iter().map(|f| {
                let readings = f.set.files.iter().zip(&f.cleaners);
                let readings = readings.map(|((path, _), c)| self.reading(path, f.set.version, c, &f.places, &through)).collect();
                (f.set.name.clone(), readings)
            });
            let columns = RecordBatch::new_empty(output_schema(&format.outputs[0].schema));
            let read = read_formats(id.to_string(), sets.collect(), columns, guessed);
            let closing = Closing { explain_bad: !routed, preflight: preflight.cloned() };
            return self.read_rows(id, None, closing, Box::new(read)).await;
        }

        let mut outputs = writers(self, &format.outputs)?;
        let mut bad = self.store.writer();
        bad.push(operators::RejectRows::default().take_batch()?)?;
        let mut counts = SourceCounts::default();
        let mut double = DoubleByte::default();
        let mut waiting = None;
        // Several files are judged one by one, so their rows are kept apart until then. Lists become
        // rows after that, because totals are about the records.
        let several = files.len() > 1;
        for Prepared { set, cleaners, mut whole, places } in files {
            let version = set.version;
            let apart = (several && !whole.is_empty()) || format.rows.is_some();
            let mut own = if apart { writers(self, &format.read)? } else { Vec::new() };
            let (mut rows, mut left_out) = (0, 0);
            for ((path, _), cleaner) in set.files.iter().zip(&cleaners) {
                let to = if apart { &mut own } else { &mut outputs };
                let reading = self.reading(path, version, cleaner, &places, &through);
                let read = reading.read(&mut |place, b| to[place].push(b), &mut |b| bad.push(b));
                self.out.warnings.extend(cleaner.notes().into_iter().map(|n| format!("source '{id}': {n}")));
                let read = match read {
                    Ok((c, d)) => {
                        add_double(&mut double, d);
                        c
                    }
                    // A total that does not agree is often only the result of the bad rows.
                    Err(e) if !routed && bad.rows() > 0 => {
                        let why = self.bad_rows(id, &bad.finish()?, None)?;
                        return Err(e.context(why));
                    }
                    Err(e) => return Err(e),
                };
                add_counts(&mut counts, read);
                rows += read.raw_rows;
                left_out += read.reject_rows;
            }
            check_not_empty(&set.name, rows, version)?;
            if left_out > 0 {
                whole.do_not_keep();
            }
            // Bad rows that nobody collects stop the load further down.
            let judge = !whole.is_empty() && (routed || counts.reject_rows == 0);
            if apart {
                for (p, w) in own.into_iter().enumerate() {
                    let data = w.finish()?;
                    if judge {
                        let table = format!("{id}__one_file");
                        self.ctx.register_table(&table, data.table(self.threads_for(data.bytes()))?)?;
                        let done = self.judge(id, &set.name, &version.path, &whole, &records_in(&places, p), &table).await;
                        self.ctx.deregister_table(&table)?;
                        done?;
                    }
                    for b in data.read()? {
                        outputs[p].push(expand(format, p, b?)?)?;
                    }
                }
            } else if judge {
                waiting = Some((set.name.clone(), version, whole, places));
            }
        }

        self.out.warnings.extend(double_byte_notes(id, guessed, double));
        self.source_counts.insert(id.to_string(), counts);
        if counts.reject_rows > 0 && !routed {
            let why = self.bad_rows(id, &bad.finish()?, Some(counts))?;
            bail!("{why}");
        }
        for (o, w) in format.outputs.iter().zip(outputs) {
            self.register(&table(&o.name), w.finish()?)?;
        }
        self.register(&format!("{id}_reject"), bad.finish()?)?;
        if let Some((name, version, whole, places)) = waiting {
            for (p, o) in format.outputs.iter().enumerate() {
                self.judge(id, &name, &version.path, &whole, &records_in(&places, p), &table(&o.name)).await?;
            }
        }
        self.check_source_rows(id, preflight).await
    }

    /// The files, with the pieces of one file together. Fails when a piece is missing.
    fn sets<'f>(&self, stage: &StageNode, format: &'f FormatFiles, paths: &[PathBuf]) -> Result<Vec<FileSet<'f>>> {
        let mut sets: Vec<FileSet<'f>> = Vec::new();
        for path in paths {
            let name = file_name(path);
            let (version, parts) = format.choose(&name, self.flow_date()).map_err(|m| anyhow::anyhow!("WRONG_FILE: {m}"))?;
            let piece = version.piece(&name);
            let of = piece.as_ref().map_or(&name, |p| &p.group);
            match sets.iter_mut().find(|s| piece.is_some() && s.name == *of && s.version.path == version.path) {
                Some(s) => s.files.push((path.clone(), parts)),
                None => sets.push(FileSet { name: of.clone(), version, files: vec![(path.clone(), parts)] }),
            }
        }
        for s in &sets {
            if stage.remote.is_some() && s.version.parts == Some(Parts::Done) {
                bail!("'{}': parts = \"done\" is not possible for files from a server; use a number or a list of names", s.version.path);
            }
            let names: Vec<String> = s.files.iter().map(|(p, _)| file_name(p)).collect();
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let folder = s.files[0].0.parent().unwrap_or(Path::new(""));
            let missing = s.version.missing_pieces(&names, |m| folder.join(m).is_file()).map_err(|m| anyhow::anyhow!("WRONG_FILE: {m}"))?;
            if !missing.is_empty() {
                bail!("INCOMPLETE_FILE: '{}' has not arrived completely, so nothing is loaded; missing: {}", s.name, missing.join(", "));
            }
        }
        Ok(sets)
    }

    /// The file at `path`, or all pieces of the file that it is a piece of.
    pub(super) fn with_pieces(&self, id: &str, path: PathBuf) -> Result<Vec<PathBuf>> {
        let StageKind::SourceFormat { format, .. } = &self.stage(id)?.kind else { return Ok(vec![path]) };
        let group = |name: &str| {
            let (version, _) = format.choose(name, self.flow_date()).ok()?;
            Some((&version.path, version.piece(name)?.group))
        };
        let Some(own) = group(&file_name(&path)) else { return Ok(vec![path]) };
        let folder = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        let mut all = vec![path.clone()];
        for e in fs::read_dir(folder).with_context(|| format!("cannot list '{}'", folder.display()))? {
            let name = e?.file_name();
            let other = path.with_file_name(&name);
            if other != path && other.is_file() && name.to_str().and_then(group).as_ref() == Some(&own) {
                all.push(other);
            }
        }
        all.sort();
        Ok(all)
    }

    fn reading(
        &self,
        path: &Path,
        version: &FormatFile,
        cleaner: &Arc<Cleaner>,
        places: &[Option<usize>],
        through: &Option<Arc<dyn Through>>,
    ) -> Reading {
        Reading {
            path: path.to_path_buf(),
            version: Arc::new(version.clone()),
            cleaner: cleaner.clone(),
            step: match &self.sampling {
                Some(s) => s.step(cleaner, version),
                None => cleaner.clone(),
            },
            places: places.to_vec(),
            through: through.clone(),
            threads: self.max_threads,
        }
    }

    /// The day the pipeline runs for, if it has one.
    pub(super) fn flow_date(&self) -> Option<NaiveDate> {
        self.resolved.params.get("biz_date").and_then(|p| p.value.parse().ok())
    }

    /// When the file was last written, in the time zone of the project.
    fn arrived_at(&self, path: &Path) -> Result<chrono::NaiveDateTime> {
        let zone: chrono_tz::Tz = self.ir.defaults.timezone.parse().map_err(|_| {
            anyhow::anyhow!("the time zone '{}' is not known", self.ir.defaults.timezone)
        })?;
        let written = fs::metadata(path).and_then(|m| m.modified()).with_context(|| format!("cannot look at '{}'", path.display()))?;
        Ok(chrono::DateTime::<chrono::Utc>::from(written).with_timezone(&zone).naive_local())
    }

    /// The conditions that need all rows. Every condition of `warn` does, to count the rows.
    #[allow(clippy::too_many_arguments)]
    fn whole_file_checks(
        &mut self,
        ctx: &SessionContext,
        format: &FormatFiles,
        version: &FormatFile,
        file: &FileValues,
        set: &FileSet<'_>,
        id: &str,
    ) -> Result<Judgement> {
        let mut out = Judgement::default();
        let mut skipped = Vec::new();
        for (c, warn) in version.check.iter().map(|c| (c, false)).chain(version.warn.iter().map(|c| (c, true))) {
            let r = &version.records[c.record];
            let expr = parse_check(ctx, r, &c.sql, file)?;
            if !has_aggregate(&expr) && !warn {
                continue;
            }
            let sql = bind(&c.sql, &r.name, file);
            if out.load.is_none() && replace_last(&sql, |_| String::new()).as_ref() != Ok(&sql) {
                out.load = Load::find(self.resolved, &format.path, version, &file_name(&set.files[0].0))?;
            }
            if !out.add(c.record, &r.name, (&c.text, &sql, warn), &|sql| parse_check(ctx, r, sql, file))? {
                skipped.push(c.text.clone());
            }
        }
        if !skipped.is_empty() {
            self.warn(format!("source '{id}': '{}' has no earlier load to compare with, so this is not checked: {}", set.name, skipped.join("; ")));
        }
        Ok(out)
    }

    /// Judge the conditions about the kinds of `records` whose rows are in `table`. `path` is the file
    /// that holds the conditions.
    pub(super) async fn judge(&mut self, id: &str, name: &str, path: &str, judgement: &Judgement, records: &[usize], table: &str) -> Result<()> {
        let mut wrong = Vec::new();
        for c in judgement.checks.iter().filter(|c| records.contains(&c.record)) {
            let sql = match c.whole {
                true => format!("SELECT {} FROM {}", c.sql, quote(table)),
                false => format!("SELECT count(*) FILTER (WHERE NOT ({})) = 0 FROM {}", c.sql, quote(table)),
            };
            let at = || format!("{}: \"{}\"", path, c.text);
            let got = self.ctx.sql(&sql).await.with_context(at)?.collect().await.with_context(at)?;
            let ok = got.iter().find(|b| b.num_rows() > 0).and_then(|b| b.column(0).as_boolean_opt().map(|a| a.is_valid(0) && a.value(0)));
            match ok {
                Some(true) => continue,
                Some(false) => {}
                None => bail!("{}: it must be a condition, such as count(*) > 0", at()),
            }
            let found = self.values_in(table, &c.expr, &c.sql, c.whole).await.with_context(at)?;
            let found: Vec<String> = [found].into_iter().filter(|f| !f.is_empty()).chain(c.shown.iter().cloned()).collect();
            let message = format!("{} (here {})", c.text, found.join(", "));
            if c.warn {
                self.warn(format!("CHECK_WARNING: source '{id}', '{name}': {message}"));
            } else {
                wrong.push(message);
            }
        }
        if !wrong.is_empty() {
            bail!("CHECK_FAILED: '{name}' does not meet the conditions of '{}': {}", path, wrong.join("; "));
        }
        let wanted: Vec<_> = judgement.wanted.iter().filter(|(r, ..)| records.contains(r)).collect();
        if let (Some(load), false) = (&judgement.load, wanted.is_empty()) {
            let all: Vec<&str> = wanted.iter().map(|(_, _, sql)| sql.as_str()).collect();
            let got = self.ctx.sql(&format!("SELECT {} FROM {}", all.join(", "), quote(table))).await?.collect().await?;
            let Some(b) = got.iter().find(|b| b.num_rows() > 0) else { return Ok(()) };
            let found = wanted.iter().zip(b.columns()).filter_map(|((_, key, _), c)| Some((key.clone(), totals::literal(c)?))).collect();
            load.keep(found, &mut self.out.totals);
        }
        Ok(())
    }

    /// The totals that a condition compares, to show them.
    async fn values_in(&self, table: &str, expr: &Expr, sql: &str, whole: bool) -> Result<String> {
        if !whole {
            let sql = format!("SELECT count(*) FROM {} WHERE NOT ({sql})", quote(table));
            let got = self.ctx.sql(&sql).await?.collect().await?;
            return Ok(format!("{} rows are different", got.first().map(|b| format_cell(b.column(0), 0)).unwrap_or_default()));
        }
        let mut totals: Vec<Expr> = Vec::new();
        expr.apply(|e| {
            if matches!(e, Expr::AggregateFunction(_)) {
                if !totals.contains(e) {
                    totals.push(e.clone());
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let names: Vec<String> = totals.iter().map(|e| e.human_display().to_string().replace("count(Int64(1))", "count(*)").replace("count(1)", "count(*)")).collect();
        let got = self.ctx.table(table).await?.aggregate(Vec::new(), totals)?.collect().await?;
        let Some(b) = got.iter().find(|b| b.num_rows() > 0) else { return Ok(String::new()) };
        let shown = names.iter().zip(b.columns()).map(|(n, c)| format!("{n} is {}", format_cell(c, 0))).collect::<Vec<_>>();
        Ok(shown.join(", "))
    }

    /// Keep the bad rows where a person can look at them, and say what they are.
    pub(super) fn bad_rows(&self, id: &str, bad: &StageData, counts: Option<SourceCounts>) -> Result<String> {
        let mut first = Vec::new();
        for b in bad.read()? {
            let b = b?;
            first.extend((0..b.num_rows().min(SHOWN - first.len())).map(|i| describe_rejects(&b.slice(i, 1))));
            if first.len() == SHOWN {
                break;
            }
        }
        let mut m = format!("BAD_SOURCE_ROW: {} bad rows", bad.rows());
        if let Some(c) = counts {
            m += &format!(" of {}", c.raw_rows);
        }
        m += &format!(", so nothing is loaded. {}", first.join("; "));
        if bad.rows() > SHOWN as u64 {
            m += "; …";
        }
        if !self.peek {
            let plain = |s: &str| s.replace(|c: char| !(c.is_alphanumeric() || "-_".contains(c)), "_");
            let folder = self.resolved.project_root.join(".clearpipe").join("rejects").join(plain(&self.ir.id));
            fs::create_dir_all(&folder).with_context(|| format!("cannot make '{}'", folder.display()))?;
            let path = folder.join(format!("{}.{}.csv", plain(id), plain(&self.out.run_id)));
            let mut to = WriterBuilder::new().with_header(true).build(private_file(&path)?);
            for b in bad.read()? {
                to.write(&b?)?;
            }
            m += &format!(". All of them with their text are in '{}'", path.display());
        }
        Ok(m + &format!(". To load the good rows anyway, connect a node to '{id}.reject'"))
    }
}

impl Reading {
    /// Read the file through the cleaner. `good` is also told where the rows go.
    fn read(
        &self,
        good: &mut dyn FnMut(usize, RecordBatch) -> Result<()>,
        refused: &mut dyn FnMut(RecordBatch) -> Result<()>,
    ) -> Result<(SourceCounts, DoubleByte)> {
        let mut good = |kind: usize, b: RecordBatch| match self.places[kind] {
            Some(p) => good(p, b),
            None => Ok(()),
        };
        match &self.version.body {
            FormatBody::Csv { has_header, delimiter, quote, encoding, skip_lines, record_type, keep_text } => {
                let encoding = encoding.as_deref().map(TextEncoding::parse).transpose()?.and_then(TextEncoding::for_reading);
                let through = self.through.as_deref();
                let format = CsvFormat { delimiter: *delimiter, quote: *quote, encoding, through, skip_lines: *skip_lines, exact: *keep_text };
                if let Some(kind_at) = *record_type {
                    let spec = CsvKindsSpec { kinds: csv_kinds(&self.version), kind_at, format, step: Some(self.step.as_ref()) };
                    return stream_csv_kinds(&[self.path.clone()], &spec, &mut |kind, b| match kind {
                        Some(k) => good(k, b),
                        None => refused(b),
                    })
                    .map(|c| (c, DoubleByte::default()));
                }
                let columns = self.version.read_columns(0);
                let schema: Vec<ColumnSpec> = columns
                    .into_iter()
                    .map(|c| ColumnSpec { name: c.name, field_type: c.field_type, nullable: true, pii: false })
                    .collect();
                let spec = CsvReadSpec {
                    has_header: *has_header,
                    schema: &schema,
                    lineage: false,
                    format,
                    step: Some(self.step.as_ref()),
                    threads: self.threads,
                };
                stream_csv(&[self.path.clone()], &spec, &mut |v, r| {
                    good(0, v)?;
                    refused(r)
                })
                .map(|c| (c, DoubleByte::default()))
            }
            FormatBody::Fixed { encoding, record_end, record_length, record_type } => {
                let spec = FixedSpec {
                    types: self.version.records.iter().map(fixed_type).collect(),
                    record_type: *record_type,
                    encoding: encoding.as_deref().map(TextEncoding::parse).transpose()?,
                    record_end: *record_end,
                    record_len: *record_length,
                    has_header_trailer: false,
                    threads: self.threads,
                    through: self.through.clone(),
                    step: Some(self.step.clone()),
                };
                stream_fixed(&[self.path.clone()], &spec, &mut |kind, b| match kind {
                    Some(k) => good(k, b),
                    None => refused(b),
                })
            }
        }
    }
}

/// Reads the pieces of all files one after the other.
fn read_formats(
    id: String,
    sets: Vec<(String, Vec<Reading>)>,
    columns: RecordBatch,
    guessed: bool,
) -> impl Fn(&mut RowSink) -> Result<ReadEnd> + Send + Sync {
    move |sink| {
        let none = operators::RejectRows::default().take_batch()?;
        sink(columns.clone(), none.clone())?;
        let sink = RefCell::new(sink);
        let mut counts = SourceCounts::default();
        let mut double = DoubleByte::default();
        let mut notes = Vec::new();
        for (name, readings) in &sets {
            let mut rows = 0;
            for r in readings {
                let (c, d) = r.read(
                    &mut |_, b| (*sink.borrow_mut())(b, none.clone()),
                    &mut |b| (*sink.borrow_mut())(columns.clone(), b),
                )?;
                notes.extend(r.cleaner.notes().into_iter().map(|n| format!("source '{id}': {n}")));
                add_double(&mut double, d);
                add_counts(&mut counts, c);
                rows += c.raw_rows;
            }
            if let Some(r) = readings.first() {
                check_not_empty(name, rows, &r.version)?;
            }
        }
        notes.extend(double_byte_notes(&id, guessed, double));
        Ok(ReadEnd { counts, notes })
    }
}

fn add_counts(all: &mut SourceCounts, c: SourceCounts) {
    all.raw_rows += c.raw_rows;
    all.valid_rows += c.valid_rows;
    all.reject_rows += c.reject_rows;
}

fn add_double(all: &mut DoubleByte, d: DoubleByte) {
    all.found |= d.found;
    all.own_characters |= d.own_characters;
}

/// One piece of a file may well have nothing.
fn check_not_empty(name: &str, rows: u64, version: &FormatFile) -> Result<()> {
    if rows == 0 && !version.allow_empty {
        bail!("EMPTY_FILE: '{name}' has no rows; if that is normal for this file, set allow_empty = true in '{}'", version.path);
    }
    Ok(())
}

/// What is judged when all rows of a file are there.
#[derive(Default)]
pub(super) struct Judgement {
    checks: Vec<WholeCheck>,
    /// Kind of record, name and SQL of the totals to keep for the next load.
    wanted: Vec<(usize, String, String)>,
    pub load: Option<Load>,
}

/// The kinds of records whose rows go to output `place`.
fn records_in(places: &[Option<usize>], place: usize) -> Vec<usize> {
    (0..places.len()).filter(|r| places[*r] == Some(place)).collect()
}

impl Judgement {
    /// Add a condition about all rows of `record`. `false` when it compares with an earlier load and
    /// there is none.
    pub fn add(&mut self, record: usize, name: &str, (text, sql, warn): (&str, &str, bool), parse: &dyn Fn(&str) -> Result<Expr>) -> Result<bool> {
        let mut last = Vec::new();
        replace_last(sql, |t| {
            last.push(t.to_string());
            String::new()
        })
        .map_err(anyhow::Error::msg)?;
        let key = |t: &str| if name.is_empty() { t.to_string() } else { format!("{name}: {t}") };
        let none = totals::Totals::new();
        let before = self.load.as_ref().map_or(&none, |l| &l.before);
        let mut shown = Vec::new();
        for t in &last {
            shown.extend(before.get(&key(t)).map(|v| format!("last.{} is {}", if t == "count(*)" { "count" } else { t }, totals::shown(v))));
            if !self.wanted.iter().any(|(_, k, _)| *k == key(t)) {
                self.wanted.push((record, key(t), t.clone()));
            }
        }
        if !last.iter().all(|t| before.contains_key(&key(t))) {
            return Ok(false);
        }
        let sql = replace_last(sql, |t| before[&key(t)].clone()).map_err(anyhow::Error::msg)?;
        let expr = parse(&sql)?;
        let whole = has_aggregate(&expr);
        self.checks.push(WholeCheck { text: text.to_string(), record, sql, expr, whole, warn, shown });
        Ok(true)
    }

    /// Rows are missing from this load, so later ones are not compared with it.
    pub fn do_not_keep(&mut self) {
        self.wanted.clear();
    }

    fn is_empty(&self) -> bool {
        self.checks.is_empty() && self.wanted.is_empty()
    }
}

/// A condition that needs all rows of a file.
struct WholeCheck {
    text: String,
    record: usize,
    sql: String,
    expr: Expr,
    /// It uses totals; otherwise it is about each row.
    whole: bool,
    warn: bool,
    /// The totals of the load before, for messages.
    shown: Vec<String>,
}

/// Rows of a source may hold personal data, so only the owner may read them.
fn private_file(path: &Path) -> Result<fs::File> {
    let mut o = fs::OpenOptions::new();
    o.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o.open(path).with_context(|| format!("cannot write '{}'", path.display()))
}

/// The names of the columns start with the record's, so that those carried from another record can
/// never be taken for its own.
fn csv_kinds(version: &FormatFile) -> Vec<CsvKind> {
    let kind = |name: &str| version.records.iter().position(|r| r.name == name).expect("checked when the format was read");
    let column = |k: usize, name: &str| {
        let mut own = version.records[k].columns.iter().filter(|c| matches!(c.source, ColumnSource::File(_)));
        own.position(|c| c.name == name).expect("checked when the format was read")
    };
    let one = |(i, r): (usize, &FormatRecord)| {
        let columns = version.read_columns(i);
        let own = columns.len() - r.carry.len();
        CsvKind {
            name: r.name.clone(),
            when: r.when.clone(),
            columns: columns[..own].iter().map(|c| text_column(c.name.clone())).collect(),
            carry: r
                .carry
                .iter()
                .map(|(from, c)| {
                    let (spec, pattern) = version.carried_column(from, c);
                    let spec = ColumnSpec { name: full_name(from, c), nullable: true, ..spec.clone() };
                    CsvCarry { kind: kind(from), column: column(kind(from), c), spec, pattern: pattern.cloned() }
                })
                .collect(),
            checks: r
                .totals
                .iter()
                .map(|t| CsvCheck {
                    column: column(i, &t.column),
                    kind: t.record.as_deref().map(kind),
                    sum: t.record.as_deref().zip(t.sum.as_deref()).map(|(k, s)| column(kind(k), s)),
                })
                .collect(),
        }
    };
    version.records.iter().enumerate().map(one).collect()
}

fn fixed_type(r: &FormatRecord) -> FixedType {
    let full = |c: &String| full_name(&r.name, c);
    let mut layout = r.layout.clone();
    for c in layout.iter_mut().flat_map(|l| &mut l.columns) {
        if let ir::fixed::FixedKind::List { count, .. } = &mut c.kind {
            *count = full(count);
        }
        c.name = full(&c.name);
    }
    let totals = r.totals.iter().map(|t| ir::fixed::RecordCheck {
        column: full(&t.column),
        record: t.record.clone(),
        sum: t.sum.as_ref().map(|s| full_name(t.record.as_deref().unwrap_or_default(), s)),
    });
    FixedType {
        name: r.name.clone(),
        when: r.when.clone(),
        layout,
        checks: totals.collect(),
        carry: r.carry.iter().map(|(from, c)| (from.clone(), full_name(from, c))).collect(),
    }
}
