//! `transform.surrogate_key` and the key maps that remember which key a row was given.
//!
//! A map is a folder of Parquet files, `state/<env>/keys/<name>/part-000001.parquet` and so on.
//! Every run that meets new rows adds one file, published together with the outputs of the run.
//! Files are never changed, so a key that was given out once stays the same.

use std::fs::File;
use std::time::Duration;

use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use ir::KeyPart;

use super::*;

const KEY: &str = "surrogate_key";
/// The number inside the key, and the value for which numbers start again.
const NUMBER: &str = "seq";
const SCOPE: &str = "scope";
const FORMAT_META: &str = "clearpipe.key_format";
const RESTART_META: &str = "clearpipe.key_restart";
const NEW_ROWS: &str = "__keys_new";

/// A map as this run sees it.
#[derive(Clone)]
pub(super) struct KeyMap {
    data: StageData,
    format: String,
    restart: String,
    files: usize,
}

/// What `clearpipe keys list` shows.
#[derive(Debug, Clone)]
pub struct KeyMapInfo {
    pub name: String,
    pub keys: Vec<String>,
    pub rows: u64,
    pub format: String,
    pub highest: i64,
}

fn map_dir(state_dir: &Path, name: &str) -> PathBuf {
    state_dir.join("keys").join(name)
}

fn map_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    if dir.is_dir() {
        for e in fs::read_dir(dir).with_context(|| format!("cannot read key map '{}'", dir.display()))? {
            let p = e?.path();
            if p.extension().is_some_and(|e| e == "parquet") {
                files.push(p);
            }
        }
    }
    files.sort();
    // A lost file means lost keys, and new ones would then be given out twice.
    for (i, p) in files.iter().enumerate() {
        if p.file_name().is_some_and(|n| n.to_string_lossy() != part_name(i + 1)) {
            bail!("KEY_MAP_INCOMPLETE: '{}' is missing from '{}'; restore it from a backup", part_name(i + 1), dir.display());
        }
    }
    Ok(files)
}

fn part_name(n: usize) -> String {
    format!("part-{n:06}.parquet")
}

/// Every batch of a map in the order of its files, with the format and restart it was made with.
fn read_map(files: &[PathBuf], mut each: impl FnMut(RecordBatch) -> Result<()> + Send) -> Result<(String, String)> {
    let mut made_with = Default::default();
    for path in files {
        let what = || format!("key map file '{}'", path.display());
        let file = File::open(path).with_context(what)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).with_context(what)?;
        let meta = reader.metadata().file_metadata().key_value_metadata().cloned().unwrap_or_default();
        let value = |k: &str| meta.iter().find(|e| e.key == k).and_then(|e| e.value.clone()).unwrap_or_default();
        made_with = (value(FORMAT_META), value(RESTART_META));
        each(RecordBatch::new_empty(reader.schema().clone()))?;
        for b in reader.build().with_context(what)? {
            each(b.with_context(what)?)?;
        }
    }
    Ok(made_with)
}

fn key_columns(schema: &Schema) -> Vec<String> {
    schema.fields().iter().map(|f| f.name().clone()).filter(|n| ![KEY, NUMBER, SCOPE].contains(&n.as_str())).collect()
}

/// All key maps of one environment.
pub fn list_key_maps(state_dir: &Path) -> Result<Vec<KeyMapInfo>> {
    let root = state_dir.join("keys");
    let mut names: Vec<String> = match fs::read_dir(&root) {
        Ok(d) => d.filter_map(|e| Some(e.ok()?.file_name().to_string_lossy().to_string())).collect(),
        Err(_) => Vec::new(),
    };
    names.sort();
    let mut out = Vec::new();
    for name in names {
        let files = map_files(&root.join(&name))?;
        if files.is_empty() {
            continue;
        }
        let mut info = KeyMapInfo { name, keys: Vec::new(), rows: 0, format: String::new(), highest: 0 };
        let made_with = read_map(&files, |b| {
            info.keys = key_columns(&b.schema());
            info.rows += b.num_rows() as u64;
            let top = b.column_by_name(NUMBER).and_then(|c| max(c.as_primitive::<Int64Type>()));
            info.highest = info.highest.max(top.unwrap_or(0));
            Ok(())
        })?;
        info.format = made_with.0;
        out.push(info);
    }
    Ok(out)
}

/// Rows of a map where any column equals `value`, as `(column, text)` pairs, at most `limit`.
pub fn find_key(state_dir: &Path, name: &str, value: &str, limit: usize) -> Result<Vec<Vec<(String, String)>>> {
    let files = map_files(&map_dir(state_dir, name))?;
    if files.is_empty() {
        bail!("there is no key map '{name}' in '{}'", state_dir.display());
    }
    let mut found = Vec::new();
    read_map(&files, |b| {
        let schema = b.schema();
        let shown: Vec<usize> = (0..b.num_columns()).filter(|i| ![NUMBER, SCOPE].contains(&schema.field(*i).name().as_str())).collect();
        for r in 0..b.num_rows() {
            let row: Vec<_> =
                shown.iter().map(|i| (schema.field(*i).name().clone(), format_cell(b.column(*i), r))).collect();
            if found.len() < limit && row.iter().any(|(_, v)| v == value) {
                found.push(row);
            }
        }
        Ok(())
    })?;
    Ok(found)
}

/// Reserve every key map and SCD2 dimension the pipeline uses, waiting for other runs that use the
/// same ones.
pub(super) async fn lock_shared_files(ir: &PipelineIR, resolved: &ResolvedParams) -> Result<Vec<File>> {
    let mut folders: Vec<(PathBuf, String)> = Vec::new();
    for s in ir.stages.values() {
        match &s.kind {
            StageKind::TransformSurrogateKey { key_map: Some(name), .. }
                if !resolved.state_dir.as_os_str().is_empty() =>
            {
                folders.push((map_dir(&resolved.state_dir, name), format!("key map '{name}'")));
            }
            StageKind::TransformScd2 { target_uri, .. } => {
                let dir = expand_uri_template(target_uri, resolved)?;
                if !dir.is_empty() && !dir.contains("://") {
                    folders.push((PathBuf::from(&dir), format!("dimension '{dir}'")));
                }
            }
            _ => {}
        }
    }
    folders.extend(super::sent::folders(ir, resolved).map(|d| (d, "the list of rows that were sent".to_string())));
    // The same order in every run, so that two runs never wait for each other.
    folders.sort();
    folders.dedup();
    let mut locks = Vec::with_capacity(folders.len());
    for (dir, what) in folders {
        fs::create_dir_all(&dir).with_context(|| format!("cannot create the folder of {what}"))?;
        let path = dir.join(".lock");
        // Not append: Windows only locks a file that is open for writing anywhere in it.
        let file = File::options().create(true).truncate(false).write(true).open(&path)?;
        let mut waited = 0;
        loop {
            match file.try_lock() {
                Ok(()) => break,
                Err(fs::TryLockError::WouldBlock) if waited < LOCK_WAIT_SECONDS => {
                    if waited == 0 {
                        eprintln!("waiting for another run that uses {what}");
                    }
                    waited += 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(fs::TryLockError::WouldBlock) => {
                    let code = match &what {
                        w if w.starts_with("key map") => "KEY_MAP_BUSY",
                        w if w.starts_with("the list") => "SEND_BUSY",
                        _ => "SCD2_BUSY",
                    };
                    bail!("{code}: another run has used {what} for over {} minutes", LOCK_WAIT_SECONDS / 60)
                }
                Err(fs::TryLockError::Error(e)) => {
                    return Err(e).with_context(|| format!("cannot lock '{}'", path.display()));
                }
            }
        }
        locks.push(file);
    }
    Ok(locks)
}

const LOCK_WAIT_SECONDS: u64 = 3600;

fn text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn show(parts: &[KeyPart]) -> String {
    parts.iter().map(KeyPart::to_string).collect()
}

/// `yyyy-mm-dd` cut into the pieces a format can use.
fn date_part(date: &str, part: &str) -> String {
    match part {
        "yyyy" => &date[..4],
        "yy" => &date[2..4],
        "mm" => &date[5..7],
        _ => &date[8..10],
    }
    .to_string()
}

impl Executor<'_> {
    pub(super) async fn run_surrogate_key(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::TransformSurrogateKey { input, keys, output, key_map, format, restart, start_at } = &stage.kind
        else {
            unreachable!("called for transform.surrogate_key only");
        };
        let id = stage.id.as_str();
        let (left_table, right_table) = ("__join_left".to_string(), "__join_right".to_string());
        let left_schema = self.numbered(input, &left_table, None).await?;
        let side = format!("input '{input}'");
        let all = || left_schema.fields().iter().map(|f| f.name().clone()).collect();
        let keys: Vec<String> = if keys.is_empty() { all() } else { keys.clone() };
        for k in &keys {
            let t = column(&left_schema, k, &side)?.data_type();
            if t.is_floating() || t.is_nested() {
                bail!("'{k}' is {t}, which cannot identify a row; choose other keys or convert it first");
            }
        }
        if let Some(n) = left_schema.fields().iter().map(|f| f.name()).find(|n| n.eq_ignore_ascii_case(output)) {
            bail!("{side} already has a column '{n}'; choose another 'output'");
        }
        if let Some(k) = keys.iter().find(|k| [KEY, NUMBER, SCOPE].contains(&k.as_str())) {
            bail!("a key column cannot be called '{k}', which the key map uses itself; rename it first");
        }

        let mut map = match key_map {
            Some(name) => self.open_key_map(id, name, format, restart)?,
            None => None,
        };
        let casts = match &map {
            Some(m) => self.match_key_columns(key_map.as_deref().unwrap_or(id), &keys, &left_schema, m.data.schema())?,
            None => keys.iter().map(|k| quote(k)).collect(),
        };
        if map.is_none() {
            let mut fields: Vec<Field> =
                keys.iter().map(|k| Ok(column(&left_schema, k, &side)?.clone().with_nullable(true))).collect::<Result<_>>()?;
            let key_type = if format.is_empty() { DataType::Int64 } else { DataType::Utf8 };
            fields.extend([
                Field::new(KEY, key_type, true),
                Field::new(NUMBER, DataType::Int64, true),
                Field::new(SCOPE, DataType::Utf8, true),
            ]);
            let none = RecordBatch::new_empty(Arc::new(Schema::new(fields)));
            map = Some(KeyMap { data: self.write_all(vec![none])?, format: show(format), restart: show(restart), files: 0 });
        }
        let mut map = map.expect("just made");
        self.register(&right_table, map.data.clone())?;

        let pairs: Vec<_> = casts.iter().cloned().zip(keys.iter().map(|k| quote(k))).collect();
        let plans = self.plans_with_nulls(&pairs, &left_table, &right_table).await?;
        let new = self.new_keys(id, &keys, &casts, &plans, &left_schema, format, restart, *start_at).await?;
        if new.rows() > 0 {
            let mut w = self.store.writer();
            for d in [&map.data, &new] {
                w.push(RecordBatch::new_empty(map.data.schema().clone()))?;
                for b in d.read()? {
                    w.push(align(&b?, map.data.schema())?)?;
                }
            }
            map.data = w.finish()?;
            self.register(&right_table, map.data.clone())?;
            if !format.is_empty() {
                self.check_unique_keys(&right_table).await?;
            }
            if let Some(name) = key_map {
                map.files += 1;
                self.stage_new_keys(id, name, &new, &map)?;
            }
        }
        if let Some(name) = key_map {
            self.key_maps.insert(name.clone(), map);
        }

        let join = PreparedJoin {
            left_table,
            left_schema,
            // A row meets one key at most, so the map needs no order.
            right_from: format!("(SELECT *, CAST(0 AS BIGINT UNSIGNED) AS {SEQ} FROM {})", quote(&right_table)),
            right_schema: self.tables[&right_table].schema().clone(),
            right_table,
            right_risks: Vec::new(),
            right_name: String::new(),
            sides: Default::default(),
            plans,
            columns: vec![(KEY.to_string(), output.clone())],
        };
        let target = StepOut {
            stage_id: id,
            cache_key: id,
            out_table: id,
            reject_table: None,
            miss_reason: "LOOKUP_MISS",
        };
        let (out, _, _) = self.run_join(&target, &join, &[], "left", false).await?;
        self.drop_join_tables(&join);
        self.register(id, out)
    }

    /// The map as the last run, or an earlier node of this run, left it. `None` for a new one.
    fn open_key_map(&mut self, id: &str, name: &str, format: &[KeyPart], restart: &[KeyPart]) -> Result<Option<KeyMap>> {
        if !self.key_maps.contains_key(name) && !self.resolved.state_dir.as_os_str().is_empty() {
            let dir = map_dir(&self.resolved.state_dir, name);
            let files = map_files(&dir)?;
            if files.is_empty() {
                self.warn(format!(
                    "{id}: key map '{name}' is new, so its numbers start from the beginning; if it existed before, \
                     stop and restore '{}'",
                    dir.display()
                ));
                return Ok(None);
            }
            let mut w = self.store.writer();
            let (format, restart) = read_map(&files, |b| w.push(b))?;
            self.key_maps.insert(name.to_string(), KeyMap { data: w.finish()?, format, restart, files: files.len() });
        }
        let Some(m) = self.key_maps.get(name) else { return Ok(None) };
        for (what, was, is) in [("format", &m.format, show(format)), ("restart", &m.restart, show(restart))] {
            if *was != is {
                bail!(
                    "KEY_MAP_CHANGED: key map '{name}' was made with {what} '{was}', not '{is}'; keys that were given \
                     out cannot change, so use the old setting or a new key_map"
                );
            }
        }
        Ok(Some(m.clone()))
    }

    /// The input's key columns, converted to the types in the map.
    fn match_key_columns(&self, name: &str, keys: &[String], input: &Schema, map: &Schema) -> Result<Vec<String>> {
        let known = key_columns(map);
        if known.len() != keys.len() || !keys.iter().all(|k| known.contains(k)) {
            bail!(
                "KEY_MAP_CHANGED: key map '{name}' was made with the keys ({}), not ({}); other keys would give every \
                 row a new number, so use the same keys or a new key_map",
                known.join(", "),
                keys.join(", ")
            );
        }
        keys.iter()
            .map(|k| {
                let (from, to) = (input.field_with_name(k)?.data_type(), map.field_with_name(k)?.data_type());
                let fits = match (from, to) {
                    (a, b) if a == b => return Ok(quote(k)),
                    (DataType::Decimal128(_, a), DataType::Decimal128(_, b)) => a <= b,
                    (a, b) => a.is_integer() && b.is_integer() || a.is_string() && b.is_string(),
                };
                if !fits {
                    bail!("KEY_MAP_CHANGED: '{k}' is {from} now, but {to} in key map '{name}'; convert it first");
                }
                Ok(format!("arrow_cast({}, '{to}')", quote(k)))
            })
            .collect()
    }

    /// Keys that are not in the map yet, numbered in the order of the key columns. Neither the order
    /// of the input nor the number of threads makes a difference.
    #[allow(clippy::too_many_arguments)]
    async fn new_keys(
        &mut self,
        id: &str,
        keys: &[String],
        casts: &[String],
        plans: &[KeyPlan],
        input: &Schema,
        format: &[KeyPart],
        restart: &[KeyPart],
        start_at: i64,
    ) -> Result<StageData> {
        let mut shown: Vec<&String> = Vec::new();
        for p in format {
            if let KeyPart::Column(c) = p {
                column(input, c, "input")?;
                if !shown.contains(&c) {
                    shown.push(c);
                }
            }
        }
        let date = match self.resolved.params.get("biz_date") {
            Some(p) => Some(p.value.trim().to_string()),
            None => self.resolved.sys.get("today_biz_date").cloned(),
        };
        if let Some(d) = &date {
            parse_naive_date_to_days(d)?;
        }
        let piece = |p: &KeyPart| -> Result<String> {
            Ok(match p {
                KeyPart::Text(t) => text(t),
                KeyPart::Column(c) => format!("\"__f{}\"", shown.iter().position(|s| *s == c).unwrap_or_default()),
                KeyPart::Date(d) => text(&date_part(date.as_deref().context("no parameter 'biz_date'")?, d)),
                KeyPart::Seq(0) => format!("CAST({NUMBER} AS VARCHAR)"),
                KeyPart::Seq(n) => format!("lpad(CAST({NUMBER} AS VARCHAR), {n}, '0')"),
            })
        };
        let names: Vec<String> = keys.iter().map(|k| quote(k)).collect();
        let named: Vec<String> = casts.iter().zip(&names).map(|(c, n)| format!("{c} AS {n}")).collect();
        let (named, names) = (named.join(", "), names.join(", "));
        let extra: String = (0..shown.len()).map(|i| format!(", \"__f{i}\"")).collect();
        let candidates = if shown.is_empty() {
            format!("SELECT DISTINCT {named} FROM \"__join_left\"")
        } else {
            // Rows with the same key may differ in what the format shows: take the first value.
            let values: String =
                shown.iter().enumerate().map(|(i, c)| format!(", CAST({} AS VARCHAR) AS \"__f{i}\"", quote(c))).collect();
            format!(
                "SELECT {names}{extra} FROM (SELECT *, row_number() OVER (PARTITION BY {names} ORDER BY {}) AS __place \
                 FROM (SELECT {named}{values} FROM \"__join_left\")) WHERE __place = 1",
                (0..shown.len()).map(|i| format!("\"__f{i}\" NULLS LAST")).collect::<Vec<_>>().join(", ")
            )
        };
        let scope = match restart.is_empty() {
            true => "''".to_string(),
            false => format!("concat_ws('|', {})", restart.iter().map(&piece).collect::<Result<Vec<_>>>()?.join(", ")),
        };
        // Both sides have the names and types of the map here.
        let on_keys: Vec<String> = plans.iter().enumerate().map(|(i, p)| format!("{} AS __k{i}", p.right)).collect();
        let on: Vec<String> = (0..plans.len()).map(|i| format!("c.__k{i} = m.__k{i}")).collect();
        let sql = format!(
            "SELECT {names}{extra}, {scope} AS __scope FROM (SELECT *, {0} FROM ({candidates})) c \
             LEFT ANTI JOIN (SELECT {0} FROM \"__join_right\") m ON {1}",
            on_keys.join(", "),
            on.join(" AND ")
        );
        let found = self.sql_to_stage(&sql).await?;
        self.register(NEW_ROWS, found)?;

        for (i, c) in shown.iter().enumerate() {
            let empty = self.count_sql(&format!("SELECT count(*) FROM {NEW_ROWS} WHERE \"__f{i}\" IS NULL")).await?;
            if empty > 0 {
                bail!("KEY_FORMAT_EMPTY: '{c}' is part of the format, but it is empty in {empty} new rows");
            }
        }
        let render = match format.is_empty() {
            true => NUMBER.to_string(),
            false => format!("concat({})", format.iter().map(&piece).collect::<Result<Vec<_>>>()?.join(", ")),
        };
        let sql = format!(
            "SELECT {names}, {render} AS {KEY}, {NUMBER}, {SCOPE} FROM (\
               SELECT {names}{extra}, n.__scope AS {SCOPE}, \
                      COALESCE(t.top, {} ) + CAST(row_number() OVER (PARTITION BY n.__scope ORDER BY {}) AS BIGINT) AS {NUMBER} \
               FROM {NEW_ROWS} n LEFT JOIN (SELECT {SCOPE} AS s, max({NUMBER}) AS top FROM \"__join_right\" GROUP BY {SCOPE}) t \
               ON n.__scope = t.s) ORDER BY {SCOPE}, {NUMBER}",
            start_at - 1,
            keys.iter().map(|k| format!("{} NULLS LAST", quote(k))).collect::<Vec<_>>().join(", "),
        );
        let new = self.sql_to_stage(&sql).await?;
        self.ctx.deregister_table(NEW_ROWS)?;
        self.tables.remove(NEW_ROWS);

        let mut highest = 0;
        for b in new.read()? {
            let b = b?;
            let top = b.column_by_name(NUMBER).and_then(|c| max(c.as_primitive::<Int64Type>()));
            highest = highest.max(top.unwrap_or(0));
        }
        let digits = format.iter().find_map(|p| if let KeyPart::Seq(n) = p { Some(*n) } else { None }).unwrap_or(0);
        if digits > 0 && highest.to_string().len() > digits {
            bail!(
                "KEY_NUMBERS_USED_UP: {id} needs the number {highest}, which does not fit in {digits} digits; \
                 use a new key_map with a longer format"
            );
        }
        Ok(new)
    }

    /// `{a}{b}{seq}` can give two rows the same text although their numbers differ.
    async fn check_unique_keys(&self, table: &str) -> Result<()> {
        let sql = format!(
            "SELECT count(*), min({KEY}) FROM (SELECT {KEY} FROM {} GROUP BY {KEY} HAVING count(*) > 1)",
            quote(table)
        );
        let found = self.first_row(&sql).await?;
        if found[0] != "0" {
            bail!(
                "KEY_NOT_UNIQUE: the format gives the same key to different rows, such as '{}'; put a separator \
                 between its parts and a fixed number of digits in {{seq:8}}",
                found[1]
            );
        }
        Ok(())
    }

    fn stage_new_keys(&mut self, id: &str, name: &str, new: &StageData, map: &KeyMap) -> Result<()> {
        if self.peek || self.resolved.state_dir.as_os_str().is_empty() {
            return Ok(());
        }
        let target = map_dir(&self.resolved.state_dir, name).join(part_name(map.files));
        let target_uri = target.to_string_lossy().to_string();
        let staging = prepare_staging_path(&target_uri, &self.out.run_id, self.out.attempt_id)?;
        self.out.dimension_artifacts.push(StagingArtifact {
            stage_id: id.to_string(),
            target_uri,
            staging_path: staging.clone(),
            rows: new.rows(),
        });
        let schema = map.data.schema();
        let mut w = ArrowWriter::try_new(File::create(&staging)?, schema.clone(), None)?;
        for b in new.read()? {
            w.write(&align(&b?, schema)?)?;
        }
        w.append_key_value_metadata(KeyValue::new(FORMAT_META.to_string(), map.format.clone()));
        w.append_key_value_metadata(KeyValue::new(RESTART_META.to_string(), map.restart.clone()));
        w.close()?;
        Ok(())
    }
}
