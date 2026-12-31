//! `transform.scd2`, including reruns of any earlier day.
//!
//! A dimension folder holds `active.parquet`, one `history_<day>.parquet` per day with the rows that
//! day ended, and `_inputs/<day>.parquet` with the rows that day brought. The first two describe the
//! dimension as it was on any past day, so a rerun goes back to the day before, applies the new
//! input, and then applies the saved inputs of all later days again.

use chrono::{Days, NaiveDate};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::Date32Type;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::WriterProperties;
use operators::active_as_of;

use super::*;

pub mod upkeep;

/// Parquet metadata of `active.parquet`: the last day, all days, and the highest key ever given out.
const BIZ_DATE_META: &str = "clearpipe.biz_date";
const DAYS_META: &str = "clearpipe.biz_dates";
const MAX_KEY_META: &str = "clearpipe.max_key";
/// A whole day's corrected input may lack a few keys. When more than one in this many is gone, it
/// is more likely to hold only the corrected rows.
const MISSING_KEYS_LIMIT: u64 = 10;
/// How much larger rows are in memory than in a Parquet file; only used to choose a partition count.
const MEMORY_PER_FILE_BYTE: usize = 4;

/// An existing dimension.
struct Dimension {
    dir: PathBuf,
    active: StageData,
    /// Applied days, in order. A file from before days were recorded has only its last one.
    days: Vec<i32>,
    max_key: i64,
}

fn history_file(dir: &Path, day: i32) -> PathBuf {
    dir.join(format!("history_{}.parquet", day_text(day)))
}

fn input_file(dir: &Path, day: i32) -> PathBuf {
    dir.join("_inputs").join(format!("{}.parquet", day_text(day)))
}

fn day_text(day: i32) -> String {
    let epoch = NaiveDate::default();
    let n = Days::new(day.unsigned_abs().into());
    let d = if day < 0 { epoch.checked_sub_days(n) } else { epoch.checked_add_days(n) };
    d.unwrap_or_default().format("%Y-%m-%d").to_string()
}

/// The outcome of applying one day.
struct Applied {
    /// One part per key partition, or everything in one.
    active: Vec<StageData>,
    expired: StageData,
    /// Versions that began on this day before the rerun and no longer do.
    lost: usize,
}

/// How the input of a rerun differs from the one that was applied before.
struct Difference {
    /// Keys in the earlier input.
    before: u64,
    changed: u64,
    missing: u64,
}

impl Executor<'_> {
    pub(super) async fn run_scd2(&mut self, stage: &StageNode) -> Result<()> {
        let StageKind::TransformScd2 { input, target_uri, business_keys: keys, biz_date_param, rerun_input, .. } =
            &stage.kind
        else {
            unreachable!("called for transform.scd2 only");
        };
        let id = stage.id.as_str();
        let biz_date = self
            .resolved
            .params
            .get(biz_date_param)
            .map(|p| p.value.clone())
            .or_else(|| self.resolved.sys.get("today_biz_date").cloned())
            .with_context(|| format!("no parameter '{biz_date_param}'"))?;
        let day = parse_naive_date_to_days(&biz_date)?;
        let cfg = scd2_config(&stage.kind, day);
        let dir = expand_uri_template(target_uri, self.resolved)?;
        if dir.contains("://") {
            bail!("transform.scd2 cannot write to '{dir}' yet; use a local target_uri");
        }
        let dir = PathBuf::from(dir);
        let keeps_files = !dir.as_os_str().is_empty();
        if keeps_files && !self.peek && undo_unfinished_publish(&dir)? {
            self.warn(format!("{id}: an earlier run stopped while it published; the dimension was put back first"));
        }

        let dim = match keeps_files && dir.join("active.parquet").exists() {
            true => Some(self.open_dimension(&dir, &cfg).await?),
            false => None,
        };
        let days = dim.as_ref().map_or(&[][..], |d| &d.days);
        let rerun = days.last().is_some_and(|last| day <= *last);
        let applied = days.contains(&day);
        // A preview shows the day itself only.
        let later: Vec<i32> = days.iter().copied().filter(|d| *d > day && !self.peek).collect();
        let needed = later.iter().chain(applied.then_some(&day));
        if let Some(d) = needed.copied().find(|d| !self.peek && !input_file(&dir, *d).exists()) {
            bail!(
                "SCD2_INPUT_NOT_SAVED: running {biz_date} again needs the input of {}, which was not saved in '{}' \
                 (nothing was changed)",
                day_text(d),
                dir.join("_inputs").display()
            );
        }

        // Every version that was active on or after the day before.
        let versions = match &dim {
            Some(d) if rerun => Some(self.read_versions(d, day).await?),
            Some(d) => Some(d.active.clone()),
            None => None,
        };
        let saved = match applied && input_file(&dir, day).exists() {
            true => Some(self.read_file(&input_file(&dir, day), None).await?),
            false => None,
        };

        // All sides must be split the same way.
        let mut incoming = self.partition_by_key(input, keys).await?;
        let mut parts = incoming.len();
        for data in versions.iter().chain(&saved).filter(|d| d.is_spilled()) {
            parts = parts.max(self.partitions_for(data.bytes()));
        }
        for d in &later {
            let size = file_bytes(&input_file(&dir, *d))?;
            parts = parts.max(self.partitions_for(size.saturating_mul(MEMORY_PER_FILE_BYTE)));
        }
        if parts != incoming.len() {
            incoming = self.split_by_key(&whole(&incoming, self)?, keys, parts, false)?;
        }
        let versions = versions.map(|v| self.split_parts(v, keys, parts)).transpose()?;

        if let Some(saved) = saved {
            let saved = self.split_parts(saved, keys, parts)?;
            let keep_missing = rerun_input.as_deref() == Some("corrections");
            let mut diff = Difference { before: 0, changed: 0, missing: 0 };
            for (new, old) in incoming.iter_mut().zip(&saved) {
                let d = self.compare_inputs(new, old, keys, keep_missing)?;
                diff.before += d.before;
                diff.changed += d.changed;
                diff.missing += d.missing;
            }
            if diff.missing > 0 {
                let what = format!(
                    "{} of the {} keys in the earlier input of {biz_date} are not in the new one",
                    diff.missing, diff.before
                );
                match rerun_input.as_deref() {
                    Some("corrections") => self.warn(format!("{id}: {what}; their earlier rows are kept")),
                    None if diff.missing * MISSING_KEYS_LIMIT > diff.before && !self.peek => bail!(
                        "SCD2_RERUN_INCOMPLETE: {what}. If the new input has only the corrected rows, set \
                         rerun_input = \"corrections\"; if it is all there was on that day, set \
                         rerun_input = \"whole_day\" (nothing was changed)"
                    ),
                    _ => self.warn(format!("{id}: {what}; they count as not changed on that day")),
                }
            }
            if diff.changed == 0 && (diff.missing == 0 || keep_missing) {
                let versions = versions.as_deref().expect("a day was applied");
                return self.show_day(id, &dir, versions, &cfg).await;
            }
        }

        let mut next_sk = dim.as_ref().map_or(0, |d| d.max_key);
        for b in versions.iter().flatten().map(StageData::read).collect::<Result<Vec<_>>>()?.into_iter().flatten() {
            next_sk = next_sk.max(max_surrogate_key(&[b?], &cfg));
        }
        let before = match &versions {
            Some(v) if rerun => Some(self.as_of(v, day - 1, &cfg)?),
            other => other.clone(),
        };
        let old = versions.as_deref().filter(|_| rerun);
        let first = self.apply_day(&incoming, before.as_deref(), old, &cfg, &mut next_sk, !later.is_empty())?;
        let mut lost = first.lost;
        let active = whole(&first.active, self)?;

        if !self.peek && keeps_files {
            self.stage_file(id, &incoming, &input_file(&dir, day), &[])?;
            self.stage_file(id, std::slice::from_ref(&first.expired), &history_file(&dir, day), &[])?;
            let mut state = first.active;
            for d in &later {
                let inc = self.read_file(&input_file(&dir, *d), None).await?;
                let inc = self.split_parts(inc, keys, parts)?;
                let cfg = Scd2Config { biz_date_days: *d, ..cfg.clone() };
                let next = self.apply_day(&inc, Some(&state), old, &cfg, &mut next_sk, true)?;
                self.stage_file(id, std::slice::from_ref(&next.expired), &history_file(&dir, *d), &[])?;
                state = next.active;
                lost += next.lost;
            }
            let mut all = days.to_vec();
            all.push(day);
            all.sort_unstable();
            all.dedup();
            let all: Vec<String> = all.into_iter().map(day_text).collect();
            let meta = [
                (BIZ_DATE_META, all.last().cloned().unwrap_or_default()),
                (DAYS_META, all.join(",")),
                (MAX_KEY_META, next_sk.to_string()),
            ];
            self.stage_file(id, &state, &dir.join("active.parquet"), &meta)?;
            if rerun {
                self.report_rerun(id, &biz_date, applied, &later, lost);
            }
        }
        self.register(id, active)?;
        self.register(&format!("{id}_expired"), first.expired)
    }

    fn report_rerun(&mut self, id: &str, biz_date: &str, applied: bool, later: &[i32], lost: usize) {
        let what = if applied { "was applied again with other data" } else { "was added before days that ran already" };
        let mut m = format!("{id}: {biz_date} {what}");
        if let (Some(first), Some(last)) = (later.first(), later.last()) {
            m += &format!(
                "; the dimension was recalculated for {} later days ({} to {}). Other outputs of those days still \
                 hold the old values; run those days again if they use this dimension",
                later.len(),
                day_text(*first),
                day_text(*last)
            );
        }
        self.warn(m);
        if lost > 0 {
            self.warn(format!(
                "{id}: {lost} versions no longer exist after the correction; rows elsewhere that hold their \
                 surrogate keys now point to nothing"
            ));
        }
    }

    /// The same input again: nothing to change, but later nodes need the dimension of that day.
    async fn show_day(&mut self, id: &str, dir: &Path, versions: &[StageData], cfg: &Scd2Config) -> Result<()> {
        let active = whole(&self.as_of(versions, cfg.biz_date_days, cfg)?, self)?;
        let history = history_file(dir, cfg.biz_date_days);
        let expired = match history.exists() {
            true => self.read_file(&history, Some(active.schema())).await?,
            false => self.write_all(vec![RecordBatch::new_empty(active.schema().clone())])?,
        };
        self.register(id, active)?;
        self.register(&format!("{id}_expired"), expired)
    }

    fn as_of(&self, versions: &[StageData], day: i32, cfg: &Scd2Config) -> Result<Vec<StageData>> {
        versions.iter().map(|v| self.write_all(vec![active_as_of(&v.load()?, v.schema(), day, cfg)?])).collect()
    }

    /// Apply one day. `old` holds the versions from before a rerun: a version that begins on the
    /// same day for the same business key keeps its surrogate key.
    fn apply_day(
        &self,
        incoming: &[StageData],
        before: Option<&[StageData]>,
        old: Option<&[StageData]>,
        cfg: &Scd2Config,
        next_sk: &mut i64,
        split: bool,
    ) -> Result<Applied> {
        let mut active = match incoming.len() {
            n if split && n > 1 => self.store.spill_writers(n),
            _ => vec![self.store.writer()],
        };
        let mut expired = self.store.writer();
        let mut lost = 0;
        for (p, inc) in incoming.iter().enumerate() {
            let ex = before.map(|b| b[p].load()).transpose()?.unwrap_or_default();
            let given = match old {
                Some(o) => keys_given_on(&o[p], cfg)?,
                None => HashMap::new(),
            };
            let out = execute_scd2_from(&inc.load()?, &ex, cfg, next_sk, &given)?;
            lost += given.len() - out.reused;
            expired.push(RecordBatch::new_empty(out.active_batch.schema()))?;
            let at = if active.len() > 1 { p } else { 0 };
            active[at].push(out.active_batch)?;
            if let Some(b) = out.expired_batch {
                expired.push(b)?;
            }
        }
        let active = active.into_iter().map(StageWriter::finish).collect::<Result<_>>()?;
        Ok(Applied { active, expired: expired.finish()?, lost })
    }

    /// Compare one key partition of both inputs. With `keep_missing`, rows of keys that only the
    /// old input has are added to the new one.
    fn compare_inputs(
        &self,
        new: &mut StageData,
        old: &StageData,
        keys: &[String],
        keep_missing: bool,
    ) -> Result<Difference> {
        let index = |s: &SchemaRef, names: &[String]| {
            names.iter().map(|n| s.index_of(n)).collect::<Result<Vec<_>, _>>()
        };
        let names: Vec<String> = new.schema().fields().iter().map(|f| f.name().clone()).collect();
        // Without the same columns no row counts as equal.
        let old_columns = index(old.schema(), &names).ok().filter(|c| c.len() == old.schema().fields().len());
        let all: Vec<usize> = (0..names.len()).collect();
        let hash = |b: &RecordBatch, columns: &[usize], r: usize| {
            let mut h = DefaultHasher::new();
            build_composite_key(b, columns, r).hash(&mut h);
            h.finish()
        };
        let old_keys = index(old.schema(), keys).context("the saved input has other business keys")?;
        let mut left: HashMap<String, Option<u64>> = HashMap::new();
        for b in old.read()? {
            let b = b?;
            for r in 0..b.num_rows() {
                let row = old_columns.as_ref().map(|c| hash(&b, c, r));
                left.insert(build_composite_key(&b, &old_keys, r), row);
            }
        }
        let before = left.len() as u64;
        let new_keys = index(new.schema(), keys)?;
        let mut changed = 0;
        for b in new.read()? {
            let b = b?;
            for r in 0..b.num_rows() {
                let same = left
                    .remove(&build_composite_key(&b, &new_keys, r))
                    .is_some_and(|row| row == Some(hash(&b, &all, r)));
                changed += u64::from(!same);
            }
        }
        if keep_missing && !left.is_empty() {
            let mut w = self.store.writer();
            for b in new.read()? {
                w.push(b?)?;
            }
            for b in old.read()? {
                let b = b?;
                let rows: Vec<u32> = (0..b.num_rows())
                    .filter(|r| left.contains_key(&build_composite_key(&b, &old_keys, *r)))
                    .map(|r| r as u32)
                    .collect();
                let b = pick_columns(&take_record_batch(&b, &UInt32Array::from(rows))?, new.schema())?;
                w.push(b)?;
            }
            *new = w.finish()?;
        }
        Ok(Difference { before, changed, missing: left.len() as u64 })
    }

    async fn open_dimension(&self, dir: &Path, cfg: &Scd2Config) -> Result<Dimension> {
        let path = dir.join("active.parquet");
        let active = self.read_file(&path, None).await?;
        let reader = SerializedFileReader::new(fs::File::open(&path)?)?;
        let meta = |key: &str| {
            let all = reader.metadata().file_metadata().key_value_metadata()?;
            all.iter().find(|e| e.key == key)?.value.clone()
        };
        let days = match meta(DAYS_META).or_else(|| meta(BIZ_DATE_META)) {
            Some(d) => d.split(',').map(parse_naive_date_to_days).collect::<Result<_>>()?,
            None => guess_last_day(dir, &active, cfg)?.into_iter().collect(),
        };
        let max_key = match meta(MAX_KEY_META) {
            Some(k) => k.parse().context("active.parquet has a damaged clearpipe.max_key")?,
            None => 0,
        };
        Ok(Dimension { dir: dir.to_path_buf(), active, days, max_key })
    }

    /// The active rows and everything that ended on or after `day`.
    async fn read_versions(&self, dim: &Dimension, day: i32) -> Result<StageData> {
        let schema = dim.active.schema();
        let mut w = self.store.writer();
        w.push(RecordBatch::new_empty(schema.clone()))?;
        for b in dim.active.read()? {
            w.push(b?)?;
        }
        for d in dim.days.iter().filter(|d| **d >= day) {
            let path = history_file(&dim.dir, *d);
            if path.exists() {
                self.append_file(&path, Some(schema), &mut w).await?;
            } else if !self.peek {
                bail!("SCD2_HISTORY_MISSING: '{}' is gone, so {} cannot run again", path.display(), day_text(day));
            }
        }
        w.finish()
    }

    async fn read_file(&self, path: &Path, like: Option<&SchemaRef>) -> Result<StageData> {
        let mut w = self.store.writer();
        self.append_file(path, like, &mut w).await?;
        w.finish()
    }

    async fn append_file(&self, path: &Path, like: Option<&SchemaRef>, w: &mut StageWriter) -> Result<()> {
        let name = path.to_str().context("non-UTF8 path")?;
        let df = crate::moments::in_micros(self.ctx.read_parquet(name, ParquetReadOptions::default()).await?)?;
        let mut stream = df.execute_stream().await?;
        w.push(RecordBatch::new_empty(like.cloned().unwrap_or_else(|| stream.schema())))?;
        while let Some(b) = stream.next().await {
            w.push(match like {
                Some(s) => pick_columns(&b?, s).with_context(|| format!("'{name}'"))?,
                None => b?,
            })?;
        }
        Ok(())
    }

    fn split_parts(&self, data: StageData, keys: &[String], parts: usize) -> Result<Vec<StageData>> {
        match parts {
            1 => Ok(vec![data]),
            _ => self.split_by_key(&data, keys, parts, false),
        }
    }

    /// Write a file of the dimension; it is published together with the sinks, after all checks.
    fn stage_file(&mut self, id: &str, data: &[StageData], target: &Path, meta: &[(&str, String)]) -> Result<()> {
        let target_uri = target.to_string_lossy().to_string();
        let staging = prepare_staging_path(&target_uri, &self.out.run_id, self.out.attempt_id)?;
        self.out.dimension_artifacts.push(StagingArtifact {
            stage_id: id.to_string(),
            target_uri,
            staging_path: staging.clone(),
            rows: data.iter().map(StageData::rows).sum(),
        });
        let schema = data.first().context("no data")?.schema().clone();
        let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::default())).build();
        let mut w = ArrowWriter::try_new(fs::File::create(&staging)?, schema, Some(props))?;
        for part in data {
            for b in part.read()? {
                w.write(&b?)?;
            }
        }
        for (key, value) in meta {
            w.append_key_value_metadata(KeyValue::new(key.to_string(), value.clone()));
        }
        w.close()?;
        Ok(())
    }
}

/// Put back what a run set aside when it was cut off while publishing. Otherwise the dimension could
/// be half old and half new, and the next run would build on that. The caller holds the lock of the
/// dimension, so no other run is publishing it now.
fn undo_unfinished_publish(dir: &Path) -> Result<bool> {
    let ours = |name: &str| {
        let name = name.strip_suffix(".previous").unwrap_or(name);
        name == "active.parquet" || name.starts_with("history_") && name.ends_with(".parquet")
    };
    let mut undone = false;
    for run in folder_names(&dir.join("_runs"))? {
        let staged = dir.join("_runs").join(&run);
        let files: Vec<String> = folder_names(&staged)?.into_iter().filter(|n| ours(n)).collect();
        if files.is_empty() {
            continue;
        }
        let inputs = dir.join("_inputs");
        let staged_inputs = inputs.join("_runs").join(&run);
        for (from, to, names) in [(&staged_inputs, &inputs, folder_names(&staged_inputs)?), (&staged, &dir.to_path_buf(), files)] {
            for name in names {
                match name.strip_suffix(".previous") {
                    Some(target) => {
                        fs::rename(from.join(&name), to.join(target))
                            .with_context(|| format!("cannot put back '{}'", to.join(target).display()))?;
                        undone = true;
                    }
                    None => fs::remove_file(from.join(&name))?,
                }
            }
            if folder_names(from)?.iter().all(|n| n == operators::owner::FILE) {
                let _ = fs::remove_file(from.join(operators::owner::FILE));
            }
            let _ = fs::remove_dir(from);
        }
    }
    Ok(undone)
}

/// Names in a folder; none when there is no such folder.
fn folder_names(dir: &Path) -> Result<Vec<String>> {
    match fs::read_dir(dir) {
        Ok(all) => all.map(|e| Ok(e?.file_name().to_string_lossy().into_owned())).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).with_context(|| format!("cannot read '{}'", dir.display())),
    }
}

fn whole(parts: &[StageData], exec: &Executor) -> Result<StageData> {
    match parts {
        [one] => Ok(one.clone()),
        _ => incoming_whole(parts, exec),
    }
}

/// Surrogate keys of the versions that began on the day of `cfg`, by business key.
fn keys_given_on(versions: &StageData, cfg: &Scd2Config) -> Result<HashMap<String, i64>> {
    let schema = versions.schema();
    let keys = cfg.business_keys.iter().map(|k| schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
    let (from, sk) = (schema.index_of(&cfg.eff_from_col)?, schema.index_of(&cfg.surrogate_key_col)?);
    let mut given = HashMap::new();
    for b in versions.read()? {
        let b = b?;
        let from = b.column(from).as_primitive_opt::<Date32Type>().context("effective date is not a date")?;
        let sk = b.column(sk).as_primitive_opt::<Int64Type>().context("surrogate key is not a whole number")?;
        for r in (0..b.num_rows()).filter(|r| from.value(*r) == cfg.biz_date_days) {
            given.insert(build_composite_key(&b, &keys, r), sk.value(r));
        }
    }
    Ok(given)
}

fn pick_columns(b: &RecordBatch, like: &SchemaRef) -> Result<RecordBatch> {
    let options = CastOptions { safe: false, ..Default::default() };
    let columns = like
        .fields()
        .iter()
        .map(|f| {
            let c = b.column_by_name(f.name()).with_context(|| format!("no column '{}'", f.name()))?;
            Ok(cast_with_options(c, f.data_type(), &options)?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(like.clone(), columns)?)
}

fn file_bytes(path: &Path) -> Result<usize> {
    let reader = SerializedFileReader::new(fs::File::open(path)?)?;
    Ok(reader.metadata().row_groups().iter().map(|g| g.total_byte_size().max(0) as usize).sum())
}

/// For files from before the day was recorded: the latest `eff_from`, or the last history file.
fn guess_last_day(dir: &Path, active: &StageData, cfg: &Scd2Config) -> Result<Option<i32>> {
    let mut last = None;
    for b in active.read()? {
        if let Some(c) = b?.column_by_name(&cfg.eff_from_col) {
            last = last.max(c.as_any().downcast_ref::<Date32Array>().and_then(max));
        }
    }
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name().to_string_lossy().to_string();
        let date = name.strip_prefix("history_").and_then(|n| n.strip_suffix(".parquet"));
        last = last.max(date.and_then(|d| parse_naive_date_to_days(d).ok()));
    }
    Ok(last)
}

fn scd2_config(kind: &StageKind, biz_date_days: i32) -> Scd2Config {
    let StageKind::TransformScd2 {
        business_keys, tracked_cols, eff_from_col, eff_to_col, is_current_col, surrogate_key_col, ..
    } = kind
    else {
        unreachable!("called for transform.scd2 only");
    };
    Scd2Config {
        business_keys: business_keys.clone(),
        tracked_cols: tracked_cols.clone(),
        eff_from_col: eff_from_col.clone(),
        eff_to_col: eff_to_col.clone(),
        is_current_col: is_current_col.clone(),
        surrogate_key_col: surrogate_key_col.clone(),
        biz_date_days,
    }
}
